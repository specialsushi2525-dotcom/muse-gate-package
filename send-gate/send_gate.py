#!/usr/bin/env python3
"""Send gate - single-slot mutual exclusion + FIFO queue for serialized sends.

Use this when several agent chats (or processes) send to ONE shared external
destination - for example a single thread with an external AI, or one shared
account - and concurrent sends would interleave, duplicate, or corrupt the
conversation. The gate serializes senders: one holder at a time, everyone else
waits in a FIFO queue, and releasing hands the slot to the queue head.

Design: acquire/release pair with exclusive-lock counting, a wait queue
ordered by arrival, stale-slot cleanup, fail-closed behaviour on broken
state, and refusal as a distinct exit code - never a fake success.

Commands:
  acquire --key K [--chat-id C] [--note N] [--enqueue]
      Slot free  -> exit 0, JSON {"result":"acquired","run_id":...}
      Slot busy  -> exit 3. With --enqueue, the caller is registered in the
                    FIFO queue and the JSON says {"result":"queued","position":n}.
                    Without --enqueue, JSON says {"result":"busy",...}.
      State error-> exit 2 (fail-closed: do not send).
  release --key K --run-id R
      Frees the slot. If the queue is non-empty, the slot is TRANSFERRED to
      the queue head: exit 0 JSON includes "next": {key, chat_id, run_id,
      note}. The releasing side must notify that waiter through whatever
      messaging channel the deployment uses and hand it the run_id; the
      woken waiter sends, then releases with that run_id.
  cancel --key K
      Remove the caller's own queue entry (the send became unnecessary).
  status
      Shows holder and queue.

State: ./state/ next to this script (slot.json, queue.json, gate.lock,
gate_log.jsonl). Override with SEND_GATE_STATE_DIR.
Timestamps are epoch seconds; human output renders in SEND_GATE_TZ
(an IANA timezone name, default UTC).
Queue entries expire after QUEUE_TTL_H hours, cleaned lazily on any op.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

BASE = Path(os.environ.get("SEND_GATE_STATE_DIR",
                           Path(__file__).resolve().parent / "state"))
SLOT = BASE / "slot.json"
QUEUE = BASE / "queue.json"
LOCK = BASE / "gate.lock"
LOG = BASE / "gate_log.jsonl"
try:
    TZ = ZoneInfo(os.environ.get("SEND_GATE_TZ", "UTC"))
except Exception:
    TZ = timezone.utc
DEFAULT_STALE_MIN = 30
QUEUE_TTL_H = 6


def now() -> float:
    return time.time()


def fmt(ts: float) -> str:
    return datetime.fromtimestamp(ts, TZ).strftime("%Y-%m-%d %H:%M:%S %Z")


def log(event: dict) -> None:
    event = {"ts": now(), "at": fmt(now()), **event}
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


def _read_json(path: Path, required: tuple = ()) -> dict | list | None:
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise ValueError(f"corrupt {path.name}: {e}")
    if required:
        if not isinstance(data, dict) or any(k not in data for k in required):
            raise ValueError(f"{path.name} missing required fields")
    return data


def read_slot() -> dict | None:
    return _read_json(SLOT, ("key", "run_id", "acquired_at"))


def read_queue() -> list:
    data = _read_json(QUEUE)
    if data is None:
        return []
    if not isinstance(data, list):
        raise ValueError("queue.json is not a list")
    return data


def _write_json(path: Path, data) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def write_slot(data: dict | None) -> None:
    if data is None:
        SLOT.unlink(missing_ok=True)
    else:
        _write_json(SLOT, data)


def write_queue(q: list) -> None:
    if not q:
        QUEUE.unlink(missing_ok=True)
    else:
        _write_json(QUEUE, q)


def clean_queue(q: list) -> list:
    t = now()
    kept = []
    for e in q:
        age_h = (t - e.get("enqueued_at", 0)) / 3600.0
        if age_h >= QUEUE_TTL_H:
            log({"event": "queue_expired", "key": e.get("key"), "age_h": round(age_h, 1)})
        else:
            kept.append(e)
    return kept


def with_lock(fn):
    BASE.mkdir(parents=True, exist_ok=True)
    with open(LOCK, "a+") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        try:
            return fn()
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)


def cmd_acquire(args) -> int:
    def _do() -> int:
        try:
            slot = read_slot()
            queue = read_queue()
        except ValueError as e:
            log({"event": "acquire_state_error", "key": args.key, "detail": str(e)})
            print(json.dumps({"result": "state_error", "detail": str(e)}))
            return 2
        t = now()
        queue = clean_queue(queue)
        write_queue(queue)
        if slot is not None:
            age_min = (t - slot["acquired_at"]) / 60.0
            if age_min >= args.stale_min:
                log({"event": "stale_evicted", "evicted_key": slot["key"],
                     "evicted_run_id": slot["run_id"], "age_min": round(age_min, 1),
                     "by_key": args.key})
                write_slot(None)
                slot = None
        wake_required = None
        if slot is None and queue:
            head = queue[0]
            if head["key"] == args.key:
                queue.pop(0)
                write_queue(queue)
                run_id = uuid.uuid4().hex[:16]
                write_slot({"key": args.key, "run_id": run_id, "acquired_at": t,
                            "chat_id": args.chat_id})
                log({"event": "acquired_from_queue", "key": args.key, "run_id": run_id})
                print(json.dumps({"result": "acquired", "key": args.key,
                                  "run_id": run_id, "acquired_at": fmt(t)},
                                 ensure_ascii=False))
                return 0
            # Slot free but others are waiting: hand the slot to the queue
            # head and ask the (awake) caller to wake that chat. No overtaking.
            nxt = queue.pop(0)
            run_id = uuid.uuid4().hex[:16]
            write_slot({"key": nxt["key"], "run_id": run_id, "acquired_at": t,
                        "transferred": True, "chat_id": nxt.get("chat_id", "")})
            slot = {"key": nxt["key"], "run_id": run_id, "acquired_at": t}
            wake_required = {"key": nxt["key"], "chat_id": nxt.get("chat_id", ""),
                             "run_id": run_id, "note": nxt.get("note", "")}
            log({"event": "transferred_on_acquire", "to_key": nxt["key"],
                 "run_id": run_id, "by_key": args.key})
        if slot is None:
            run_id = uuid.uuid4().hex[:16]
            write_slot({"key": args.key, "run_id": run_id, "acquired_at": t,
                        "chat_id": args.chat_id})
            log({"event": "acquired", "key": args.key, "run_id": run_id})
            print(json.dumps({"result": "acquired", "key": args.key, "run_id": run_id,
                              "acquired_at": fmt(t)}, ensure_ascii=False))
            return 0
        # Busy: line up behind the current holder (and any existing queue).
        holder = slot["key"]
        if args.enqueue:
            for e in queue:
                if e["key"] == args.key:
                    e["enqueued_at"] = t
                    if args.chat_id:
                        e["chat_id"] = args.chat_id
                    if args.note:
                        e["note"] = args.note
                    write_queue(queue)
                    pos = queue.index(e) + 1
                    log({"event": "queue_refreshed", "key": args.key, "position": pos})
                    out = {"result": "queued", "position": pos, "holder_key": holder}
                    if wake_required:
                        out["wake_required"] = wake_required
                    print(json.dumps(out, ensure_ascii=False))
                    return 3
            queue.append({"key": args.key, "chat_id": args.chat_id or "",
                          "note": args.note or "", "enqueued_at": t})
            write_queue(queue)
            pos = len(queue)
            log({"event": "queued", "key": args.key, "position": pos, "holder_key": holder})
            out = {"result": "queued", "position": pos, "holder_key": holder}
            if wake_required:
                out["wake_required"] = wake_required
            print(json.dumps(out, ensure_ascii=False))
            return 3
        write_queue(queue)
        log({"event": "acquire_refused", "key": args.key, "holder_key": holder,
             "queue_len": len(queue)})
        out = {"result": "busy", "holder_key": holder, "queue_len": len(queue)}
        if wake_required:
            out["wake_required"] = wake_required
        print(json.dumps(out, ensure_ascii=False))
        return 3
    return with_lock(_do)


def cmd_release(args) -> int:
    def _do() -> int:
        try:
            slot = read_slot()
            queue = read_queue()
        except ValueError as e:
            log({"event": "release_state_error", "key": args.key, "detail": str(e)})
            print(json.dumps({"result": "state_error", "detail": str(e)}))
            return 2
        if slot is None:
            log({"event": "release_no_slot", "key": args.key})
            print(json.dumps({"result": "no_slot"}))
            return 0
        if slot["run_id"] != args.run_id:
            log({"event": "release_refused", "key": args.key,
                 "holder_key": slot["key"], "given_run_id": args.run_id})
            print(json.dumps({"result": "run_id_mismatch", "holder_key": slot["key"]},
                             ensure_ascii=False))
            return 3
        held_min = (now() - slot["acquired_at"]) / 60.0
        queue = clean_queue(queue)
        out = {"result": "released", "held_min": round(held_min, 2)}
        if queue:
            nxt = queue.pop(0)
            run_id = uuid.uuid4().hex[:16]
            write_slot({"key": nxt["key"], "run_id": run_id, "acquired_at": now(),
                        "transferred": True, "chat_id": nxt.get("chat_id", "")})
            out["next"] = {"key": nxt["key"], "chat_id": nxt.get("chat_id", ""),
                           "run_id": run_id, "note": nxt.get("note", "")}
            log({"event": "transferred", "from_key": args.key,
                 "to_key": nxt["key"], "run_id": run_id})
        else:
            write_slot(None)
        write_queue(queue)
        log({"event": "released", "key": args.key, "run_id": args.run_id,
             "held_min": round(held_min, 2)})
        print(json.dumps(out, ensure_ascii=False))
        return 0
    return with_lock(_do)


def cmd_cancel(args) -> int:
    def _do() -> int:
        try:
            queue = read_queue()
        except ValueError as e:
            print(json.dumps({"result": "state_error", "detail": str(e)}))
            return 2
        before = len(queue)
        queue = [e for e in queue if e["key"] != args.key]
        write_queue(queue)
        removed = before - len(queue)
        log({"event": "queue_cancelled", "key": args.key, "removed": removed})
        print(json.dumps({"result": "cancelled", "removed": removed}, ensure_ascii=False))
        return 0
    return with_lock(_do)


def cmd_status(args) -> int:
    def _do() -> int:
        try:
            slot = read_slot()
            queue = read_queue()
        except ValueError as e:
            print(json.dumps({"result": "state_error", "detail": str(e)}))
            return 2
        out: dict = {"result": "free" if slot is None else "held", "queue": []}
        if slot is not None:
            out["holder_key"] = slot["key"]
            out["run_id"] = slot["run_id"]
            out["holder_chat_id"] = slot.get("chat_id", "")
            out["holder_since"] = fmt(slot["acquired_at"])
            out["age_min"] = round((now() - slot["acquired_at"]) / 60.0, 1)
            if slot.get("transferred"):
                out["transferred"] = True
        for i, e in enumerate(queue):
            out["queue"].append({"position": i + 1, "key": e["key"],
                                 "chat_id": e.get("chat_id", ""),
                                 "note": e.get("note", ""),
                                 "enqueued_at": fmt(e["enqueued_at"])})
        print(json.dumps(out, ensure_ascii=False))
        return 0
    return with_lock(_do)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("acquire")
    a.add_argument("--key", required=True)
    a.add_argument("--chat-id", default="")
    a.add_argument("--note", default="")
    a.add_argument("--enqueue", action="store_true")
    a.add_argument("--stale-min", type=float, default=DEFAULT_STALE_MIN)
    a.set_defaults(fn=cmd_acquire)
    r = sub.add_parser("release")
    r.add_argument("--key", required=True)
    r.add_argument("--run-id", required=True)
    r.set_defaults(fn=cmd_release)
    c = sub.add_parser("cancel")
    c.add_argument("--key", required=True)
    c.set_defaults(fn=cmd_cancel)
    s = sub.add_parser("status")
    s.set_defaults(fn=cmd_status)
    args = ap.parse_args()
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
