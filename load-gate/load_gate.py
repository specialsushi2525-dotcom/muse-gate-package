#!/usr/bin/env python3
"""load_gate.py - heavy-job gate for shared machines (class slots, FIFO, TTL, load-aware).

Use this when several agents share one machine (or a small set of machines)
and heavy jobs must not pile up: each class has ONE holder at a time, extra
jobs wait in a FIFO queue, and a monitor stops a holder that stays over the
load limits.

Classes (defined by policy.json):
  local       Jobs on this machine. Admission and monitoring read /proc
              (the RSS total of all processes visible in /proc, load
              average, PSI). No external calls.
  remote      Jobs on a remote machine (e.g. a Windows PC). Admission and
              monitoring ask an external probe command for CPU/GPU/temperature.
  remote-temp Like remote, but usage is never judged: admission checks
              that the probe answers and that the GPU temperature is
              measurable and under the guard, and the monitor enforces
              only the GPU temperature guard. For jobs that legitimately
              pin the GPU (e.g. local AI generation).

Exit codes mirror the send gate: 0 = acquired/done, 3 = busy or queued,
2 = error / fail-closed. Admission is load-aware and fail-closed: when the
load cannot be measured, the job does not start.

Holders register job PIDs with identity (pid + starttime + comm) so the
monitor can stop a runaway job safely without PID-reuse mistakes. Remote
PIDs are checked and stopped through the same external command.

External commands (the only environment coupling):
  LOAD_GATE_REMOTE_CMD  Command prefix for remote operations:
      "<cmd> probe"              -> prints one JSON object {"cpu":int,"gpu":int,"temp":int}
      "<cmd> pid-state <pid>"    -> prints the process name, or nothing (exit 0)
                                    if not running. A non-zero exit means the
                                    check itself failed: the gate treats that
                                    as "unknown", never as "not running".
      "<cmd> taskkill <pid> [--force]"
  LOAD_GATE_NOTIFY_CMD  Command invoked with the notification text as its
      single argument. Unset = notifications are only written to the log.
See examples/probe_windows_ssh.py for a Windows-over-SSH implementation.

State/policy overrides: LOAD_GATE_STATE_DIR, LOAD_GATE_POLICY.
Timezone for human output: LOAD_GATE_TZ (IANA name, default UTC).
Test hooks: LOAD_GATE_PROBE_MODE=fail | stub (LOAD_GATE_PROBE_STUB='{"cpu":10,"gpu":10,"temp":40}').
LOAD_GATE_NOTIFY_DRY=1 logs notifications instead of sending them.
"""
import argparse
import fcntl
import json
import os
import shlex
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

BASE = os.path.dirname(os.path.abspath(__file__))
STATE = os.environ.get("LOAD_GATE_STATE_DIR", os.path.join(BASE, "state"))
POLICY_PATH = os.environ.get("LOAD_GATE_POLICY", os.path.join(BASE, "policy.json"))
CLASSES = ("remote", "local", "remote-temp")
try:
    TZ = ZoneInfo(os.environ.get("LOAD_GATE_TZ", "UTC"))
except Exception:
    TZ = timezone.utc
DEFAULT_TTL_MIN = 240
QUEUE_TTL_SEC = 6 * 3600
PROBE_CACHE_SEC = 20
MONITOR_INTERVAL = int(os.environ.get("LOAD_GATE_MONITOR_INTERVAL", "45"))
TEMP_MAX_C = 85  # GPU temperature hard guard: always on, not policy-driven
STOP_WAIT_SEC = 12
REMOTE_CMD = os.environ.get("LOAD_GATE_REMOTE_CMD", "")
NOTIFY_CMD = os.environ.get("LOAD_GATE_NOTIFY_CMD", "")


class StateError(Exception):
    """A state or policy file exists but cannot be parsed (fail-closed)."""


class RemoteProbeError(Exception):
    """The remote pid-state check could not be performed at all (unknown)."""


def now_iso():
    return datetime.now(TZ).isoformat(timespec="seconds")


def log_event(ev, **kw):
    os.makedirs(STATE, exist_ok=True)
    rec = {"ts": now_iso(), "event": ev}
    rec.update(kw)
    with open(os.path.join(STATE, "gate_log.jsonl"), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


DEFAULT_POLICY = {
    "remote": {"cpu_max": 70, "gpu_max": 80},
    "remote-temp": {},
    "local": {"rss_total_gb": 3.5, "loadavg1_max": 2.0,
                 "io_psi_some10_max": 30, "io_psi_full10_max": 20,
                 "mem_psi_some60_max": 10},
    "overrides": {},
}


def load_policy():
    try:
        with open(POLICY_PATH, encoding="utf-8") as f:
            raw = json.load(f)
    except FileNotFoundError:
        # Fresh install: no policy file yet, use the built-in defaults.
        raw = json.loads(json.dumps(DEFAULT_POLICY))
    except Exception:
        # A policy file that exists but is broken must not silently loosen
        # or reset the limits: fail closed.
        raise StateError("corrupt policy file: %s" % POLICY_PATH)
    eff = {c: dict(raw.get(c, {})) for c in CLASSES}
    now = datetime.now(TZ)
    for cls, ov in (raw.get("overrides") or {}).items():
        if cls not in eff:
            continue
        exp = None
        try:
            exp = datetime.fromisoformat(ov["expires_at"]) if ov.get("expires_at") else None
        except Exception:
            exp = None
        if exp is not None and exp > now:
            for k, v in ov.items():
                if k != "expires_at":
                    eff[cls][k] = v
    return raw, eff


def slot_path(cls):
    return os.path.join(STATE, "slot-%s.json" % cls)


def queue_path(cls):
    return os.path.join(STATE, "queue-%s.json" % cls)


def read_json(path, default, strict=False):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default
    except Exception:
        if strict:
            raise StateError("corrupt state file: %s" % path)
        return default


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)


class GateLock:
    def __enter__(self):
        os.makedirs(STATE, exist_ok=True)
        self.f = open(os.path.join(STATE, "gate.lock"), "a+")
        fcntl.flock(self.f, fcntl.LOCK_EX)
        return self

    def __exit__(self, *a):
        fcntl.flock(self.f, fcntl.LOCK_UN)
        self.f.close()


# ---------- process identity ----------

def proc_identity(pid):
    try:
        with open("/proc/%d/stat" % pid) as f:
            stat = f.read()
        lp, rp = stat.find("("), stat.rfind(")")
        comm = stat[lp + 1:rp]
        fields = stat[rp + 2:].split()
        starttime = int(fields[19])
        return {"pid": int(pid), "starttime": starttime, "comm": comm}
    except Exception:
        return None


def identity_alive(rec):
    if not rec:
        return False
    cur = proc_identity(rec.get("pid", -1))
    if not (cur and cur["starttime"] == rec.get("starttime") and cur["comm"] == rec.get("comm")):
        return False
    # A zombie still matches on identity but is already dead; without this
    # check a stop would wait out the full timeout and report still_alive.
    try:
        with open("/proc/%d/stat" % rec["pid"]) as f:
            stat = f.read()
        if stat[stat.rfind(")") + 2:].split()[0] == "Z":
            return False
    except Exception:
        pass
    return True


def pid_alive(pid):
    try:
        os.kill(int(pid), 0)
        return True
    except Exception:
        return False


# ---------- probes ----------

def local_probe():
    rss_kb = 0
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            with open("/proc/%s/status" % name) as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        rss_kb += int(line.split()[1])
                        break
        except Exception:
            pass
    with open("/proc/loadavg") as f:
        load1 = float(f.read().split()[0])

    def psi(path, kind, window):
        try:
            with open(path) as f:
                for line in f:
                    if line.startswith(kind):
                        for tok in line.split():
                            if tok.startswith(window + "="):
                                return float(tok.split("=")[1])
        except Exception:
            pass
        return 0.0

    return {
        "rss_gb": round(rss_kb / 1024 / 1024, 3),
        "load1": load1,
        "io_some10": psi("/proc/pressure/io", "some", "avg10"),
        "io_full10": psi("/proc/pressure/io", "full", "avg10"),
        "mem_some60": psi("/proc/pressure/memory", "some", "avg60"),
    }


def local_over(m, lim):
    over = []
    if m["rss_gb"] > lim.get("rss_total_gb", 3.5):
        over.append("rss_gb=%.2f>%.2f" % (m["rss_gb"], lim["rss_total_gb"]))
    if m["load1"] > lim.get("loadavg1_max", 2.0):
        over.append("load1=%.2f>%.2f" % (m["load1"], lim["loadavg1_max"]))
    if m["io_some10"] > lim.get("io_psi_some10_max", 30):
        over.append("io_some10=%.1f>%.1f" % (m["io_some10"], lim["io_psi_some10_max"]))
    if m["io_full10"] > lim.get("io_psi_full10_max", 20):
        over.append("io_full10=%.1f>%.1f" % (m["io_full10"], lim["io_psi_full10_max"]))
    if m["mem_some60"] > lim.get("mem_psi_some60_max", 10):
        over.append("mem_some60=%.1f>%.1f" % (m["mem_some60"], lim["mem_psi_some60_max"]))
    return over


def remote_probe(use_cache=True):
    mode = os.environ.get("LOAD_GATE_PROBE_MODE", "")
    if mode == "fail":
        return None
    if mode == "stub":
        try:
            stub_file = os.environ.get("LOAD_GATE_PROBE_STUB_FILE", "")
            if stub_file:
                with open(stub_file, encoding="utf-8") as f:
                    return json.load(f)
            return json.loads(os.environ.get("LOAD_GATE_PROBE_STUB", "{}"))
        except Exception:
            return None
    cache_path = os.path.join(STATE, "probe_cache.json")
    if use_cache:
        c = read_json(cache_path, None)
        if c and time.time() - c.get("ts", 0) < PROBE_CACHE_SEC:
            out = dict(c)
            out["cached"] = True
            return out
    if not REMOTE_CMD:
        return None
    try:
        r = subprocess.run(shlex.split(REMOTE_CMD) + ["probe"],
                           capture_output=True, text=True, timeout=60)
        val = None
        for line in (r.stdout or "").splitlines():
            line = line.strip()
            if line.startswith("{"):
                try:
                    val = json.loads(line)
                except Exception:
                    pass
        if val is None or val.get("cpu") is None or val.get("gpu") is None:
            return None
        val["ts"] = time.time()
        write_json(cache_path, val)
        val = dict(val)
        val["cached"] = False
        return val
    except Exception:
        return None


def remote_over(m, lim):
    over = []
    if m.get("cpu") is not None and m["cpu"] > lim.get("cpu_max", 70):
        over.append("cpu=%s>%s" % (m["cpu"], lim["cpu_max"]))
    if m.get("gpu") is not None and m["gpu"] > lim.get("gpu_max", 80):
        over.append("gpu=%s>%s" % (m["gpu"], lim["gpu_max"]))
    return over


# ---------- notifications ----------

def notify(text, key=None):
    log_event("notify", text=text, dry=bool(os.environ.get("LOAD_GATE_NOTIFY_DRY")))
    if os.environ.get("LOAD_GATE_NOTIFY_DRY") or not NOTIFY_CMD:
        return
    try:
        subprocess.run(shlex.split(NOTIFY_CMD) + [text],
                       capture_output=True, text=True, timeout=40)
    except Exception:
        pass


# ---------- slot helpers ----------

def start_monitor(cls, run_id):
    """Start the load/temperature monitor for a holder (remote classes only).

    Called on direct acquisition AND on every queue transfer, so a holder
    who received the slot from the queue is monitored exactly like a direct
    acquirer. Best-effort: a failed spawn is logged, never raised.
    """
    if cls not in ("remote", "remote-temp"):
        return
    try:
        subprocess.Popen([sys.executable, os.path.abspath(__file__), "monitor",
                          "--class", cls, "--run-id", run_id],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         start_new_session=True)
        log_event("monitor_started", cls=cls, run_id=run_id)
    except Exception:
        log_event("monitor_start_failed", cls=cls, run_id=run_id)


def grant(cls, key, chat_id, note, ttl_min, transferred=False):
    slot = {
        "class": cls, "holder_key": key, "holder_chat_id": chat_id, "note": note,
        "run_id": uuid.uuid4().hex[:16], "acquired_at": time.time(),
        "acquired_iso": now_iso(), "ttl_min": ttl_min, "transferred": transferred,
        "pid_records": [], "remote_pid": None,
    }
    write_json(slot_path(cls), slot)
    log_event("acquire", cls=cls, key=key, run_id=slot["run_id"], transferred=transferred)
    return slot


def pop_queue_head(cls):
    q = read_json(queue_path(cls), [], strict=True)
    now = time.time()
    q = [e for e in q if now - e.get("enqueued_ts", 0) < QUEUE_TTL_SEC]
    head = q.pop(0) if q else None
    write_json(queue_path(cls), q)
    return head


def peek_queue_head(cls):
    """Oldest non-expired queue entry, or None. Does not modify the queue."""
    q = read_json(queue_path(cls), [], strict=True)
    now = time.time()
    q = [e for e in q if now - e.get("enqueued_ts", 0) < QUEUE_TTL_SEC]
    return q[0] if q else None


def release_locked(cls, slot):
    """Release current slot; grant to queue head if any. Returns next info or None."""
    if os.path.exists(slot_path(cls)):
        os.remove(slot_path(cls))
    log_event("release", cls=cls, key=slot.get("holder_key"), run_id=slot.get("run_id"))
    head = pop_queue_head(cls)
    if head:
        nxt = grant(cls, head["key"], head.get("chat_id", ""), head.get("note", ""),
                    head.get("ttl_min", DEFAULT_TTL_MIN), transferred=True)
        start_monitor(cls, nxt["run_id"])
        return {"key": nxt["holder_key"], "chat_id": nxt["holder_chat_id"], "run_id": nxt["run_id"]}
    return None


def enqueue(cls, key, chat_id, note, ttl_min):
    q = read_json(queue_path(cls), [], strict=True)
    now = time.time()
    q = [e for e in q if now - e.get("enqueued_ts", 0) < QUEUE_TTL_SEC]
    for i, e in enumerate(q):
        if e["key"] == key:
            return i + 1
    q.append({"key": key, "chat_id": chat_id, "note": note, "ttl_min": ttl_min,
              "enqueued_ts": now, "enqueued_at": now_iso()})
    write_json(queue_path(cls), q)
    log_event("enqueue", cls=cls, key=key, position=len(q))
    return len(q)


# ---------- safe stop ----------

def stop_local_pid(rec):
    """Identity-checked staged group stop. Returns outcome string."""
    pid = rec.get("pid")
    if not pid or pid in (1, os.getpid()):
        return "skipped_unsafe_pid"
    if not identity_alive(rec):
        if pid_alive(pid):
            return "identity_mismatch_not_stopped"
        return "already_dead"
    try:
        pgid = os.getpgid(pid)
    except Exception:
        return "already_dead"
    # If the target shares the caller's own process group (possible when a
    # job was launched from an agent's shell and attached manually), a group
    # kill would take the caller down with it. Fall back to the single PID.
    same_group = (pgid == os.getpgid(os.getpid()))

    def _send(sig):
        if same_group:
            os.kill(pid, sig)
        else:
            os.killpg(pgid, sig)

    try:
        _send(signal.SIGTERM)
    except Exception:
        return "already_dead"
    deadline = time.time() + STOP_WAIT_SEC
    while time.time() < deadline:
        if not identity_alive(rec):
            return "terminated"
        time.sleep(0.5)
    if identity_alive(rec):
        try:
            _send(signal.SIGKILL)
        except Exception:
            pass
        time.sleep(0.5)
        return "killed" if not identity_alive(rec) else "still_alive"
    return "terminated"


def remote_taskkill(remote_pid_rec, force):
    if not REMOTE_CMD:
        return
    args = shlex.split(REMOTE_CMD) + ["taskkill", str(remote_pid_rec.get("pid"))]
    if force:
        args.append("--force")
    try:
        subprocess.run(args, capture_output=True, text=True, timeout=60)
    except Exception:
        pass


def remote_pid_state(remote_pid_rec):
    """Process name if running, None if confirmed not running (empty output,
    exit 0). Raises RemoteProbeError when the check itself failed (no remote
    command configured, transport error, or a non-zero exit): an
    unmeasurable remote must never be mistaken for a dead process.
    """
    if not REMOTE_CMD:
        raise RemoteProbeError("LOAD_GATE_REMOTE_CMD is not set")
    try:
        r = subprocess.run(shlex.split(REMOTE_CMD) + ["pid-state", str(int(remote_pid_rec.get("pid")))],
                           capture_output=True, text=True, timeout=60)
    except Exception as e:
        raise RemoteProbeError(str(e))
    if r.returncode != 0:
        raise RemoteProbeError("pid-state exited with %d" % r.returncode)
    for line in (r.stdout or "").splitlines():
        line = line.strip()
        if line:
            return line
    return None


def stop_remote_pid(rec):
    def _dead():
        """True only when 'not running' is confirmed; unknown counts as alive."""
        try:
            return remote_pid_state(rec) is None
        except RemoteProbeError:
            return False

    try:
        name = remote_pid_state(rec)
    except RemoteProbeError:
        return "unknown_not_stopped"
    if name is None:
        return "already_dead"
    if rec.get("name") and name.lower() != str(rec["name"]).lower():
        return "identity_mismatch_not_stopped"
    remote_taskkill(rec, force=False)
    deadline = time.time() + STOP_WAIT_SEC
    while time.time() < deadline:
        if _dead():
            return "terminated"
        time.sleep(1)
    try:
        name2 = remote_pid_state(rec)
    except RemoteProbeError:
        return "unknown_not_stopped"
    if name2 is None:
        return "terminated"
    if rec.get("name") and name2.lower() != str(rec["name"]).lower():
        return "identity_mismatch_not_stopped"
    remote_taskkill(rec, force=True)
    time.sleep(1)
    try:
        return "killed" if remote_pid_state(rec) is None else "still_alive"
    except RemoteProbeError:
        return "unknown_not_stopped"


def perform_stop(cls, slot, reason):
    outcomes = {}
    for rec in slot.get("pid_records") or []:
        outcomes["local:%s" % rec.get("pid")] = stop_local_pid(rec)
    if slot.get("remote_pid"):
        outcomes["remote:%s" % slot["remote_pid"].get("pid")] = stop_remote_pid(slot["remote_pid"])
    with GateLock():
        cur = read_json(slot_path(cls), None, strict=True)
        nxt = None
        if cur and cur.get("run_id") == slot.get("run_id"):
            nxt = release_locked(cls, cur)
    log_event("safe_stop", cls=cls, key=slot.get("holder_key"), reason=reason, outcomes=outcomes, next=nxt)
    notify("[load-gate] safe stop: job '%s' in class %s was stopped. reason: %s / outcomes: %s" %
           (slot.get("holder_key"), cls, reason, json.dumps(outcomes, ensure_ascii=False)),
           key="load-gate:%s:stopped" % slot.get("holder_key"))
    return outcomes


# ---------- commands ----------

def cmd_acquire(a):
    _, eff = load_policy()
    lim = eff[a.cls]
    with GateLock():
        slot = read_json(slot_path(a.cls), None, strict=True)
        if slot:
            age_min = (time.time() - slot.get("acquired_at", 0)) / 60
            if age_min > slot.get("ttl_min", DEFAULT_TTL_MIN):
                alive = [r for r in (slot.get("pid_records") or []) if identity_alive(r)]
                pc_alive = False
                if slot.get("remote_pid"):
                    try:
                        pc_alive = remote_pid_state(slot["remote_pid"]) is not None
                    except RemoteProbeError:
                        # Unmeasurable is not dead: fail closed, keep the slot.
                        pc_alive = True
                        log_event("stale_unknown_remote", cls=a.cls, holder=slot.get("holder_key"))
                if alive or pc_alive:
                    log_event("stale_alive", cls=a.cls, holder=slot.get("holder_key"))
                    print(json.dumps({"result": "stale_alive", "class": a.cls,
                                      "holder_key": slot.get("holder_key"),
                                      "holder_chat_id": slot.get("holder_chat_id", ""),
                                      "age_min": round(age_min, 1)}, ensure_ascii=False))
                    return 2
                log_event("ttl_reclaim", cls=a.cls, holder=slot.get("holder_key"))
                nxt = release_locked(a.cls, slot)
                if nxt:
                    pos = enqueue(a.cls, a.key, a.chat_id, a.note, a.ttl_min) if a.enqueue else None
                    print(json.dumps({"result": "busy_transferred", "class": a.cls, "next": nxt,
                                      "position": pos}, ensure_ascii=False))
                    return 3
                slot = None
            else:
                if a.enqueue:
                    pos = enqueue(a.cls, a.key, a.chat_id, a.note, a.ttl_min)
                    print(json.dumps({"result": "queued", "class": a.cls, "position": pos}, ensure_ascii=False))
                else:
                    print(json.dumps({"result": "busy", "class": a.cls,
                                      "holder_key": slot.get("holder_key")}, ensure_ascii=False))
                return 3
        # capacity check
        if a.cls == "remote-temp":
            m = remote_probe()
            if m is None:
                log_event("probe_failed", cls=a.cls, key=a.key)
                print(json.dumps({"result": "probe_failed", "class": a.cls}, ensure_ascii=False))
                return 2
            # remote-temp: usage is never judged, but the GPU temperature
            # guard is its only protection, so an unmeasurable temperature
            # fails closed and an already-overheated GPU refuses admission.
            if m.get("temp") is None:
                log_event("probe_failed", cls=a.cls, key=a.key, detail="temp unmeasurable")
                print(json.dumps({"result": "probe_failed", "class": a.cls}, ensure_ascii=False))
                return 2
            if m["temp"] > TEMP_MAX_C:
                over = ["temp=%s>%s" % (m["temp"], TEMP_MAX_C)]
                if a.enqueue:
                    pos = enqueue(a.cls, a.key, a.chat_id, a.note, a.ttl_min)
                    print(json.dumps({"result": "queued_over_limit", "class": a.cls,
                                      "position": pos, "over": over}, ensure_ascii=False))
                else:
                    print(json.dumps({"result": "over_limit", "class": a.cls, "over": over},
                                     ensure_ascii=False))
                return 3
        elif a.cls == "remote":
            m = remote_probe()
            if m is None:
                log_event("probe_failed", cls=a.cls, key=a.key)
                print(json.dumps({"result": "probe_failed", "class": a.cls}, ensure_ascii=False))
                return 2
            over = remote_over(m, lim)
            if m.get("temp") is not None and m["temp"] > TEMP_MAX_C:
                over.append("temp=%s>%s" % (m["temp"], TEMP_MAX_C))
            if over:
                if a.enqueue:
                    pos = enqueue(a.cls, a.key, a.chat_id, a.note, a.ttl_min)
                    print(json.dumps({"result": "queued_over_limit", "class": a.cls,
                                      "position": pos, "over": over}, ensure_ascii=False))
                else:
                    print(json.dumps({"result": "over_limit", "class": a.cls, "over": over}, ensure_ascii=False))
                return 3
        else:
            m = local_probe()
            over = local_over(m, lim)
            if over:
                if a.enqueue:
                    pos = enqueue(a.cls, a.key, a.chat_id, a.note, a.ttl_min)
                    print(json.dumps({"result": "queued_over_limit", "class": a.cls,
                                      "position": pos, "over": over, "metrics": m}, ensure_ascii=False))
                else:
                    print(json.dumps({"result": "over_limit", "class": a.cls, "over": over, "metrics": m},
                                     ensure_ascii=False))
                return 3
        # FIFO fairness: the slot is free and capacity is fine, but someone
        # queued earlier (e.g. while over the limit). Never overtake them:
        # hand the slot to the queue head and report busy_transferred.
        head = peek_queue_head(a.cls)
        if head and head.get("key") != a.key:
            popped = pop_queue_head(a.cls)
            if popped:
                s2 = grant(a.cls, popped["key"], popped.get("chat_id", ""),
                           popped.get("note", ""), popped.get("ttl_min", DEFAULT_TTL_MIN),
                           transferred=True)
                start_monitor(a.cls, s2["run_id"])
                nxt = {"key": s2["holder_key"], "chat_id": s2["holder_chat_id"],
                       "run_id": s2["run_id"]}
                if a.enqueue:
                    pos = enqueue(a.cls, a.key, a.chat_id, a.note, a.ttl_min)
                    print(json.dumps({"result": "busy_transferred", "class": a.cls,
                                      "next": nxt, "position": pos}, ensure_ascii=False))
                else:
                    print(json.dumps({"result": "busy", "class": a.cls,
                                      "holder_key": popped["key"], "next": nxt},
                                     ensure_ascii=False))
                return 3
        if head and head.get("key") == a.key:
            pop_queue_head(a.cls)  # consume own entry; granting to self below
        slot = grant(a.cls, a.key, a.chat_id, a.note, a.ttl_min)
        run_id = slot["run_id"]
    if not a.no_monitor:
        start_monitor(a.cls, run_id)
    print(json.dumps({"result": "acquired", "class": a.cls, "run_id": run_id}, ensure_ascii=False))
    return 0


def cmd_release(a):
    with GateLock():
        slot = read_json(slot_path(a.cls), None, strict=True)
        if not slot:
            print(json.dumps({"result": "not_held", "class": a.cls}, ensure_ascii=False))
            return 2
        if slot.get("run_id") != a.run_id:
            print(json.dumps({"result": "run_id_mismatch", "class": a.cls}, ensure_ascii=False))
            return 2
        nxt = release_locked(a.cls, slot)
    out = {"result": "released", "class": a.cls}
    if nxt:
        out["next"] = nxt
    print(json.dumps(out, ensure_ascii=False))
    return 0


def cmd_cancel(a):
    with GateLock():
        q = read_json(queue_path(a.cls), [], strict=True)
        q2 = [e for e in q if e["key"] != a.key]
        write_json(queue_path(a.cls), q2)
    print(json.dumps({"result": "cancelled" if len(q2) != len(q) else "not_found", "class": a.cls},
                     ensure_ascii=False))
    return 0


def cmd_attach(a):
    with GateLock():
        slot = read_json(slot_path(a.cls), None, strict=True)
        if not slot or slot.get("run_id") != a.run_id:
            print(json.dumps({"result": "run_id_mismatch", "class": a.cls}, ensure_ascii=False))
            return 2
        if a.pid:
            ident = proc_identity(a.pid)
            if not ident:
                print(json.dumps({"result": "pid_not_found", "class": a.cls,
                                  "hint": "--pid is for local processes. For remote processes use --remote-pid <PID> --remote-name <NAME>"},
                                 ensure_ascii=False))
                return 2
            slot.setdefault("pid_records", []).append(ident)
        if a.remote_pid:
            slot["remote_pid"] = {"pid": a.remote_pid, "name": a.remote_name or ""}
        write_json(slot_path(a.cls), slot)
    print(json.dumps({"result": "attached", "class": a.cls, "slot_pids": slot.get("pid_records"),
                      "remote_pid": slot.get("remote_pid")}, ensure_ascii=False))
    return 0


OVERRIDE_CPU_MAX = 90
OVERRIDE_GPU_MAX = 100
OVERRIDE_MAX_HOURS = 12


def write_policy_atomic(raw):
    tmp = POLICY_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(raw, f, ensure_ascii=False)
    os.replace(tmp, POLICY_PATH)


def cmd_override_set(a):
    try:
        until = datetime.fromisoformat(a.until)
    except Exception:
        print(json.dumps({"result": "invalid_until", "until": a.until}, ensure_ascii=False))
        return 2
    if until.tzinfo is None:
        until = until.replace(tzinfo=TZ)
    now = datetime.now(TZ)
    if until <= now:
        print(json.dumps({"result": "until_in_past", "until": a.until}, ensure_ascii=False))
        return 2
    if (until - now).total_seconds() > OVERRIDE_MAX_HOURS * 3600:
        print(json.dumps({"result": "until_too_far", "max_hours": OVERRIDE_MAX_HOURS}, ensure_ascii=False))
        return 2
    try:
        with open(POLICY_PATH, encoding="utf-8") as f:
            raw = json.load(f)
    except FileNotFoundError:
        raw = json.loads(json.dumps(DEFAULT_POLICY))
    except Exception:
        raise StateError("corrupt policy file: %s" % POLICY_PATH)
    raw.setdefault("overrides", {})["remote"] = {
        "cpu_max": OVERRIDE_CPU_MAX, "gpu_max": OVERRIDE_GPU_MAX,
        "expires_at": until.isoformat(),
    }
    write_policy_atomic(raw)
    _, eff = load_policy()
    log_event("override_set", until=until.isoformat())
    print(json.dumps({"result": "override_set", "until": until.isoformat(),
                      "remote_effective": eff["remote"]}, ensure_ascii=False))
    return 0


def cmd_override_clear(a):
    try:
        with open(POLICY_PATH, encoding="utf-8") as f:
            raw = json.load(f)
    except FileNotFoundError:
        raw = json.loads(json.dumps(DEFAULT_POLICY))
    except Exception:
        raise StateError("corrupt policy file: %s" % POLICY_PATH)
    existed = "remote" in (raw.get("overrides") or {})
    if existed:
        del raw["overrides"]["remote"]
        write_policy_atomic(raw)
    _, eff = load_policy()
    log_event("override_clear", existed=existed)
    print(json.dumps({"result": "override_cleared", "was_active": existed,
                      "remote_effective": eff["remote"]}, ensure_ascii=False))
    return 0


def cmd_status(a):
    raw, eff = load_policy()
    out = {"policy_effective": eff, "overrides": raw.get("overrides") or {}, "classes": {}}
    for cls in CLASSES:
        slot = read_json(slot_path(cls), None, strict=True)
        q = read_json(queue_path(cls), [], strict=True)
        info = {"held": bool(slot), "queue_len": len(q)}
        if slot:
            info.update({"holder_key": slot.get("holder_key"), "holder_chat_id": slot.get("holder_chat_id", ""),
                         "run_id": slot.get("run_id"), "transferred": bool(slot.get("transferred")),
                         "age_min": round((time.time() - slot.get("acquired_at", 0)) / 60, 1),
                         "pid_records": slot.get("pid_records"), "remote_pid": slot.get("remote_pid")})
        if cls == "local":
            m = local_probe()
            info["metrics"] = m
            info["over"] = local_over(m, eff[cls])
        out["classes"][cls] = info
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


def cmd_monitor(a):
    streak = 0
    temp_streak = 0
    fail_streak = 0
    while True:
        time.sleep(MONITOR_INTERVAL)
        slot = read_json(slot_path(a.cls), None, strict=True)
        if not slot or slot.get("run_id") != a.run_id:
            return 0
        _, eff = load_policy()  # re-read each cycle: expiry/clear apply live
        lim = eff[a.cls]
        m = remote_probe(use_cache=False)
        if m is None:
            fail_streak += 1
            log_event("monitor_probe_failed", cls=a.cls, run_id=a.run_id, streak=fail_streak)
            if fail_streak == 3:
                notify("[load-gate] class %s: load probe failed 3 times in a row while monitoring job '%s'. The job is NOT stopped; monitoring continues." %
                       (a.cls, slot.get("holder_key")))
            continue
        fail_streak = 0
        temp = m.get("temp")
        if temp is not None and temp > TEMP_MAX_C:
            temp_streak += 1
            log_event("monitor_temp_over", cls=a.cls, run_id=a.run_id, streak=temp_streak, temp=temp)
            if temp_streak >= 2:
                perform_stop(a.cls, slot, "GPU temperature over limit (%s C) twice in a row" % temp)
                return 0
        else:
            temp_streak = 0
        if a.cls == "remote-temp":
            log_event("monitor_metrics", cls=a.cls, run_id=a.run_id,
                      cpu=m.get("cpu"), gpu=m.get("gpu"), temp=m.get("temp"))
            over = []
        else:
            over = remote_over(m, lim)
        if over:
            streak += 1
            log_event("monitor_over", cls=a.cls, run_id=a.run_id, streak=streak, over=over)
            if streak >= 2:
                perform_stop(a.cls, slot, "load over limit twice in a row: " + ", ".join(over))
                return 0
        else:
            streak = 0


def cmd_stop(a):
    slot = read_json(slot_path(a.cls), None, strict=True)
    if not slot or slot.get("run_id") != a.run_id:
        print(json.dumps({"result": "run_id_mismatch", "class": a.cls}, ensure_ascii=False))
        return 2
    outcomes = perform_stop(a.cls, slot, a.reason or "manual stop")
    print(json.dumps({"result": "stopped", "class": a.cls, "outcomes": outcomes}, ensure_ascii=False))
    return 0


def cmd_run(a):
    cmd = a.command
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    if not cmd:
        print(json.dumps({"result": "no_command"}, ensure_ascii=False))
        return 2
    sub = argparse.Namespace(cls=a.cls, key=a.key, chat_id=a.chat_id, note=a.note,
                             ttl_min=a.ttl_min, enqueue=False, no_monitor=False)
    # acquire in-process (reuse CLI path by capturing its exit code via function call)
    import io
    from contextlib import redirect_stdout
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = cmd_acquire(sub)
    if rc != 0:
        sys.stdout.write(buf.getvalue())
        return rc
    run_id = json.loads(buf.getvalue())["run_id"]
    argv = cmd
    if a.cls == "local":
        argv = ["nice", "-n", "10", "ionice", "-c", "2", "-n", "7"] + cmd
    proc = subprocess.Popen(argv, start_new_session=True)
    with GateLock():
        slot = read_json(slot_path(a.cls), None)
        if slot and slot.get("run_id") == run_id:
            ident = proc_identity(proc.pid)
            if ident:
                slot.setdefault("pid_records", []).append(ident)
                write_json(slot_path(a.cls), slot)
    try:
        rc_child = proc.wait()
    except KeyboardInterrupt:
        proc.terminate()
        rc_child = proc.wait()
    rel = argparse.Namespace(cls=a.cls, run_id=run_id)
    buf2 = io.StringIO()
    with redirect_stdout(buf2):
        cmd_release(rel)
    print(json.dumps({"result": "ran", "class": a.cls, "child_exit": rc_child,
                      "release": json.loads(buf2.getvalue())}, ensure_ascii=False))
    return 0


def main():
    p = argparse.ArgumentParser(prog="load_gate.py")
    sub = p.add_subparsers(dest="cmd", required=True)

    def common(sp, need_key=False):
        sp.add_argument("--class", dest="cls", required=True, choices=CLASSES)
        if need_key:
            sp.add_argument("--key", required=True)
            sp.add_argument("--chat-id", default="")
            sp.add_argument("--note", default="")
            sp.add_argument("--ttl-min", type=int, default=DEFAULT_TTL_MIN)
            sp.add_argument("--enqueue", action="store_true")

    sp = sub.add_parser("acquire"); common(sp, True); sp.add_argument("--no-monitor", action="store_true")
    sp = sub.add_parser("release"); common(sp); sp.add_argument("--run-id", required=True)
    sp = sub.add_parser("cancel"); common(sp); sp.add_argument("--key", required=True)
    sp = sub.add_parser("attach"); common(sp); sp.add_argument("--run-id", required=True)
    sp.add_argument("--pid", type=int); sp.add_argument("--remote-pid", type=int); sp.add_argument("--remote-name", default="")
    sp = sub.add_parser("status")
    sp = sub.add_parser("override-set"); sp.add_argument("--until", required=True)
    sp = sub.add_parser("override-clear")
    sp = sub.add_parser("monitor"); common(sp); sp.add_argument("--run-id", required=True)
    sp = sub.add_parser("stop"); common(sp); sp.add_argument("--run-id", required=True); sp.add_argument("--reason", default="")
    sp = sub.add_parser("run"); common(sp, True); sp.add_argument("command", nargs=argparse.REMAINDER)
    a = p.parse_args()
    fn = {"acquire": cmd_acquire, "release": cmd_release, "cancel": cmd_cancel,
          "attach": cmd_attach, "status": cmd_status, "monitor": cmd_monitor,
          "stop": cmd_stop, "run": cmd_run,
          "override-set": cmd_override_set, "override-clear": cmd_override_clear}[a.cmd]
    try:
        return fn(a)
    except StateError as e:
        try:
            log_event("state_error", detail=str(e))
        except Exception:
            pass
        print(json.dumps({"result": "state_error", "detail": str(e)}, ensure_ascii=False))
        return 2


if __name__ == "__main__":
    sys.exit(main())
