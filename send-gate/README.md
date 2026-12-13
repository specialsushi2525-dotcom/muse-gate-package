# send-gate

Single-slot mutual exclusion + FIFO queue for serialized sends.

## Why this exists

When several agent chats share **one** external destination — a single thread
with an external AI, one shared account, one outbox — nothing stops two of
them from sending at the same time. The sends interleave, the conversation
forks, retries duplicate messages, and nobody can tell afterwards which send
landed. Etiquette ("please don't send while I'm sending") does not survive
parallel work.

send-gate turns the etiquette into a mechanism:

- **One holder at a time.** `acquire` before sending, `release` after the
  reply arrives. Everyone else waits.
- **FIFO queue, no overtaking.** With `--enqueue`, a busy gate registers you
  and tells you your position. When the holder releases, the slot is
  *transferred* to the queue head — it is never left unowned while a queue
  exists.
- **Handoff is part of the protocol.** A transfer only works if the next
  waiter learns that its turn came. The release output includes `next`
  (key, chat_id, run_id); **the releasing side is responsible for notifying
  that waiter** through whatever messaging channel the deployment has, and
  for handing over the run_id. The gate itself sends no messages — how
  chats wake each other up is the deployment's business, not the gate's.
- **Fail-closed.** Corrupt state, or a state error of any kind, exits with
  code 2 and the send does not happen. A refused or queued acquire exits 3.
  Refusal is never disguised as success.
- **Self-cleaning.** A slot held longer than `--stale-min` (default 30 min)
  is evicted on the next operation, and queue entries expire after 6 hours,
  so a crashed sender cannot block the line forever.

## Usage

```sh
# Before sending
python3 send_gate.py acquire --key my-task-id --chat-id <my chat> --note "weekly report" --enqueue
#   exit 0 + "run_id" in the JSON  -> send now, remember the run_id
#   exit 3 + "queued", "position"  -> wait; you will be notified with a run_id
#   exit 3 + "busy"                -> someone is sending; do not send
#   exit 2                         -> gate state is broken; do not send

# After the reply arrives (always release, also when the send became moot)
python3 send_gate.py release --key my-task-id --run-id <run_id>
#   If the JSON contains "next", notify that chat_id that its turn came
#   and hand it next.run_id.

python3 send_gate.py cancel --key my-task-id   # give up a queue place
python3 send_gate.py status                    # holder + queue
```

Exit codes: `0` acquired/released/done, `3` busy or queued,
`2` state error (fail-closed).

## Configuration

| Env var | Meaning |
|---|---|
| `SEND_GATE_STATE_DIR` | State directory (default: `./state` next to the script) |
| `SEND_GATE_TZ` | IANA timezone for human-readable timestamps (default: UTC) |

State is plain JSON (`slot.json`, `queue.json`) guarded by `flock`, plus an
append-only `gate_log.jsonl`. No dependencies beyond the Python 3 standard
library (3.9+ for `zoneinfo`).

## Operating notes

- The gate can only serialize senders who actually go through it. Make
  "every send acquires first" a standing rule for the agents involved.
- Pair it with a periodic `status` check (a watchdog) if a stuck holder
  would hurt: the classic failure is a holder that crashed before
  releasing. The stale-slot eviction bounds the damage to `--stale-min`,
  and a watchdog that nudges the holder's chat shortens it further.
- If a send's outcome is unknown (the sender died mid-flight), do **not**
  blindly resend: check the destination thread for whether the message
  landed, then release (or resend) accordingly.
