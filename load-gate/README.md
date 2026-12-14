# load-gate

Class-based heavy-job gate for machines shared by several agents: one holder
per class, FIFO queue, load-aware admission, and a monitor that safely stops
a holder which stays over the limits.

## Why this exists

Agents sharing one PC (or one VM) will eventually start heavy jobs on top of
each other — two simulations, a render and a benchmark at once — and the
machine falls over, or the human's game does. load-gate serializes heavy
work and adds the part a plain lock cannot do: it **measures the machine**
before admitting a job and **keeps measuring** while the job runs.

- **Classes.** Each class has one slot. `local` jobs run on the gate's own
  machine and are measured via `/proc`. `remote` jobs run on another
  machine whose load comes from an external probe command. `remote-temp`
  is for jobs that legitimately pin a GPU (local AI generation): usage is
  never judged, only the GPU temperature guard applies.
- **Load-aware admission, fail-closed.** A job starts only if the measured
  load is under the class limits in `policy.json`. If the load cannot be
  measured at all, the job does not start (exit 2).
- **Monitor with a hard temperature guard.** While a remote-class job runs,
  a monitor re-checks every 45 s. Two consecutive over-limit readings stop
  the job; a GPU temperature above 85 °C (a code constant, deliberately not
  policy-driven) stops it regardless of any override.
- **Safe stop.** Jobs register their PIDs together with identity
  (pid + start time + process name). A stop only happens when the identity
  still matches, and proceeds in stages (graceful first, forced later), so
  a recycled PID is never killed by mistake.
- **Time-boxed overrides.** `override-set --until <ISO time>` temporarily
  relaxes the `remote` limits (e.g. while the owner is away), capped at
  12 hours, and expires on its own. The temperature guard cannot be
  overridden.

## Usage

```sh
cp policy.sample.json policy.json   # and edit the limits

python3 load_gate.py acquire --class remote --key my-job --enqueue
#   exit 0 -> acquired (JSON has run_id); a monitor starts for remote classes
#   exit 3 -> busy / queued / over the load limits (JSON says which)
#   exit 2 -> load could not be measured, or state error: do not start

python3 load_gate.py attach --class remote --run-id <id> --pid <local pid>
python3 load_gate.py attach --class remote --run-id <id> --remote-pid <pid> --remote-name <process name>
python3 load_gate.py release --class remote --run-id <id>   # "next" = handoff, as in send-gate
python3 load_gate.py run --class local --key my-job -- <command...>  # acquire -> run -> release
python3 load_gate.py status
python3 load_gate.py override-set --until 2027-01-01T09:00:00+09:00
python3 load_gate.py override-clear
```

Exit codes: `0` acquired/done, `3` busy/queued/over-limit, `2` error
(fail-closed).

## Environment coupling (by design, three commands)

Everything machine-specific goes through external commands, so the gate
itself stays portable:

| Env var | Contract |
|---|---|
| `LOAD_GATE_REMOTE_CMD` | Prefix for remote operations: `<cmd> probe` prints one JSON object `{"cpu":int,"gpu":int,"temp":int}`; `<cmd> pid-state <pid>` prints the process name, or nothing (exit 0) if not running — a non-zero exit means the check itself failed and is treated as "unknown", never as "not running"; `<cmd> taskkill <pid> [--force]` stops it |
| `LOAD_GATE_NOTIFY_CMD` | Invoked with the notification text as a single argument. Unset = notifications only go to the gate log |
| `LOAD_GATE_STATE_DIR` / `LOAD_GATE_POLICY` | State directory / policy file location |
| `LOAD_GATE_TZ` | IANA timezone for timestamps (default UTC) |
| `LOAD_GATE_PROBE_MODE` | `fail` or `stub` for tests (with `LOAD_GATE_PROBE_STUB`) |
| `LOAD_GATE_NOTIFY_DRY` | `1` = log notifications instead of sending |

`examples/probe_windows_ssh.py` is a working `LOAD_GATE_REMOTE_CMD` for a
Windows PC over SSH (PowerShell + nvidia-smi). Notifications are the
deployment's business: point `LOAD_GATE_NOTIFY_CMD` at any script that
takes a message — a chat webhook, a mailer, a desktop notifier.

## Notes

- The handoff rule is the same as send-gate's: when `release` returns
  `next`, the releasing side notifies that waiter. The gate sends nothing
  itself (except the optional safe-stop/probe-failure notifications).
- `policy.json` holds *your* limits — CPU/GPU percentages for `remote`,
  and for `local`: the RSS total of all processes visible in `/proc`,
  load average, and Linux PSI thresholds. Host-wide free-memory figures
  are deliberately not used: on shared hosts they describe the
  neighbours, not you.
- The monitor also starts when a slot reaches a holder through the
  queue (transfer), not only on direct acquisition, so transferred
  holders get the same over-limit and temperature protection.
- The queue is strictly FIFO: if a slot is free but a waiter queued
  earlier (e.g. while the load was over the limit), a new acquirer
  cannot overtake them — the slot goes to the queue head and the
  acquirer is told `busy_transferred` with the `next` to wake.
- State and policy files are fail-closed: a file that exists but cannot
  be parsed stops the gate with `state_error` (exit 2) instead of being
  silently treated as "empty" or reset to defaults.
- Admission checks the GPU temperature too: above 85 °C is refused up
  front, and for `remote-temp` — where temperature is the only guard —
  an unmeasurable temperature means no admission.
- No dependencies beyond the Python 3 standard library. Linux is assumed
  for the `local` class (`/proc`, `flock`, process groups).
