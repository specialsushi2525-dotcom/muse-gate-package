# Gate package — serialization gates for multi-agent setups

Two small, dependency-free tools for a setup where **several agent chats run
several projects in parallel, and a separate commander** (a human, or
another AI acting as architect/reviewer) **directs them**. In that shape,
two coordination accidents keep happening:

1. Two chats send to the same shared external thread at the same time.
2. Two heavy jobs pile onto the same shared machine.

Each gate turns one of those accidents into a mechanism.

| Tool | What it serializes | One-liner |
|---|---|---|
| [send-gate](send-gate/) | Sends to one shared destination | Single slot + FIFO queue + an explicit handoff protocol |
| [load-gate](load-gate/) | Heavy jobs on shared machines | Class slots + measured-load admission + a monitor with safe stop |

Both share the same conventions: exit codes `0` done / `3` busy-or-queued /
`2` error with fail-closed behaviour, JSON state files guarded by `flock`,
an append-only event log, and a `release` that *transfers* the slot to the
queue head and reports `next` — the releasing side is always responsible
for notifying the next waiter. The gates never send messages themselves.

If you run a single agent on its own machine, you do not need this package;
it is built for the multi-project, multi-chat shape described above.

## Requirements

- **One shared state location per gate.** The gates only work if every
  participating chat runs on the same host (or on hosts sharing one
  filesystem) and points the gate's state directory at the *same* path.
  Agents in separate sandboxes with separate filesystems each get their
  own gate, and the serialization silently does nothing.
- **Python 3.9+**, standard library only.
- **Linux or macOS.** Both gates use `fcntl`/`flock`, so Windows is not
  supported for running the gates themselves (a Windows machine can still
  be the *remote* side of load-gate). load-gate's `local` class is
  Linux-only (it reads `/proc`); the remote classes work wherever the
  external probe command runs.

## Layout

```
send-gate/send_gate.py     the send gate (Python 3 stdlib only)
send-gate/README.md        design and operating notes
load-gate/load_gate.py     the load gate (Python 3 stdlib only)
load-gate/policy.sample.json
load-gate/README.md        design, environment contracts, operating notes
load-gate/examples/probe_windows_ssh.py   a LOAD_GATE_REMOTE_CMD example
SKILL.md                   agent-facing usage summary
```

State directories, live logs and your real `policy.json` are yours to keep
out of any redistribution: the package ships code, docs and a sample policy
only.

## License

MIT — see [LICENSE](LICENSE).
