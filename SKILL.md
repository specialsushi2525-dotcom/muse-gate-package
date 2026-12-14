---
name: gate-package
description: "Serialize shared resources between parallel agent chats: use send-gate before several chats send to one shared external thread/account (prevents interleaved or duplicated sends), and load-gate before starting heavy jobs on a machine shared with other agents or the owner (prevents load pile-ups, with measured admission and safe stop). Use when a task involves sending to a shared destination, starting a heavy job on a shared PC/VM, or diagnosing why sends or jobs collided."
---

# Gate package

Two CLI gates (Python 3, standard library only). Both print JSON and use
exit codes: 0 = done, 3 = busy/queued/over-limit, 2 = error (fail-closed:
do not proceed).

## send-gate — before sending to a shared destination

```sh
python3 send-gate/send_gate.py acquire --key <task-id> --chat-id <your chat> --note "<subject>" --enqueue
python3 send-gate/send_gate.py release --key <task-id> --run-id <run_id>
python3 send-gate/send_gate.py status
```

- Exit 0 on acquire: send, remember `run_id`, release after the reply.
- Exit 3 `queued`: wait. When your turn comes you are notified with a
  run_id; send once, then release with it. If the send became moot,
  release immediately without sending.
- Exit 3 `busy` or exit 2: do not send this round.
- If your release output contains `next`, notify that `chat_id` that its
  turn came and hand it `next.run_id`. The handoff is the releaser's job.
- If an acquire output contains `wake_required`, notify that waiter the
  same way: the gate transferred the slot to the queue head and you are
  the one awake to wake them.

## load-gate — before starting a heavy job on a shared machine

```sh
python3 load-gate/load_gate.py acquire --class <remote|local|remote-temp> --key <job-id> --chat-id <your chat> --enqueue
python3 load-gate/load_gate.py attach --class <class> --run-id <id> --pid <pid>
python3 load-gate/load_gate.py release --class <class> --run-id <id>
python3 load-gate/load_gate.py run --class local --key <job-id> -- <command...>
python3 load-gate/load_gate.py status
```

- Exit 0: start the job; register its PID with `attach` right away
  (`--remote-pid`/`--remote-name` for jobs on the remote machine).
- Exit 3: busy, queued, or the measured load is over the class limits —
  wait for the handoff or retry later. Exit 2: load unmeasurable or state
  error — do not start.
- A monitor watches remote-class holders and stops a job that stays over
  the limits (identity-checked, staged stop). Never bypass it by starting
  the job outside the gate.
- `release` returning `next` means the slot moved to a waiter: notify
  them, as with send-gate.

## References

- Design rationale, configuration and operating notes: `README.md` in
  each tool's folder. Read the relevant one before first use, and before
  changing `policy.json` or the environment command contracts.
