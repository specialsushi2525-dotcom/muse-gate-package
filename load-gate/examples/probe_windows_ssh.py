#!/usr/bin/env python3
"""Example LOAD_GATE_REMOTE_CMD implementation: a Windows PC reached over SSH.

Usage (set as the gate's remote command):
    export LOAD_GATE_REMOTE_CMD="python3 /path/to/probe_windows_ssh.py"
    export LOAD_GATE_PC_SSH_HOST="my-windows-pc"   # an ssh host/alias

Subcommands (called by load_gate.py):
    probe              -> prints one JSON object {"cpu":int,"gpu":int|null,"temp":int|null}
    pid-state <pid>    -> prints the process name, or nothing (exit 0) if it is
                          not running. Exit 1 when the check itself failed
                          (host unset, ssh error): the gate treats a non-zero
                          exit as "unknown", never as "not running".
    taskkill <pid> [--force]

Requirements on the Windows side: OpenSSH server, PowerShell, and
nvidia-smi on PATH for GPU figures (without it, gpu/temp come back null and
the gate treats the probe as failed - fail-closed by design).

The PowerShell payload is sent as -EncodedCommand (UTF-16LE base64), which
avoids quoting problems through ssh. This is an example: adapt the host,
identity and payload to your environment.
"""
import base64
import json
import os
import subprocess
import sys

HOST = os.environ.get("LOAD_GATE_PC_SSH_HOST", "")

PROBE_PS = (
    "$cpu=(Get-CimInstance Win32_Processor | Measure-Object -Property LoadPercentage -Average).Average; "
    "$gpu=$null; $temp=$null; try { $s = & nvidia-smi --query-gpu=utilization.gpu,temperature.gpu "
    "--format=csv,noheader,nounits 2>$null; if ($s) { $parts = (($s | Select-Object -First 1) -split ','); "
    "$gpu = [int]$parts[0].Trim(); if ($parts.Count -gt 1) { $temp = [int]$parts[1].Trim() } } } catch {}; "
    "Write-Output (@{cpu=[int]$cpu; gpu=$gpu; temp=$temp} | ConvertTo-Json -Compress)"
)


def run_ps(payload: str):
    """Stdout of the remote PowerShell, or None when the transport failed
    (host unset, ssh error, non-zero exit). Callers must not mistake a
    transport failure for an empty result."""
    if not HOST:
        return None
    enc = base64.b64encode(payload.encode("utf-16-le")).decode("ascii")
    try:
        r = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", HOST,
             "powershell", "-NoProfile", "-EncodedCommand", enc],
            capture_output=True, text=True, timeout=50)
        if r.returncode != 0:
            return None
        return r.stdout or ""
    except Exception:
        return None


def cmd_probe() -> int:
    out = run_ps(PROBE_PS)
    if out is None:
        return 1
    for line in out.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                val = json.loads(line)
            except Exception:
                continue
            print(json.dumps({"cpu": val.get("cpu"), "gpu": val.get("gpu"),
                              "temp": val.get("temp")}))
            return 0
    return 1


def cmd_pid_state(pid: str) -> int:
    out = run_ps("$p = Get-Process -Id %s -ErrorAction SilentlyContinue; "
                 "if ($p) { Write-Output $p.ProcessName }" % int(pid))
    if out is None:
        return 1  # check failed: the gate must read this as "unknown"
    for line in out.splitlines():
        if line.strip():
            print(line.strip())
            break
    return 0


def cmd_taskkill(pid: str, force: bool) -> int:
    args = "taskkill /PID %d /T" % int(pid) + (" /F" if force else "")
    if run_ps(args + " | Out-String") is None:
        return 1
    return 0


def main() -> int:
    if len(sys.argv) < 2:
        return 2
    cmd = sys.argv[1]
    if cmd == "probe":
        return cmd_probe()
    if cmd == "pid-state" and len(sys.argv) >= 3:
        return cmd_pid_state(sys.argv[2])
    if cmd == "taskkill" and len(sys.argv) >= 3:
        return cmd_taskkill(sys.argv[2], "--force" in sys.argv[3:])
    return 2


if __name__ == "__main__":
    sys.exit(main())
