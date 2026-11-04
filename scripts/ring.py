#!/usr/bin/env python3
"""Start, crash and inspect a local Chord ring.

    python3 scripts/ring.py up [N]         # N nodes on 7400 .. 7400+N-1, default 8
    python3 scripts/ring.py start PORT     # one more node, joining the first live one
    python3 scripts/ring.py kill PORT ...  # crash (SIGKILL / TerminateProcess)
    python3 scripts/ring.py status
    python3 scripts/ring.py down

Nodes run as `sys.executable -m chord.node --port P [--join 127.0.0.1:FIRST]`
from the repository root, in their own session/process group so they outlive
this script. Output goes to run/logs/node-P.log; pids are kept in run/ring.json.

Environment, for tests and development:
    RING_NODE_MODULE  module to run instead of chord.node, e.g. tests.stub_node
    RING_RUN_DIR      directory instead of run/ for ring.json and logs/
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from chord.core.constants import DEFAULT_HOST, DEFAULT_PORT, RPC_TIMEOUT  # noqa: E402
from chord.core.wire import CallFailed, RemoteError, call  # noqa: E402

HOST = DEFAULT_HOST
BASE_PORT = DEFAULT_PORT
DEFAULT_N = 8

RUN_DIR = Path(os.environ.get("RING_RUN_DIR") or ROOT / "run").resolve()
LOG_DIR = RUN_DIR / "logs"
STATE_FILE = RUN_DIR / "ring.json"

NODE_MODULE = os.environ.get("RING_NODE_MODULE", "chord.node")

IS_WINDOWS = os.name == "nt"

READY_TIMEOUT = 10.0  # seconds to wait for a node to accept connections
START_GRACE = 1.0     # seconds `start` waits to see if the node exits at once


# --------------------------------------------------------------------------
# state file

def load_state() -> dict[int, int]:
    """port -> pid, as recorded in run/ring.json."""
    try:
        data = json.loads(STATE_FILE.read_text())
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        sys.exit(f"ring: cannot read {STATE_FILE}: {e}")
    return {int(port): int(pid) for port, pid in data.get("nodes", {}).items()}


def save_state(nodes: dict[int, int]) -> None:
    RUN_DIR.mkdir(parents=True, exist_ok=True)
    data = {"nodes": {str(p): nodes[p] for p in sorted(nodes)}}
    tmp = STATE_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    os.replace(tmp, STATE_FILE)


# --------------------------------------------------------------------------
# processes

def pid_alive(pid: int) -> bool:
    if IS_WINDOWS:
        return _pid_alive_windows(pid)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # exists, owned by someone else
    # A killed node whose parent has not reaped it yet is a zombie: dead to us.
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        state = stat.rsplit(")", 1)[1].split()[0]
        return state not in ("Z", "X")
    except (OSError, IndexError):
        return True  # no /proc (macOS): trust kill(0)


def _pid_alive_windows(pid: int) -> bool:
    import ctypes
    from ctypes import wintypes

    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    STILL_ACTIVE = 259
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
    if not handle:
        return False
    try:
        code = wintypes.DWORD()
        if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
            return False
        return code.value == STILL_ACTIVE
    finally:
        kernel32.CloseHandle(handle)


def crash(pid: int) -> None:
    """Kill without giving the process any chance to clean up."""
    if IS_WINDOWS:
        os.kill(pid, signal.SIGTERM)  # TerminateProcess on Windows
    else:
        os.kill(pid, signal.SIGKILL)


def wait_dead(pid: int, timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not pid_alive(pid):
            return True
        time.sleep(0.05)
    return not pid_alive(pid)


def spawn(port: int, join: int | None) -> subprocess.Popen:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    cmd = [sys.executable, "-m", NODE_MODULE, "--port", str(port)]
    if join is not None:
        cmd += ["--join", f"{HOST}:{join}"]

    kwargs: dict = {}
    if IS_WINDOWS:
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True

    # Only the node writes to its log, so every line keeps the node's format.
    with open(LOG_DIR / f"node-{port}.log", "ab") as log:
        return subprocess.Popen(
            cmd, cwd=ROOT, stdin=subprocess.DEVNULL,
            stdout=log, stderr=subprocess.STDOUT, **kwargs,
        )


def log_tail(port: int, lines: int = 5) -> str:
    try:
        text = (LOG_DIR / f"node-{port}.log").read_text(errors="replace")
    except OSError:
        return ""
    return "\n".join("    " + l for l in text.rstrip().splitlines()[-lines:])


# --------------------------------------------------------------------------
# network

def accepts(port: int) -> bool:
    try:
        with socket.create_connection((HOST, port), timeout=RPC_TIMEOUT):
            return True
    except OSError:
        return False


def ping_id(port: int) -> int | None:
    """The node id from PING, or None if the node does not answer it."""
    try:
        resp = call(HOST, port, {"op": "PING"}, RPC_TIMEOUT)
    except (CallFailed, RemoteError):
        return None
    node = resp.get("node")
    if isinstance(node, dict) and isinstance(node.get("id"), int):
        return node["id"]
    return None


def wait_ready(proc: subprocess.Popen, port: int, timeout: float = READY_TIMEOUT) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        if accepts(port):
            return True
        time.sleep(0.1)
    return False


def report_exit(proc: subprocess.Popen, port: int) -> None:
    code = proc.poll()
    if code is None:
        print(f"ring: node {port} did not accept connections within "
              f"{READY_TIMEOUT:.0f}s (pid {proc.pid}); see run/logs/node-{port}.log",
              file=sys.stderr)
        return
    msg = f"ring: node {port} exited at once with status {code}"
    if code == 2:
        msg += " (the ring may not have noticed its crash yet; try again shortly)"
    print(msg, file=sys.stderr)
    tail = log_tail(port)
    if tail:
        print(tail, file=sys.stderr)


# --------------------------------------------------------------------------
# commands

def cmd_up(n: int) -> int:
    if n < 1:
        sys.exit("ring: N must be at least 1")
    nodes = load_state()
    live = {p: pid for p, pid in nodes.items() if pid_alive(pid)}
    if live:
        ports = ", ".join(str(p) for p in sorted(live))
        print(f"ring: a ring is already up ({ports}); run `ring.py down` first",
              file=sys.stderr)
        return 1

    nodes = {}
    first = BASE_PORT
    for i in range(n):
        port = BASE_PORT + i
        if accepts(port):
            print(f"ring: port {port} is already in use by another process",
                  file=sys.stderr)
            save_state(nodes)
            return 1
        proc = spawn(port, None if i == 0 else first)
        nodes[port] = proc.pid
        save_state(nodes)
        if not wait_ready(proc, port):
            report_exit(proc, port)
            print(f"ring: stopped after {len(nodes)} node(s); "
                  "`ring.py down` cleans up", file=sys.stderr)
            return 1
        print(f"node {port} up (pid {proc.pid})")
    print(f"ring of {n} node(s) on {BASE_PORT}..{BASE_PORT + n - 1}")
    return 0


def cmd_start(port: int) -> int:
    nodes = load_state()
    if port in nodes and pid_alive(nodes[port]):
        print(f"ring: node {port} is already running (pid {nodes[port]})",
              file=sys.stderr)
        return 1
    if accepts(port):
        print(f"ring: port {port} is already in use", file=sys.stderr)
        return 1

    join = next((p for p in sorted(nodes)
                 if p != port and pid_alive(nodes[p]) and accepts(p)), None)
    if join is None:
        print(f"ring: no live node to join; node {port} creates a new ring")

    proc = spawn(port, join)
    nodes[port] = proc.pid
    save_state(nodes)

    time.sleep(START_GRACE)
    if proc.poll() is not None or not wait_ready(proc, port):
        report_exit(proc, port)
        return 1
    via = f", joined via {join}" if join is not None else ""
    print(f"node {port} up (pid {proc.pid}{via})")
    return 0


def cmd_kill(ports: list[int]) -> int:
    nodes = load_state()
    status = 0
    for port in ports:
        pid = nodes.get(port)
        if pid is None:
            print(f"ring: {port} is not in {STATE_FILE}",
                  file=sys.stderr)
            status = 1
            continue
        if not pid_alive(pid):
            print(f"node {port} (pid {pid}) was already dead")
            continue
        try:
            crash(pid)
        except ProcessLookupError:
            pass
        if wait_dead(pid, 3.0):
            print(f"node {port} killed (pid {pid})")
        else:
            print(f"ring: node {port} (pid {pid}) still alive after kill",
                  file=sys.stderr)
            status = 1
    # Dead nodes stay in ring.json so `status` lists them as dead.
    return status


def cmd_status() -> int:
    nodes = load_state()
    if not nodes:
        print("no ring (run/ring.json is empty or missing)")
        return 0
    print(f"{'PORT':<6} {'PID':>7}  {'PROCESS':<8} {'TCP':<7} ID")
    for port in sorted(nodes):
        pid = nodes[port]
        alive = pid_alive(pid)
        tcp = accepts(port)
        nid = ping_id(port) if tcp else None
        print(f"{port:<6} {pid:>7}  {'alive' if alive else 'dead':<8} "
              f"{'accepts' if tcp else '-':<7} {nid if nid is not None else '-'}")
    return 0


def cmd_down() -> int:
    nodes = load_state()
    status = 0
    for port in sorted(nodes):
        pid = nodes[port]
        if not pid_alive(pid):
            continue
        try:
            crash(pid)
        except ProcessLookupError:
            continue
        if wait_dead(pid, 3.0):
            print(f"node {port} stopped (pid {pid})")
        else:
            print(f"ring: node {port} (pid {pid}) did not stop", file=sys.stderr)
            status = 1
    if status == 0:
        # Only the pid file goes: logs and the downloaded book stay in run/.
        STATE_FILE.unlink(missing_ok=True)
    return status


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="ring.py", description="Start, crash and inspect a local Chord ring.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("up", help=f"start N nodes on {BASE_PORT}.. (default {DEFAULT_N})")
    p.add_argument("n", nargs="?", type=int, default=DEFAULT_N)
    p = sub.add_parser("start", help="start one more node, joining the first live one")
    p.add_argument("port", type=int)
    p = sub.add_parser("kill", help="crash nodes (no clean-up)")
    p.add_argument("ports", type=int, nargs="+")
    sub.add_parser("status", help="show each node and its id")
    sub.add_parser("down", help="stop every node")

    args = parser.parse_args(argv)
    if args.cmd == "up":
        return cmd_up(args.n)
    if args.cmd == "start":
        return cmd_start(args.port)
    if args.cmd == "kill":
        return cmd_kill(args.ports)
    if args.cmd == "status":
        return cmd_status()
    return cmd_down()


if __name__ == "__main__":
    sys.exit(main())