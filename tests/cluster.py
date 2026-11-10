"""Test helpers: an oracle for the ring, an in-memory network, and a cluster of real processes."""

import json
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from chord.client import Client
from chord.core.constants import CLIENT_TIMEOUT, DEFAULT_HOST, M, RING_SIZE, SUCCESSOR_LIST_LEN
from chord.core.noderef import NodeRef
from chord.core.wire import CallFailed, RemoteError, call
from chord.node.handlers import dispatch
from chord.node.state import Node
from chord.ring.maintenance import check_predecessor, fix_fingers, join, stabilize

ROOT = Path(__file__).resolve().parent.parent
REFERENCE_IDS = [250, 178, 1, 233, 128, 191, 41, 85]  # ports 7400 .. 7407 of the reference ring


# -- oracle ------------------------------------------------------------

def expected_successor(ids):
    ring = sorted(ids)
    return {x: ring[(i + 1) % len(ring)] for i, x in enumerate(ring)}


def expected_predecessor(ids):
    ring = sorted(ids)
    return {x: ring[i - 1] for i, x in enumerate(ring)}


def expected_owner(ids, key_id):
    ring = sorted(ids)
    return next((x for x in ring if x >= key_id), ring[0])


def expected_successor_list(ids, r=SUCCESSOR_LIST_LEN):
    """{id: the next r ids clockwise, never the id itself; [id] when it is alone}"""
    ring = sorted(ids)
    n = len(ring)
    return {x: [ring[(i + k) % n] for k in range(1, min(r, n - 1) + 1)] or [x] for i, x in enumerate(ring)}


def expected_fingers(ids):
    """{id: [successor(id + 2**i) for i in 0 .. M-1]}"""
    return {x: [expected_owner(ids, (x + 2 ** i) % RING_SIZE) for i in range(M)] for x in ids}


# -- in-memory network -------------------------------------------------

class MemoryRing:
    """Nodes in one process that call each other's handlers directly, without sockets.
    Stabilization runs when the test says so, so every test is deterministic."""

    def __init__(self, ids):
        self.nodes: dict[int, Node] = {}
        self.by_addr: dict[tuple[str, int], Node] = {}
        for i, node_id in enumerate(ids):
            me = NodeRef(node_id, DEFAULT_HOST, 9000 + i)
            node = Node(me, dispatch, remote_call=self.call)
            self.nodes[node_id] = node
            self.by_addr[(me.host, me.port)] = node
            if i > 0:
                first = self.nodes[ids[0]].me
                node.set_successors(join(node, first.host, first.port), quiet=True)

    def add(self, node_id):
        """A node joins through the first node of the ring."""
        me = NodeRef(node_id, DEFAULT_HOST, 9000 + len(self.by_addr) + 100)
        node = Node(me, dispatch, remote_call=self.call)
        first = next(iter(self.nodes.values())).me
        node.set_successors(join(node, first.host, first.port), quiet=True)
        self.nodes[node_id] = node
        self.by_addr[(me.host, me.port)] = node
        return node

    def tick(self, rounds=1):
        """What every node's maintenance thread does in one round: check the predecessor,
        stabilize, then the work they scheduled."""
        for _ in range(rounds):
            for node in list(self.nodes.values()):
                check_predecessor(node)
                stabilize(node)
            self.run_pending()

    def successor_lists(self):
        """{id: [successor ids]}"""
        return {x: [s.id for s in node.snapshot()[1]] for x, node in self.nodes.items()}

    def fix_fingers(self, rounds=1):
        """Each round refreshes every finger of every node once."""
        for _ in range(rounds * M):
            for node in list(self.nodes.values()):
                fix_fingers(node)

    def fingers(self):
        """{id: [finger ids]}"""
        return {x: [f.id if f else None for f in node.fingers] for x, node in self.nodes.items()}

    def run_pending(self):
        """What each maintenance thread would run at its next tick."""
        for node in list(self.nodes.values()):
            node.run_pending()

    def call(self, host, port, request, timeout):
        node = self.by_addr.get((host, port))
        if node is None:
            raise CallFailed(f"{host}:{port}: connection refused")
        response = json.loads(json.dumps(node.handle(json.loads(json.dumps(request)))))
        if not response["ok"]:
            raise RemoteError(response)
        return response

    def crash(self, node_id):
        node = self.nodes.pop(node_id)
        del self.by_addr[(node.me.host, node.me.port)]

    def stabilize(self, rounds=1):
        for _ in range(rounds):
            for node in list(self.nodes.values()):
                stabilize(node)

    def links(self):
        """{id: (predecessor id, successor id)}"""
        out = {}
        for node_id, node in self.nodes.items():
            pred, successors = node.snapshot()
            out[node_id] = (pred.id if pred else None, successors[0].id)
        return out


# -- real processes ----------------------------------------------------

def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    try:
        for s in socks:
            s.bind((DEFAULT_HOST, 0))
        return [s.getsockname()[1] for s in socks]
    finally:
        for s in socks:
            s.close()


class Cluster:
    """One OS process per node, started as `python3 -m chord.node --port P --id N --join ...`.
    Ids are fixed, so the ring is the reference ring of the protocol on any free ports.
    Processes are killed and the log directory removed through test.addCleanup."""

    @classmethod
    def for_class(cls, test_class, ids=REFERENCE_IDS):
        """A cluster shared by every test of a class, cleaned up when the class is done."""
        class _Adapter:
            addCleanup = staticmethod(test_class.addClassCleanup)
        return cls(_Adapter, ids)

    def __init__(self, test, ids=REFERENCE_IDS):
        self.ids = list(ids)
        self.ports = dict(zip(self.ids, free_ports(len(self.ids))))
        self.procs: dict[int, subprocess.Popen] = {}
        self.dir = tempfile.TemporaryDirectory()
        test.addCleanup(self.stop)

    def spawn(self, node_id, join_id=None):
        port = self.ports[node_id]
        cmd = [sys.executable, "-m", "chord.node", "--port", str(port), "--id", str(node_id)]
        if join_id is not None:
            cmd += ["--join", f"{DEFAULT_HOST}:{self.ports[join_id]}"]
        with open(Path(self.dir.name) / f"node-{node_id}.log", "ab") as log:
            proc = subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        self.procs[node_id] = proc
        self._wait_listening(node_id)
        return proc

    def start(self):
        """The first id creates the ring, every other one joins it."""
        for node_id in self.ids:
            self.spawn(node_id, None if node_id == self.ids[0] else self.ids[0])
        return self

    def add(self, node_id):
        """One more node, joining the first."""
        self.ids.append(node_id)
        self.ports[node_id] = free_ports(1)[0]
        return self.spawn(node_id, self.ids[0])

    def _wait_listening(self, node_id, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.procs[node_id].poll() is not None:
                raise RuntimeError(f"n{node_id} exited with {self.procs[node_id].returncode}:{self.logs()}")
            try:
                socket.create_connection((DEFAULT_HOST, self.ports[node_id]), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError(f"n{node_id} never listened:{self.logs()}")

    def kill(self, node_id):
        """A crash: SIGKILL, no clean-up."""
        self.procs[node_id].kill()
        self.procs[node_id].wait()

    def stop(self):
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.kill()
            proc.wait()
        self.dir.cleanup()

    def logs(self):
        return "".join(f"\n--- {p.name}\n{p.read_text()[-1500:]}"
                       for p in sorted(Path(self.dir.name).glob("*.log")))

    def state(self, node_id, keys=False):
        return call(DEFAULT_HOST, self.ports[node_id], {"op": "STATE", "keys": keys}, CLIENT_TIMEOUT)

    def links(self, ids=None):
        out = {}
        for x in ids or self.ids:
            st = self.state(x)
            out[x] = (st["predecessor"]["id"] if st["predecessor"] else None,
                      st["successors"][0]["id"])
        return out

    def converged(self, ids=None):
        """Every predecessor and every successor list is the oracle's."""
        ids = ids or self.ids
        pred = {ids[0]: ids[0]} if len(ids) == 1 else expected_predecessor(ids)
        lists = expected_successor_list(ids)
        try:
            states = {x: self.state(x) for x in ids}
        except (CallFailed, RemoteError):
            return False
        return all((st["predecessor"] or {}).get("id") == pred[x]
                   and [s["id"] for s in st["successors"]] == lists[x] for x, st in states.items())

    def wait_converged(self, timeout, ids=None):
        """Seconds until the ring matches the oracle; fails the test after `timeout`."""
        started = time.monotonic()
        while time.monotonic() - started < timeout:
            if self.converged(ids):
                return time.monotonic() - started
            time.sleep(0.1)
        raise AssertionError(f"ring did not converge in {timeout}s{self.logs()}")

    def client(self, via=None):
        return Client([(DEFAULT_HOST, self.ports[via if via is not None else self.ids[0]])])
