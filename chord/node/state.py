"""The node: its state behind one lock, its server, its maintenance thread, its seams."""

import threading
import time
import traceback

from chord.core import wire
from chord.core.constants import (CHECK_PRED_INTERVAL, FIX_FINGER_INTERVAL, M, REPLICATE_INTERVAL,
                                  RING_SIZE, RPC_TIMEOUT, STABILIZE_INTERVAL)
from chord.core.ids import in_open
from chord.core.log import log
from chord.core.noderef import NodeRef
from chord.data import replication
from chord.data.storage import Store
from chord.ring import maintenance


def _ids(nodes) -> str:
    return "[" + ", ".join(str(n.id) for n in nodes) + "]"


class Node:
    """`lock` guards predecessor, successors and fingers, and is never held across a call.
    The store has a lock of its own. `dispatch` is chord.node.handlers.dispatch, passed in
    so that this module does not import the handlers."""

    def __init__(self, me: NodeRef, dispatch, remote_call=wire.call, verbose: bool = False):
        self.me = me
        self.lock = threading.Lock()
        self.predecessor: NodeRef | None = None
        self.successors: list[NodeRef] = [me]
        self.fingers: list[NodeRef | None] = [None] * M
        self.next_finger = 0  # the finger fix_fingers refreshes next
        self.store = Store()
        self.verbose = verbose
        self._dispatch = dispatch
        self._remote_call = remote_call  # tests replace it with an in-memory network
        self._tasks: list[list] = []     # [interval, fn, due]
        self._pending: list[tuple] = []  # (fn, args) to run once, at the next tick
        self._pending_lock = threading.Lock()
        self._stop = threading.Event()
        self._server = None
        self._thread = None

    # -- state -----------------------------------------------------------

    def snapshot(self) -> tuple[NodeRef | None, list[NodeRef]]:
        with self.lock:
            return self.predecessor, list(self.successors)

    def set_successors(self, new: list[NodeRef], quiet: bool = False) -> bool:
        with self.lock:
            old = self.successors
            changed = [n.id for n in old] != [n.id for n in new]
            self.successors = list(new)
        if changed:
            if not quiet:
                log(self.me.id, "SUCC", f"{_ids(old)} -> {_ids(new)}")
            self.on_neighbors_changed()
        return changed

    def set_predecessor(self, new: NodeRef | None, if_closer: bool = False) -> bool:
        """With if_closer, apply the NOTIFY rule and the assignment as one step."""
        with self.lock:
            old = self.predecessor
            if if_closer and old is not None and not in_open(new.id, old.id, self.me.id):
                return False
            self.predecessor = new
        if (old.id if old else None) != (new.id if new else None):
            log(self.me.id, "PRED", f"{old.id if old else 'null'} -> {new.id if new else 'null'}")
            self.on_neighbors_changed()
        return True

    def set_finger(self, i: int, ref: NodeRef) -> None:
        with self.lock:
            old = self.fingers[i]
            self.fingers[i] = ref
        if self.verbose and (old.id if old else None) != ref.id:
            start = (self.me.id + 2 ** i) % RING_SIZE
            log(self.me.id, "FINGER", f"{i} start {start}: {old.id if old else 'null'} -> {ref.id}")

    # -- outgoing calls: the one choke point ----------------------------

    def call(self, target: NodeRef, request: dict, timeout: float = RPC_TIMEOUT) -> dict:
        """Raises CallFailed if the target is unreachable, RemoteError if it answered ok: false.
        A call to ourselves goes straight to the handler and never opens a socket."""
        if target.id == self.me.id:
            response = self.handle(request)
            if not response["ok"]:
                raise wire.RemoteError(response)
            return response
        try:
            return self._remote_call(target.host, target.port, request, timeout)
        except wire.CallFailed:
            self.on_call_failed(target)
            raise

    def on_call_failed(self, target: NodeRef) -> None:
        """Suspect target: drop it from the successors, the fingers and the predecessor."""
        with self.lock:
            old_succ, old_pred = self.successors, self.predecessor
            known = (target in old_succ or target in self.fingers
                     or (old_pred is not None and old_pred.id == target.id))
            if not known:
                return  # already suspected: log FAIL once
            self.fingers = [None if f is not None and f.id == target.id else f for f in self.fingers]
            successors = [s for s in old_succ if s.id != target.id]
            if not successors:  # the whole list is dead: fall back to a finger, or to being alone
                successors = [next((f for f in self.fingers if f is not None), self.me)]
            self.successors = successors
            if old_pred is not None and old_pred.id == target.id:
                self.predecessor = None
        log(self.me.id, "FAIL", str(target.id))
        changed = False
        if [n.id for n in successors] != [n.id for n in old_succ]:
            log(self.me.id, "SUCC", f"{_ids(old_succ)} -> {_ids(successors)}")
            changed = True
        if old_pred is not None and old_pred.id == target.id:
            log(self.me.id, "PRED", f"{old_pred.id} -> null")
            changed = True
        if changed:
            self.on_neighbors_changed()

    def on_neighbors_changed(self) -> None:
        self.soon(replication.push_primary)

    def handle(self, request: dict) -> dict:
        return self._dispatch(self, request)

    # -- periodic tasks ---------------------------------------------------

    def every(self, interval: float, fn) -> None:
        """Run fn(node) every `interval` seconds on the maintenance thread."""
        self._tasks.append([interval, fn, time.monotonic() + interval])

    def soon(self, fn, *args) -> None:
        """Run fn(node, *args) once on the maintenance thread, at its next tick."""
        with self._pending_lock:
            if (fn, args) not in self._pending:
                self._pending.append((fn, args))

    def run_pending(self) -> None:
        with self._pending_lock:
            pending, self._pending = self._pending, []
        for fn, args in pending:
            try:
                fn(self, *args)
            except Exception:
                traceback.print_exc()

    def _run(self) -> None:
        while not self._stop.is_set():
            tasks = list(self._tasks)
            wait = max(0.0, min(t[2] for t in tasks) - time.monotonic()) if tasks else 0.5
            if self._stop.wait(wait):
                return
            self.run_pending()
            now = time.monotonic()
            for task in tasks:
                if task[2] <= now:
                    try:
                        task[1](self)
                    except Exception:
                        traceback.print_exc()  # a bug in one task must not stop the thread
                    task[2] = time.monotonic() + task[0]

    # -- lifecycle ------------------------------------------------------

    def start(self, join: tuple[str, int] | None = None) -> None:
        successors = maintenance.join(self, *join) if join else None  # may raise JoinError
        self._server = wire.serve(self.me.host, self.me.port, self.handle)
        log(self.me.id, "START", f"{self.me.host}:{self.me.port}")
        if successors:
            self.set_successors(successors, quiet=True)
            log(self.me.id, "JOIN", f"successor {successors[0].id}")
        self.every(STABILIZE_INTERVAL, maintenance.stabilize)
        self.every(REPLICATE_INTERVAL, replication.push_primary)
        self.every(FIX_FINGER_INTERVAL, maintenance.fix_fingers)
        self.every(CHECK_PRED_INTERVAL, maintenance.check_predecessor)
        self._thread = threading.Thread(target=self._run, daemon=True, name="maintenance")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)
        if self._server:
            self._server.shutdown()
            self._server.server_close()
