"""Client library: lookups through a bootstrap, writes that retry while the ring repairs
itself, reads from the whole replica set, and a walk around the ring."""

import sys
import time

from chord.core.constants import (BACKOFF, CLIENT_RETRIES, CLIENT_TIMEOUT, REPLICATION_FACTOR,
                                  RETRYABLE)
from chord.core.ids import chord_hash
from chord.core.noderef import NodeRef
from chord.core.wire import CallFailed, RemoteError, call


def _retryable(exc: Exception) -> bool:
    """A failed call, or an error that says the ring is changing: worth another lookup."""
    if isinstance(exc, CallFailed):
        return True
    return isinstance(exc, RemoteError) and exc.code in RETRYABLE


def _newer(reply: dict, best: dict | None) -> bool:
    """Whether a GET reply beats the best one so far: found beats missing, then the higher version.
    On a tie the earlier reply stays, so the owner's answer wins over an equal copy."""
    if not reply["found"]:
        return best is None
    return best is None or not best["found"] or tuple(reply["version"]) > tuple(best["version"])


class Client:
    def __init__(self, bootstraps: list[tuple[str, int]], verbose: bool = False):
        self.bootstraps = bootstraps
        self.verbose = verbose

    def _log(self, text: str) -> None:
        if self.verbose:
            print(text, file=sys.stderr, flush=True)

    def _ask_bootstrap(self, request: dict) -> dict:
        last: Exception | None = None
        for host, port in self.bootstraps:  # the first one that answers
            try:
                return call(host, port, request, CLIENT_TIMEOUT)
            except CallFailed as exc:
                last = exc
        raise CallFailed(f"no bootstrap answered: {last}")

    def _retrying(self, what: str, attempt):
        """Runs attempt() up to CLIENT_RETRIES times, waiting BACKOFF between tries, while it fails
        in a way that a new lookup can fix. Any other error is raised at once."""
        last: Exception | None = None
        for n in range(CLIENT_RETRIES):
            if n > 0:
                delay = BACKOFF[n - 1]
                self._log(f"retry {n}/{CLIENT_RETRIES - 1} in {delay}s: {what}: "
                          f"{type(last).__name__} {last}")
                time.sleep(delay)
            try:
                return attempt()
            except (CallFailed, RemoteError) as exc:
                if not _retryable(exc):
                    raise
                last = exc
        self._log(f"giving up after {CLIENT_RETRIES} attempts: {what}")
        raise last

    def lookup(self, key: str) -> tuple[list[NodeRef], list[int]]:
        reply = self._ask_bootstrap({"op": "FIND_SUCCESSOR", "id": chord_hash(key)})
        return [NodeRef.from_json(n) for n in reply["successors"]], reply["path"]

    # -- writes --------------------------------------------------------

    def _write(self, key: str, request: dict) -> dict:
        def attempt():
            successors, _ = self.lookup(key)
            owner = successors[0]
            self._log(f"{request['op']} {key} -> owner n{owner.id} {owner.host}:{owner.port}")
            return call(owner.host, owner.port, request, CLIENT_TIMEOUT)
        return self._retrying(f"{request['op']} {key}", attempt)

    def put(self, key: str, value) -> dict:
        return self._write(key, {"op": "PUT", "key": key, "value": value})

    def add(self, key: str, member) -> dict:
        return self._write(key, {"op": "ADD", "key": key, "member": member})

    # -- reads ---------------------------------------------------------

    def get(self, key: str) -> dict:
        """GET at every node of the replica set; the highest version wins.

        The result is the winning node's GET reply (found, value, version, node, owner), plus
        key, id, path, owner_id (successors[0] of the lookup) and answers: one entry per
        replica, in successor order, with node, status ("found", "missing" or "unreachable"),
        version and owner. found is false only if no replica has the key."""
        def attempt():
            successors, path = self.lookup(key)
            answers, best = [], None
            for node in successors[:REPLICATION_FACTOR]:
                try:
                    reply = call(node.host, node.port, {"op": "GET", "key": key}, CLIENT_TIMEOUT)
                except CallFailed:
                    answers.append({"node": node.to_json(), "status": "unreachable",
                                    "version": None, "owner": None})
                    continue
                answers.append({"node": reply["node"],
                                "status": "found" if reply["found"] else "missing",
                                "version": reply.get("version"), "owner": reply["owner"]})
                if _newer(reply, best):
                    best = reply
            if best is None:
                raise CallFailed(f"no replica of {key} answered: "
                                 + ", ".join(f"n{n.id}" for n in successors[:REPLICATION_FACTOR]))
            result = {k: v for k, v in best.items() if k != "ok"}
            return result | {"key": key, "id": chord_hash(key), "path": path,
                             "owner_id": successors[0].id, "answers": answers}
        return self._retrying(f"GET {key}", attempt)

    # -- inspection ----------------------------------------------------

    def state(self, host: str, port: int, keys: bool = False) -> dict:
        return call(host, port, {"op": "STATE", "keys": keys}, CLIENT_TIMEOUT)

    def ring(self, host: str, port: int) -> dict:
        """The ring as the nodes see it: start at host:port and follow successors[0] through
        STATE until back at the start.

        Returns {"nodes": [STATE replies, in the order visited], "complete": bool,
        "stopped": None or why the walk stopped early}. It stops early when a node does not
        answer, or when a node other than the start comes back (the successor pointers form a
        loop that skips the start). Every step either visits a new id or stops, so the walk
        ends within RING_SIZE steps."""
        nodes: list[dict] = []
        seen: set[int] = set()
        start = None
        while True:
            try:
                st = self.state(host, port)
            except (CallFailed, RemoteError) as exc:
                return {"nodes": nodes, "complete": False,
                        "stopped": f"{host}:{port} did not answer STATE: {exc}"}
            me = st["node"]["id"]
            if me == start:
                return {"nodes": nodes, "complete": True, "stopped": None}
            if me in seen:
                return {"nodes": nodes, "complete": False,
                        "stopped": f"n{me} came back before n{start}: the successors form a loop"}
            if start is None:
                start = me
            nodes.append(st)
            seen.add(me)
            successor = st["successors"][0]
            host, port = successor["host"], successor["port"]