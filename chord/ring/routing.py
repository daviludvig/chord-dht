"""Lookup: one step at a node, and the whole iterative loop. Receives the node as a parameter."""

from chord.core.constants import LOOKUP_CANDIDATES, MAX_LOOKUP_RPCS
from chord.core.ids import distance, in_half_open, in_open
from chord.core.noderef import NodeRef
from chord.core.wire import CallFailed, RemoteError


class Unavailable(Exception):
    """A lookup ran out of live candidates or reached MAX_LOOKUP_RPCS."""


def closest_preceding(node, key_id: int) -> list[NodeRef]:
    """Known nodes strictly between this one and key_id, closest to key_id first.
    Only successors are known for now, so the only candidate is the successor."""
    _, successors = node.snapshot()
    known = {n.id: n for n in successors if n.id != node.me.id}
    candidates = [n for n in known.values() if in_open(n.id, node.me.id, key_id)]
    candidates.sort(key=lambda n: distance(n.id, key_id))
    return candidates


def step(node, key_id: int) -> dict:
    """The LOOKUP_STEP rule."""
    _, successors = node.snapshot()
    if in_half_open(key_id, node.me.id, successors[0].id):
        return {"ok": True, "done": True, "successors": [n.to_json() for n in successors]}
    candidates = closest_preceding(node, key_id) or successors[:1]
    return {"ok": True, "done": False,
            "candidates": [n.to_json() for n in candidates[:LOOKUP_CANDIDATES]]}


def find_successor(node, key_id: int) -> tuple[list[NodeRef], list[int]]:
    path: list[int] = []
    options = [node.me]
    calls = 0
    while options and calls < MAX_LOOKUP_RPCS:
        x = options.pop(0)
        calls += 1
        try:
            reply = node.call(x, {"op": "LOOKUP_STEP", "id": key_id})
        except (CallFailed, RemoteError) as exc:  # no fallback yet: the lookup ends here
            raise Unavailable(f"lookup of {key_id} failed at n{x.id}: {exc}") from exc
        path.append(x.id)
        if reply["done"]:
            return [NodeRef.from_json(n) for n in reply["successors"]], path
        options = [NodeRef.from_json(c) for c in reply["candidates"]] + options
    raise Unavailable(f"lookup of {key_id} gave up after {calls} calls, path {path}")
