"""Replication: synchronous on write, push after changes, handoff to a new predecessor."""

from chord.core.constants import REPLICATE_BATCH, REPLICATION_FACTOR
from chord.core.ids import in_half_open
from chord.core.log import log
from chord.core.wire import CallFailed, RemoteError
from chord.data.storage import Item


def _targets(node) -> list:
    """successors[0 .. R-2], without this node: a node alone is its own successor."""
    _, successors = node.snapshot()
    return [s for s in successors[:REPLICATION_FACTOR - 1] if s.id != node.me.id]


def _send(node, target, items: list[Item]) -> int | None:
    """REPLICATE in batches"""
    accepted = 0
    try:
        for i in range(0, len(items), REPLICATE_BATCH):
            batch = [item.to_json() for item in items[i:i + REPLICATE_BATCH]]
            accepted += node.call(target, {"op": "REPLICATE", "items": batch})["accepted"]
    except (CallFailed, RemoteError):
        return None
    return accepted


def _ids(nodes) -> str:
    return ", ".join(str(n.id) for n in nodes)


def replicate_item(node, item: Item) -> int:
    """Synchronous replication of one write. Returns how many replicas answered."""
    return sum(_send(node, t, [item]) is not None for t in _targets(node))


def push_primary(node) -> None:
    """Send every primary item to the replica set."""
    pred, _ = node.snapshot()
    if pred is None:
        return  # our range is unknown until the next NOTIFY
    items = node.store.items_where(lambda k: in_half_open(k, pred.id, node.me.id))
    targets = _targets(node)
    if not items or not targets:
        return
    accepted = [_send(node, t, items) for t in targets]
    if any(accepted):
        log(node.me.id, "REPL", f"push {len(items)} items -> {_ids(targets)}")


def handoff(node, new_pred) -> None:
    """Send the new predecessor every item outside our new range."""
    items = node.store.items_where(lambda k: not in_half_open(k, new_pred.id, node.me.id))
    if not items:
        return
    accepted = _send(node, new_pred, items)
    if accepted:
        log(node.me.id, "HANDOFF", f"{len(items)} items -> {new_pred.id}")
