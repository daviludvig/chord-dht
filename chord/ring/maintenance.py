"""Create, join and stabilize. Receives the node as a parameter."""

from chord.core.constants import CLIENT_TIMEOUT, M, PROTOCOL_VERSION, RING_SIZE, SUCCESSOR_LIST_LEN
from chord.core.ids import in_half_open, in_open
from chord.core.noderef import NodeRef
from chord.core.wire import CallFailed, RemoteError
from chord.ring import routing


class JoinError(Exception):
    def __init__(self, message: str, status: int):
        super().__init__(message)
        self.status = status


def _refuse_my_id(node, holder: NodeRef) -> None:
    """The ring already lists our id: the crashed process we replace, or another node."""
    if (holder.host, holder.port) == (node.me.host, node.me.port):
        raise JoinError(f"the ring still lists a node at {holder.host}:{holder.port}, the "
                        "crashed process this one replaces; try again in a few seconds", 2)
    raise JoinError(f"id {node.me.id} is taken by {holder.host}:{holder.port}; use --id", 2)


def join(node, host: str, port: int) -> list[NodeRef]:
    """Ask the bootstrap who succeeds us. Changes nothing in the node.
    (Creating a ring needs no code: a fresh node is alone, with successors = [self].)"""
    boot = NodeRef(-1, host, port)  # its real id comes back in the PING reply
    try:
        pong = node.call(boot, {"op": "PING"})
    except (CallFailed, RemoteError) as exc:
        raise JoinError(f"cannot reach the bootstrap {host}:{port}: {exc}", 1)
    if pong.get("m") != M or pong.get("version") != PROTOCOL_VERSION:
        raise JoinError(f"the ring uses m={pong.get('m')}, version={pong.get('version')}; "
                        f"this node uses m={M}, version={PROTOCOL_VERSION}", 2)
    boot = NodeRef.from_json(pong["node"])
    if boot.id == node.me.id:
        raise JoinError("the bootstrap is this node", 2)
    try:
        reply = node.call(boot, {"op": "FIND_SUCCESSOR", "id": node.me.id}, CLIENT_TIMEOUT)
    except (CallFailed, RemoteError) as exc:
        raise JoinError(f"the bootstrap could not find our successor: {exc}", 1)
    successors = [NodeRef.from_json(n) for n in reply["successors"]]  # the whole list
    if successors[0].id == node.me.id:
        _refuse_my_id(node, successors[0])
    # Our successor may still hold our id as its predecessor: it would never see us as new,
    # and never hand our keys back.
    try:
        pred = node.call(successors[0], {"op": "GET_NEIGHBORS"})["predecessor"]
    except (CallFailed, RemoteError) as exc:
        raise JoinError(f"our successor n{successors[0].id} does not answer: {exc}", 1)
    if pred is not None and pred["id"] == node.me.id:
        _refuse_my_id(node, NodeRef.from_json(pred))
    return successors


def _successor_list(node, first: NodeRef, rest: list[dict]) -> list[NodeRef]:
    """[first] + rest, cut before this node, without repeats, at most r entries."""
    new: list[NodeRef] = []
    for n in [first] + [NodeRef.from_json(d) for d in rest]:
        if n.id == node.me.id:
            break
        if n not in new:
            new.append(n)
    return new[:SUCCESSOR_LIST_LEN] or [node.me]


def stabilize(node) -> None:
    _, successors = node.snapshot()
    for s in successors:  # the first one that answers; node.call suspects the others
        try:
            reply = node.call(s, {"op": "GET_NEIGHBORS"})
            break
        except (CallFailed, RemoteError):
            continue
    else:
        return  # all dead: the suspicion already fell back to a finger or to self
    pred = reply["predecessor"]
    x = NodeRef.from_json(pred) if pred else None
    if x is not None and in_open(x.id, node.me.id, s.id):
        try:
            s, reply = x, node.call(x, {"op": "GET_NEIGHBORS"})  # adopt it only if it answers
        except (CallFailed, RemoteError):
            pass
    node.set_successors(_successor_list(node, s, reply["successors"]))
    try:
        node.call(s, {"op": "NOTIFY", "node": node.me.to_json()})
    except (CallFailed, RemoteError):
        pass


def fix_fingers(node) -> None:
    """One finger per tick, round robin."""
    i = node.next_finger
    node.next_finger = (i + 1) % M
    start = (node.me.id + 2 ** i) % RING_SIZE
    _, successors = node.snapshot()
    if in_half_open(start, node.me.id, successors[0].id):
        node.set_finger(i, successors[0])  # no call needed
        return
    try:
        owners, _ = routing.find_successor(node, start)
    except routing.Unavailable:
        return  # keep the old entry
    node.set_finger(i, owners[0])

def check_predecessor(node) -> None:
    pred, _ = node.snapshot()
    if pred is None or pred.id == node.me.id:
        return
    try:
        node.call(pred, {"op": "PING"})
    except (CallFailed, RemoteError):
        pass  # node.call suspected it, which clears the predecessor
