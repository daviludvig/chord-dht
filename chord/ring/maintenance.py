"""Create, join and stabilize. Receives the node as a parameter."""

from chord.core.constants import CLIENT_TIMEOUT, M, PROTOCOL_VERSION
from chord.core.ids import in_open
from chord.core.noderef import NodeRef
from chord.core.wire import CallFailed, RemoteError


class JoinError(Exception):
    def __init__(self, message: str, status: int):
        super().__init__(message)
        self.status = status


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
    owner = NodeRef.from_json(reply["successors"][0])
    if owner.id == node.me.id:
        if (owner.host, owner.port) == (node.me.host, node.me.port):
            raise JoinError(f"the ring still lists a node at {owner.host}:{owner.port}, the "
                            "crashed process this one replaces; try again in a few seconds", 2)
        raise JoinError(f"id {node.me.id} is taken by {owner.host}:{owner.port}; use --id", 2)
    return [owner]  # a successor list of one


def stabilize(node) -> None:
    _, successors = node.snapshot()
    s = successors[0]
    try:
        reply = node.call(s, {"op": "GET_NEIGHBORS"})
        pred = reply["predecessor"]
        x = NodeRef.from_json(pred) if pred else None
        if x is not None and in_open(x.id, node.me.id, s.id):  # a node slipped in between: adopt it
            node.call(x, {"op": "GET_NEIGHBORS"})  # only adopt it if it answers
            s = x
        node.set_successors([s])
        node.call(s, {"op": "NOTIFY", "node": node.me.to_json()})
    except (CallFailed, RemoteError):
        return  # no failure handling yet: try again on the next tick
