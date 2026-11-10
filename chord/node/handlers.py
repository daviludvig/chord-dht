"""Request dispatch: the table op -> handler. Handlers receive the node as a parameter."""

from chord.core.constants import M, PROTOCOL_VERSION, RING_SIZE
from chord.core.ids import chord_hash, in_half_open
from chord.core.log import log
from chord.core.noderef import NodeRef
from chord.core.wire import error
from chord.data import replication
from chord.data.storage import Item, TooLarge, TypeMismatch
from chord.ring import routing


class BadRequest(Exception):
    pass


def _field(request: dict, name: str, kind: type):
    if name not in request:
        raise BadRequest(f"missing field {name}")
    value = request[name]
    if type(value) is not kind:  # bool is an int subclass, so no isinstance
        raise BadRequest(f"field {name} must be {kind.__name__}")
    return value


def _ring_id(request: dict) -> int:
    value = _field(request, "id", int)
    if not 0 <= value < RING_SIZE:
        raise BadRequest(f"id {value} outside 0..{RING_SIZE - 1}")
    return value


def _is_primary(node, key_id: int) -> bool:
    pred, _ = node.snapshot()
    return pred is None or in_half_open(key_id, pred.id, node.me.id)


def _not_responsible(node, key_id: int) -> dict:
    pred, _ = node.snapshot()
    return error("NOT_RESPONSIBLE",
                 f"key id {key_id} not in ({pred.id if pred else None}, {node.me.id}]",
                 predecessor=pred.to_json() if pred else None)


def ping(node, request):
    return {"ok": True, "node": node.me.to_json(), "m": M, "version": PROTOCOL_VERSION}


def get_neighbors(node, request):
    pred, successors = node.snapshot()
    return {"ok": True, "predecessor": pred.to_json() if pred else None,
            "successors": [n.to_json() for n in successors]}


def notify(node, request):
    try:
        p = NodeRef.from_json(request.get("node"))
    except ValueError as exc:
        raise BadRequest(str(exc))
    accepted = node.set_predecessor(p, if_closer=True)
    if accepted:
        node.soon(replication.handoff, p)
    return {"ok": True, "accepted": accepted}


def lookup_step(node, request):
    return routing.step(node, _ring_id(request))


def find_successor(node, request):
    try:
        successors, path = routing.find_successor(node, _ring_id(request))
    except routing.Unavailable as exc:
        return error("UNAVAILABLE", str(exc))
    if node.verbose:
        log(node.me.id, "LOOKUP", f"{request['id']} path {' -> '.join(map(str, path))} owner {successors[0].id}")
    return {"ok": True, "successors": [n.to_json() for n in successors], "path": path}


def put(node, request):
    key = _field(request, "key", str)
    if "value" not in request:
        raise BadRequest("missing field value")
    key_id = chord_hash(key)
    if not _is_primary(node, key_id):
        return _not_responsible(node, key_id)
    try:
        item = node.store.write_put(key, request["value"], node.me.id)
    except TooLarge as exc:
        return error("TOO_LARGE", str(exc))
    replicas = 1 + replication.replicate_item(node, item)
    log(node.me.id, "PUT", f"{key} v{list(item.version)} replicas={replicas}")
    return {"ok": True, "version": list(item.version), "replicas": replicas}


def add(node, request):
    key = _field(request, "key", str)
    if "member" not in request:
        raise BadRequest("missing field member")
    key_id = chord_hash(key)
    if not _is_primary(node, key_id):
        return _not_responsible(node, key_id)
    try:
        item, added = node.store.write_add(key, request["member"], node.me.id)
    except TypeMismatch as exc:
        return error("TYPE_MISMATCH", str(exc))
    except TooLarge as exc:
        return error("TOO_LARGE", str(exc))
    replicas = 1 + replication.replicate_item(node, item)
    if added:
        log(node.me.id, "ADD", f"{key} v{list(item.version)} replicas={replicas}")
    return {"ok": True, "version": list(item.version), "replicas": replicas, "added": added}


def get(node, request):
    key = _field(request, "key", str)
    item = node.store.get(key)
    reply = {"ok": True, "found": item is not None, "node": node.me.to_json(),
             "owner": _is_primary(node, chord_hash(key))}
    if item is not None:
        reply |= {"value": item.value, "version": list(item.version)}
    return reply


def replicate(node, request):
    items = request.get("items")
    if not isinstance(items, list):
        raise BadRequest("items must be a list")
    try:
        accepted = sum(node.store.merge(Item.from_json(i)) for i in items)
    except (KeyError, TypeError, ValueError) as exc:
        raise BadRequest(f"malformed item: {exc!r}")
    return {"ok": True, "accepted": accepted}


def state(node, request):
    with node.lock:
        pred, successors, fingers = node.predecessor, list(node.successors), list(node.fingers)
    is_primary = lambda k: pred is None or in_half_open(k, pred.id, node.me.id)
    primary, replica = node.store.counts(is_primary)
    reply = {"ok": True, "node": node.me.to_json(),
             "predecessor": pred.to_json() if pred else None,
             "successors": [n.to_json() for n in successors],
             "fingers": [f.to_json() if f else None for f in fingers],
             "items": {"primary": primary, "replica": replica}}
    if request.get("keys") is True:
        items = sorted(node.store.items_where(lambda k: True), key=lambda i: chord_hash(i.key))
        reply["keys"] = [{"key": i.key, "id": chord_hash(i.key), "version": list(i.version),
                          "primary": is_primary(chord_hash(i.key))} for i in items]
    return reply


HANDLERS = {
    "PING": ping, "GET_NEIGHBORS": get_neighbors, "NOTIFY": notify,
    "LOOKUP_STEP": lookup_step, "FIND_SUCCESSOR": find_successor,
    "PUT": put, "ADD": add, "GET": get, "REPLICATE": replicate, "STATE": state,
}


def dispatch(node, request: dict) -> dict:
    handler = HANDLERS.get(request["op"])
    if handler is None:
        return error("UNKNOWN_OP", f"unknown op {request['op']}")
    try:
        return handler(node, request)
    except BadRequest as exc:
        return error("BAD_REQUEST", str(exc))
