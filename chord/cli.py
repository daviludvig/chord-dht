"""python3 -m chord.cli [--node HOST:PORT] [--verbose] lookup|put|add|get|ring|state"""

import argparse
import json
import sys

from chord.client import Client
from chord.core.constants import DEFAULT_HOST, DEFAULT_PORT, RING_SIZE
from chord.core.ids import chord_hash
from chord.core.wire import CallFailed, RemoteError


def _address(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"expected HOST:PORT, got {text!r}")
    return host, int(port)


def _json_or_text(text: str):
    try:
        return json.loads(text)
    except ValueError:
        return text


def _version(version) -> str:
    return f"v[{version[0]},{version[1]}]"


def _ids(nodes) -> str:
    return " ".join(str(n["id"]) for n in nodes) or "-"


def _distinct(nodes) -> list:
    """The non-null entries in order, each id once: a finger table reads 41 85 178."""
    out = []
    for n in nodes:
        if n and n["id"] not in [m["id"] for m in out]:
            out.append(n)
    return out


def _cmd_lookup(client, args) -> int:
    successors, path = client.lookup(args.key)
    owner = successors[0]
    print(f"{args.key}  id={chord_hash(args.key)}  owner=n{owner.id} {owner.host}:{owner.port}")
    print("path: " + " -> ".join(str(i) for i in path))
    return 0


def _cmd_write(client, args) -> int:
    write = client.put if args.cmd == "put" else client.add
    reply = write(args.key, _json_or_text(args.value))
    print(f"ok version={reply['version']} replicas={reply['replicas']}")
    return 0


def _cmd_get(client, args) -> int:
    reply = client.get(args.key)
    path = " -> ".join(str(i) for i in reply["path"])
    print(f"{reply['key']} (id {reply['id']}) -> owner {reply['owner_id']}   path {path}")
    for answer in reply["answers"]:
        row = f"  {answer['node']['id']:>3}  "
        if answer["status"] == "found":
            row += _version(answer["version"])
        else:
            row += answer["status"]
        if answer["owner"]:
            row += "  owner"
        print(row.rstrip())
    if not reply["found"]:
        print("not found")
        return 1
    print(json.dumps(reply["value"], ensure_ascii=False))
    return 0


def _cmd_ring(client, args) -> int:
    host, port = args.node[0]
    walk = client.ring(host, port)
    nodes = walk["nodes"]
    if walk["complete"]:  # a closed ring reads best from its lowest id
        low = min(range(len(nodes)), key=lambda i: nodes[i]["node"]["id"])
        nodes = nodes[low:] + nodes[:low]
    print(f"{'id':>3}  {'address':<21} {'pred':>4}  {'fingers':<14} {'primary':>7} {'replica':>7}")
    for st in nodes:
        me, pred = st["node"], st["predecessor"]
        print(f"{me['id']:>3}  {me['host'] + ':' + str(me['port']):<21} "
              f"{pred['id'] if pred else '-':>4}  {_ids(_distinct(st['fingers'])):<14} "
              f"{st['items']['primary']:>7} {st['items']['replica']:>7}")
    if walk["complete"]:
        print(f"{len(nodes)} nodes, back at n{walk['nodes'][0]['node']['id']}")
        return 0
    print(f"stopped after {len(nodes)} nodes: {walk['stopped']}", file=sys.stderr)
    return 1


def _cmd_state(client, args) -> int:
    host, port = args.node[0]
    reply = client.state(host, port, keys=args.keys)
    me, pred = reply["node"], reply["predecessor"]
    print(f"node         {me['id']}  {me['host']}:{me['port']}")
    print(f"predecessor  {pred['id'] if pred else '-'}")
    print(f"successors   {_ids(reply['successors'])}")
    print(f"items        {reply['items']['primary']} primary, {reply['items']['replica']} replica")
    fingers = [f"{(me['id'] + 2 ** i) % RING_SIZE}->{f['id'] if f else '-'}"
               for i, f in enumerate(reply["fingers"])]
    print("fingers      (start->node) " + "  ".join(fingers))
    if args.keys:
        print(f"keys         {len(reply['keys'])}")
        for k in reply["keys"]:
            role = "primary" if k["primary"] else "replica"
            print(f"  {k['id']:>3}  {_version(k['version']):<10} {role:<8} {k['key']}")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="chord.cli")
    parser.add_argument("--node", type=_address, action="append",
                        help=f"bootstrap HOST:PORT, repeatable (default {DEFAULT_HOST}:{DEFAULT_PORT})")
    parser.add_argument("--verbose", action="store_true", help="print each retry and why, on stderr")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("lookup").add_argument("key")
    for name in ("put", "add"):
        p = sub.add_parser(name)
        p.add_argument("key")
        p.add_argument("value")
    sub.add_parser("get").add_argument("key")
    sub.add_parser("ring")
    sub.add_parser("state").add_argument("--keys", action="store_true")
    args = parser.parse_args(argv)
    args.node = args.node or [(DEFAULT_HOST, DEFAULT_PORT)]
    client = Client(args.node, verbose=args.verbose)

    commands = {"lookup": _cmd_lookup, "put": _cmd_write, "add": _cmd_write,
                "get": _cmd_get, "ring": _cmd_ring, "state": _cmd_state}
    try:
        return commands[args.cmd](client, args)
    except RemoteError as exc:
        print(f"error: {exc}", file=sys.stderr)
    except CallFailed as exc:
        print(f"unavailable: {exc}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())