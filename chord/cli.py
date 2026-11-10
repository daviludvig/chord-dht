"""python3 -m chord.cli [--node HOST:PORT] lookup|put|add|get|state"""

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
    node = reply["node"]
    if not reply["found"]:
        print(f"not found (asked n{node['id']})")
        return 1
    print(json.dumps(reply["value"], ensure_ascii=False))
    print(f"version={reply['version']} from n{node['id']}", file=sys.stderr)
    return 0


def _cmd_state(client, args) -> int:
    host, port = args.node[0]
    reply = client.state(host, port, keys=args.keys)
    reply.pop("ok")
    print(json.dumps(reply))
    me = reply["node"]["id"]
    fingers = [f"{(me + 2 ** i) % RING_SIZE}->{f['id'] if f else '-'}" for i, f in enumerate(reply["fingers"])]
    print("fingers (start->node): " + "  ".join(fingers), file=sys.stderr)
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="chord.cli")
    parser.add_argument("--node", type=_address, action="append",
                        help=f"bootstrap HOST:PORT, repeatable (default {DEFAULT_HOST}:{DEFAULT_PORT})")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("lookup").add_argument("key")
    for name in ("put", "add"):
        p = sub.add_parser(name)
        p.add_argument("key")
        p.add_argument("value")
    sub.add_parser("get").add_argument("key")
    sub.add_parser("state").add_argument("--keys", action="store_true")
    args = parser.parse_args(argv)
    args.node = args.node or [(DEFAULT_HOST, DEFAULT_PORT)]
    client = Client(args.node)

    commands = {"lookup": _cmd_lookup, "put": _cmd_write, "add": _cmd_write,
                "get": _cmd_get, "state": _cmd_state}
    try:
        return commands[args.cmd](client, args)
    except RemoteError as exc:
        print(f"error: {exc}", file=sys.stderr)
    except CallFailed as exc:
        print(f"unavailable: {exc}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
