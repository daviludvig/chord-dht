"""python3 -m chord.node: the flags and the start, nothing else."""

import argparse
import sys
import threading

from chord.core.constants import DEFAULT_HOST, DEFAULT_PORT, RING_SIZE
from chord.core.ids import node_id
from chord.core.noderef import NodeRef
from chord.node.handlers import dispatch
from chord.node.state import Node
from chord.ring.maintenance import JoinError


def _address(text: str) -> tuple[str, int]:
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"expected HOST:PORT, got {text!r}")
    return host, int(port)


def main() -> None:
    parser = argparse.ArgumentParser(prog="chord.node")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--join", type=_address, metavar="HOST:PORT")
    parser.add_argument("--id", type=int)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    if args.id is not None and not 0 <= args.id < RING_SIZE:
        parser.error(f"--id must be in 0..{RING_SIZE - 1}")

    me = NodeRef(args.id if args.id is not None else node_id(args.host, args.port),
                 args.host, args.port)
    node = Node(me, dispatch, verbose=args.verbose)
    try:
        node.start(join=args.join)
    except JoinError as exc:
        print(f"chord.node: {exc}", file=sys.stderr)
        sys.exit(exc.status)
    except OSError as exc:
        print(f"chord.node: cannot listen on {args.host}:{args.port}: {exc}", file=sys.stderr)
        sys.exit(1)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        node.stop()


if __name__ == "__main__":
    main()
