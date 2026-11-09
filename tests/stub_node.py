""A stand-in for chord.node, so the launcher tests needs no ring.

It takes the node's flags, binds the port and answers PING as a node does;
any other op gets UNKNOWN_OP. Run it through the launcher with

    RING_NODE_MODULE=tests.stub_node python3 scripts/ring.py up 8

or by hand: python3 -m tests.stub_node --port 7400 [--join 127.0.0.1:7400]
"""

import argparse
import threading

from chord.core.constants import DEFAULT_HOST, DEFAULT_PORT, M, PROTOCOL_VERSION
from chord.core.ids import node_id
from chord.core.log import log
from chord.core.wire import error, serve


def main() -> None:
    parser = argparse.ArgumentParser(prog="stub_node")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--join")  # accepted and ignored
    parser.add_argument("--id", type=int)
    parser.add_argument("--verbose", action="store_true")  # accepted and ignored
    args = parser.parse_args()

    me = {
        "id": args.id if args.id is not None else node_id(args.host, args.port),
        "host": args.host,
        "port": args.port,
    }

    def handle(request: dict) -> dict:
        if request["op"] == "PING":
            return {"ok": True, "node": me, "m": M, "version": PROTOCOL_VERSION}
        return error("UNKNOWN_OP", f"stub node only answers PING, not {request['op']}")

    serve(args.host, args.port, handle)
    log(me["id"], "START", f"{args.host}:{args.port} (stub)")
    threading.Event().wait()


if __name__ == "__main__":
    main()
