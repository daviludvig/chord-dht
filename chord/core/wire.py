"""One JSON object per line over TCP: calls with timeouts and a threaded server."""

import json
import socket
import socketserver
import threading
import traceback
from collections.abc import Callable

from chord.core.constants import MAX_LINE_BYTES


class CallFailed(Exception):
    """The call failed: refused, timed out, reset, or garbage."""


class RemoteError(Exception):
    """The peer answered ok: false. It is alive."""

    def __init__(self, response: dict):
        self.code = response.get("error", "INTERNAL")
        self.message = response.get("message", "")
        self.response = response
        super().__init__(f"{self.code}: {self.message}")


def error(code: str, message: str, **extra) -> dict:
    return {"ok": False, "error": code, "message": message, **extra}


def _encode(message: dict) -> bytes:
    return json.dumps(message, separators=(",", ":")).encode("utf-8") + b"\n"

def call(host: str, port: int, request: dict, timeout: float) -> dict:
    try: 
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.sendall(_encode(request))
            with sock.makefile("rb") as reader:
                line = reader.readline(MAX_LINE_BYTES + 1)
    except OSError as exc: # deny, reset and timeout are subclasses
        raise CallFailed(f"{host}:{port}: {exc}") from exc

    if not line.endswith(b"\n"): # other side died middle of line
        raise CallFailed(f"{host}:{port}: no complete line")
    try:
        response = json.loads(line)
    except ValueError as exc: # JSONDecodeError and UnicodeDecodeError are subclasses
        raise CallFailed(f"{host}:{port}: not JSON") from exc
    if not isinstance(response, dict) or "ok" not in response:
        raise CallFailed(f"{host}:{port}: not a response")
    
    if not response["ok"]:
        raise RemoteError(response)
    return response

def _answer(handler: Callable[[dict], dict], line: bytes) -> bytes:
    try:
        request = json.loads(line)
    except ValueError:
        return _encode(error("BAD_REQUEST", "not JSON"))
    if not isinstance(request, dict) or not isinstance(request.get("op"), str):
        return _encode(error("BAD_REQUEST", "expected an object with a string op"))
    try:
        return _encode(handler(request))
    except Exception as exc:
        traceback.print_exc()
        return _encode(error("INTERNAL", str(exc)))


class _Connection(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        try:
            while True:
                line = self.rfile.readline(MAX_LINE_BYTES + 1)
                if len(line) > MAX_LINE_BYTES:
                    self.wfile.write(_encode(error("BAD_REQUEST", "line too long")))
                    return
                if not line.endswith(b"\n"):
                    return
                self.wfile.write(_answer(self.server.handler, line))
        except OSError:
            pass

class _Server(socketserver.ThreadingTCPServer):
    daemon_threads = True # conn threads don't block shutdown
    allow_reuse_address = True # a node that restarts is able to bind to the same port
    request_queue_size = 128


def serve(host: str, port: int, handler: Callable[[dict], dict]) -> socketserver.BaseServer:
    server = _Server((host, port), _Connection)
    server.handler = handler
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server