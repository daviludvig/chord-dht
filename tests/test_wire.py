import contextlib
import io
import json
import socket
import threading
import time
import unittest

from chord.core.constants import MAX_LINE_BYTES, RPC_TIMEOUT
from chord.core.wire import CallFailed, RemoteError, call, error, serve

HOST = "127.0.0.1"


def echo(request):
    return {"ok": True, "echo": request}


class WireTest(unittest.TestCase):
    def start(self, handler=echo):
        server = serve(HOST, 0, handler)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server.server_address[1]

    def connect(self, port):
        sock = socket.create_connection((HOST, port), timeout=2)
        self.addCleanup(sock.close)
        return sock, sock.makefile("rwb")

    def test_round_trip(self):
        port = self.start()
        reply = call(HOST, port, {"op": "PING", "id": 105}, RPC_TIMEOUT)
        self.assertEqual(reply["echo"], {"op": "PING", "id": 105})

    def test_not_json_is_bad_request(self):
        port = self.start()
        sock, stream = self.connect(port)
        self.addCleanup(stream.close)
        stream.write(b"not json\n")
        stream.flush()
        self.assertEqual(json.loads(stream.readline())["error"], "BAD_REQUEST")

    def test_no_op_is_bad_request(self):
        port = self.start()
        with self.assertRaises(RemoteError) as caught:
            call(HOST, port, {"id": 105}, RPC_TIMEOUT)
        self.assertEqual(caught.exception.code, "BAD_REQUEST")

    def test_long_line_is_bad_request_and_closes(self):
        port = self.start()
        sock, stream = self.connect(port)
        self.addCleanup(stream.close)
        stream.write(b"x" * (MAX_LINE_BYTES + 1) + b"\n")
        stream.flush()
        self.assertEqual(json.loads(stream.readline())["error"], "BAD_REQUEST")
        self.assertEqual(stream.readline(), b"")

    def test_two_requests_on_one_connection(self):
        port = self.start()
        sock, stream = self.connect(port)
        self.addCleanup(stream.close)
        for id_ in (1, 2):
            stream.write(json.dumps({"op": "PING", "id": id_}).encode() + b"\n")
            stream.flush()
            self.assertEqual(json.loads(stream.readline())["echo"]["id"], id_)

    def test_handler_exception_is_internal_and_server_survives(self):
        def handler(request):
            if request["op"] == "BOOM":
                raise ValueError("boom")
            return {"ok": True}

        port = self.start(handler)
        with contextlib.redirect_stderr(io.StringIO()) as stderr:
            with self.assertRaises(RemoteError) as caught:
                call(HOST, port, {"op": "BOOM"}, RPC_TIMEOUT)
        self.assertEqual(caught.exception.code, "INTERNAL")
        self.assertIn("ValueError", stderr.getvalue())
        self.assertTrue(call(HOST, port, {"op": "PING"}, RPC_TIMEOUT)["ok"])

    def test_closed_port_fails_fast(self):
        with socket.socket() as sock:
            sock.bind((HOST, 0))
            port = sock.getsockname()[1]
        start = time.monotonic()
        with self.assertRaises(CallFailed):
            call(HOST, port, {"op": "PING"}, RPC_TIMEOUT)
        self.assertLess(time.monotonic() - start, RPC_TIMEOUT)

    def test_slow_handler_times_out(self):
        def handler(request):
            time.sleep(2)
            return {"ok": True}

        port = self.start(handler)
        start = time.monotonic()
        with self.assertRaises(CallFailed):
            call(HOST, port, {"op": "PING"}, RPC_TIMEOUT)
        elapsed = time.monotonic() - start
        self.assertGreaterEqual(elapsed, RPC_TIMEOUT * 0.9)
        self.assertLess(elapsed, RPC_TIMEOUT * 2)

    def test_ok_false_is_remote_error_not_call_failed(self):
        port = self.start(lambda request: error("NOT_RESPONSIBLE", "no", predecessor=None))
        with self.assertRaises(RemoteError) as caught:
            call(HOST, port, {"op": "PUT"}, RPC_TIMEOUT)
        self.assertEqual(caught.exception.code, "NOT_RESPONSIBLE")
        self.assertIsNone(caught.exception.response["predecessor"])

    def test_garbage_reply_is_call_failed(self):
        with socket.socket() as listener:
            listener.bind((HOST, 0))
            listener.listen()
            port = listener.getsockname()[1]

            def reply_garbage():
                conn, _ = listener.accept()
                with conn:
                    conn.recv(1024)
                    conn.sendall(b"garbage\n")

            thread = threading.Thread(target=reply_garbage)
            thread.start()
            with self.assertRaises(CallFailed):
                call(HOST, port, {"op": "PING"}, RPC_TIMEOUT)
            thread.join()

    def test_fifty_concurrent_calls(self):
        port = self.start()
        results = []

        def one(i):
            results.append(call(HOST, port, {"op": "PING", "id": i}, RPC_TIMEOUT)["echo"]["id"])

        threads = [threading.Thread(target=one, args=(i,)) for i in range(50)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sorted(results), list(range(50)))


if __name__ == "__main__":
    unittest.main()
