"""The client: retries while the ring repairs itself, reads from the replica set, cli ring."""

import contextlib
import io
import time
import unittest
from unittest import mock

from chord import cli
from chord.client import Client
from chord.core.constants import BACKOFF, CLIENT_RETRIES, DEFAULT_HOST
from chord.core.wire import CallFailed, RemoteError
from tests.cluster import REFERENCE_IDS, Cluster, free_ports


def run_cli(*argv):
    """(exit status, stdout, stderr) of python3 -m chord.cli *argv, in this process."""
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            status = cli.main(list(argv))
        except SystemExit as exc:  # argparse on a usage error
            status = exc.code
    return status, out.getvalue(), err.getvalue()


def ids(answers):
    return [a["node"]["id"] for a in answers]


class WithoutARing(unittest.TestCase):
    def test_a_dead_bootstrap_is_retried_with_the_backoff_then_given_up(self):
        client = Client([(DEFAULT_HOST, free_ports(1)[0])])
        with mock.patch("chord.client.time.sleep") as sleep:
            with self.assertRaises(CallFailed):
                client.put("k", 1)
        self.assertEqual([c.args[0] for c in sleep.call_args_list], list(BACKOFF[:CLIENT_RETRIES - 1]))

    def test_verbose_prints_each_retry_and_why(self):
        client = Client([(DEFAULT_HOST, free_ports(1)[0])], verbose=True)
        err = io.StringIO()
        with mock.patch("chord.client.time.sleep"), contextlib.redirect_stderr(err):
            with self.assertRaises(CallFailed):
                client.get("k")
        lines = err.getvalue().splitlines()
        self.assertEqual(sum(line.startswith("retry ") for line in lines), CLIENT_RETRIES - 1)
        self.assertIn("CallFailed", lines[0])
        self.assertIn("giving up", lines[-1])

    def fake_ring(self, successor_of, dead=()):
        """A Client whose STATE calls answer from a table instead of the network."""
        client = Client([])

        def state(host, port, keys=False):
            if port in dead:
                raise CallFailed(f"{host}:{port}: connection refused")
            nxt = successor_of[port]
            return {"ok": True, "node": {"id": port, "host": host, "port": port},
                    "predecessor": None, "successors": [{"id": nxt, "host": host, "port": nxt}],
                    "items": {"primary": 0, "replica": 0}}

        client.state = state
        return client

    def test_ring_stops_on_a_loop_that_skips_the_start(self):
        walk = self.fake_ring({1: 41, 41: 85, 85: 41}).ring(DEFAULT_HOST, 1)
        self.assertFalse(walk["complete"])
        self.assertEqual([st["node"]["id"] for st in walk["nodes"]], [1, 41, 85])
        self.assertIn("n41 came back", walk["stopped"])

    def test_ring_stops_at_a_node_that_does_not_answer(self):
        walk = self.fake_ring({1: 41, 41: 85}, dead={85}).ring(DEFAULT_HOST, 1)
        self.assertFalse(walk["complete"])
        self.assertEqual(len(walk["nodes"]), 2)
        self.assertIn("did not answer", walk["stopped"])

    def test_a_one_node_ring_is_complete(self):
        walk = self.fake_ring({1: 1}).ring(DEFAULT_HOST, 1)
        self.assertEqual((walk["complete"], len(walk["nodes"])), (True, 1))


class SharedRing(unittest.TestCase):
    """The reference ring, undisturbed."""

    @classmethod
    def setUpClass(cls):
        cls.cluster = Cluster.for_class(cls).start()
        cls.cluster.wait_converged(15)
        cls.client = cls.cluster.client(250)
        cls.client.put("kw:curiosity", ["a1b2c3d4e5f6", "0f9e8d7c6b5a"])

    def node(self, node_id):
        return f"{DEFAULT_HOST}:{self.cluster.ports[node_id]}"

    def test_get_asks_the_whole_replica_set(self):
        got = self.client.get("kw:curiosity")
        self.assertEqual((got["found"], got["value"]), (True, ["a1b2c3d4e5f6", "0f9e8d7c6b5a"]))
        self.assertEqual((got["node"]["id"], got["owner"], got["owner_id"]), (128, True, 128))
        self.assertEqual(ids(got["answers"]), [128, 178, 191])
        self.assertEqual([a["status"] for a in got["answers"]], ["found"] * 3)
        self.assertEqual([a["owner"] for a in got["answers"]], [True, False, False])

    def test_a_missing_key_is_missing_on_every_replica(self):
        got = self.client.get("no-such-key")
        self.assertFalse(got["found"])
        self.assertEqual([a["status"] for a in got["answers"]], ["missing"] * 3)

    def test_an_error_that_a_retry_cannot_fix_is_raised_at_once(self):
        self.client.put("greeting", "hello")
        started = time.monotonic()
        with self.assertRaises(RemoteError) as caught:
            self.client.add("greeting", "x")
        self.assertEqual(caught.exception.code, "TYPE_MISMATCH")
        self.assertLess(time.monotonic() - started, BACKOFF[0])

    def test_ring_walks_the_reference_ring_once(self):
        walk = self.client.ring(DEFAULT_HOST, self.cluster.ports[250])
        self.assertTrue(walk["complete"])
        self.assertEqual([st["node"]["id"] for st in walk["nodes"]], [250, 1, 41, 85, 128, 178, 191, 233])

    def test_cli_ring_prints_the_nodes_in_id_order_and_stops(self):
        status, out, _ = run_cli("--node", self.node(250), "ring")
        self.assertEqual(status, 0)
        rows = [line.split() for line in out.splitlines()[1:-1]]
        self.assertEqual([int(r[0]) for r in rows], sorted(REFERENCE_IDS))
        row_128 = rows[[int(r[0]) for r in rows].index(128)]
        self.assertEqual(row_128[2], "85")
        self.assertTrue(set(row_128[3:-2]) <= {"178", "233", "1"})  # fingers, filled in as they settle
        self.assertIn("8 nodes", out.splitlines()[-1])

    def test_cli_get_prints_one_row_per_replica_then_the_value(self):
        status, out, _ = run_cli("--node", self.node(250), "get", "kw:curiosity")
        self.assertEqual(status, 0)
        lines = out.splitlines()
        self.assertEqual(lines[0], "kw:curiosity (id 105) -> owner 128   path 250 -> 85")
        self.assertEqual(lines[1:4], ["  128  v[1,128]  owner", "  178  v[1,128]", "  191  v[1,128]"])
        self.assertEqual(lines[4], '["a1b2c3d4e5f6", "0f9e8d7c6b5a"]')

    def test_cli_state_is_readable(self):
        status, out, _ = run_cli("--node", self.node(128), "state", "--keys")
        self.assertEqual(status, 0)
        self.assertIn("predecessor  85", out)
        self.assertIn("successors   178 191 233", out)
        self.assertRegex(out, r"105 +v\[1,128\] +primary +kw:curiosity")

    def test_cli_exit_status(self):
        self.assertEqual(run_cli("--node", self.node(250), "get", "no-such-key")[0], 1)
        self.assertEqual(run_cli("no-such-command")[0], 2)
        self.assertEqual(run_cli("--node", "not-an-address", "ring")[0], 2)


class OwnerCrash(unittest.TestCase):
    """Node 128, the owner of kw:curiosity, is killed; each test has its own ring."""

    def setUp(self):
        self.cluster = Cluster(self).start()
        self.cluster.wait_converged(15)
        self.assertEqual(self.cluster.client(250).put("kw:curiosity", ["p77"])["replicas"], 3)

    def addr(self, node_id):
        return DEFAULT_HOST, self.cluster.ports[node_id]

    def test_get_right_after_the_crash_answers_from_the_other_replicas(self):
        self.cluster.kill(128)
        started = time.monotonic()
        got = self.cluster.client(250).get("kw:curiosity")
        self.assertLess(time.monotonic() - started, BACKOFF[0])  # no retry, no waiting
        self.assertEqual((got["found"], got["value"]), (True, ["p77"]))
        if 128 in ids(got["answers"]):  # the ring has not noticed yet: almost always
            self.assertEqual(got["answers"][0]["status"], "unreachable")

        # a first bootstrap that is dead: the client goes on to the next one
        got = Client([self.addr(128), self.addr(250)]).get("kw:curiosity")
        self.assertEqual(got["value"], ["p77"])

        # once the ring has repaired itself, the replica set is 178, 191, 233
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            got = self.cluster.client(250).get("kw:curiosity")
            if ids(got["answers"]) == [178, 191, 233] and all(a["status"] == "found" for a in got["answers"]):
                break
            time.sleep(0.2)
        else:
            self.fail(f"replica set never became 178, 191, 233: {got['answers']}{self.cluster.logs()}")
        self.assertEqual([a["owner"] for a in got["answers"]], [True, False, False])

    def test_put_right_after_the_crash_succeeds_within_the_retries(self):
        self.cluster.kill(128)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            reply = Client([self.addr(250)], verbose=True).put("kw:curiosity", ["p77", "p80"])
        self.assertEqual(reply["version"], [2, 178])
        self.assertIn("-> owner n178", err.getvalue())  # usually after "retry 1/4 ... n128 refused"
        self.assertEqual(self.cluster.client(250).get("kw:curiosity")["value"], ["p77", "p80"])


if __name__ == "__main__":
    unittest.main()