"""The acceptance criteria of the walking skeleton, with real processes and the real client."""

import os
import random
import subprocess
import sys
import threading
import time
import unittest

from chord.core.constants import DEFAULT_HOST, REPLICATION_FACTOR, SUCCESSOR_LIST_LEN
from chord.core.ids import chord_hash
from chord.core.wire import CallFailed, RemoteError, call
from tests.cluster import REFERENCE_IDS, ROOT, Cluster, expected_owner, free_ports


class SharedRing(unittest.TestCase):
    """One ring of eight, shared by the tests that do not disturb it."""

    @classmethod
    def setUpClass(cls):
        cls.cluster = Cluster.for_class(cls).start()
        cls.settled = cls.cluster.wait_converged(10)

    def test_the_ring_settles_in_ten_seconds_and_matches_the_reference_ring(self):
        print(f"\n  eight nodes settled {self.settled:.1f}s after the last join", file=sys.stderr)
        self.assertTrue(self.cluster.converged())
        for x in REFERENCE_IDS:
            self.assertEqual(len(self.cluster.state(x)["successors"]), SUCCESSOR_LIST_LEN)

    def test_every_bootstrap_resolves_kw_curiosity_to_node_128(self):
        for via in REFERENCE_IDS:
            successors, path = self.cluster.client(via).lookup("kw:curiosity")
            self.assertEqual(successors[0].id, 128, via)
            self.assertEqual(path[0], via)

    def test_add_is_idempotent_and_get_of_a_missing_key_is_not_found(self):
        client = self.cluster.client()
        for member in ("d1", "d2", "d1"):
            client.add("kw:idempotent", member)
        self.assertEqual(client.get("kw:idempotent")["value"], ["d1", "d2"])
        self.assertFalse(client.get("no-such-key")["found"])

    def test_a_ninth_node_with_a_taken_id_exits_with_status_2(self):
        result = subprocess.run(
            [sys.executable, "-m", "chord.node", "--port", str(free_ports(1)[0]), "--id", "128",
             "--join", f"{DEFAULT_HOST}:{self.cluster.ports[250]}"],
            cwd=ROOT, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 2)
        self.assertIn("taken", result.stderr)

    def test_a_node_with_no_bootstrap_to_join_exits_with_status_1(self):
        dead, port = free_ports(2)
        result = subprocess.run(
            [sys.executable, "-m", "chord.node", "--port", str(port), "--join", f"{DEFAULT_HOST}:{dead}"],
            cwd=ROOT, capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 1)

    def test_protocol_errors_cross_the_wire(self):
        port = self.cluster.ports[128]
        for request, code in [({"op": "PUT", "key": "greeting", "value": 1}, "NOT_RESPONSIBLE"),
                              ({"op": "NOPE"}, "UNKNOWN_OP"), ({"op": "LOOKUP_STEP"}, "BAD_REQUEST")]:
            with self.assertRaises(RemoteError) as caught:
                call(DEFAULT_HOST, port, request, 2)
            self.assertEqual(caught.exception.code, code)

    def test_concurrent_clients_do_not_deadlock(self):
        errors = []

        def worker(w):
            client = self.cluster.client(REFERENCE_IDS[w % 8])
            try:
                for i in range(25):
                    client.put(f"load-{w}-{i}", i)
                    assert client.get(f"load-{w}-{i}")["value"] == i
            except Exception as exc:  # collected and failed on below
                errors.append(repr(exc))

        threads = [threading.Thread(target=worker, args=(w,)) for w in range(8)]
        started = time.monotonic()
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)
        self.assertFalse(any(t.is_alive() for t in threads), "a client is stuck")
        self.assertEqual(errors, [])
        self.assertLess(time.monotonic() - started, 30)
        self.assertTrue(self.cluster.converged())


class HundredKeys(unittest.TestCase):
    def test_a_hundred_random_keys_go_in_through_one_node_and_out_through_another(self):
        cluster = Cluster(self).start()  # its own ring: the counts below must be exact
        cluster.wait_converged(10)
        rng = random.Random(5)
        keys = {f"key-{rng.getrandbits(32):08x}": rng.getrandbits(16) for _ in range(100)}
        writer, reader = cluster.client(REFERENCE_IDS[0]), cluster.client(REFERENCE_IDS[3])
        replica_set = {}  # owner id -> the ids that hold its copies
        for x in REFERENCE_IDS:
            successors = [s["id"] for s in cluster.state(x)["successors"]]
            replica_set[x] = [s for s in successors[:REPLICATION_FACTOR - 1] if s != x]
        for key, value in keys.items():
            owner = expected_owner(REFERENCE_IDS, chord_hash(key))
            self.assertEqual(writer.put(key, value)["replicas"], 1 + len(replica_set[owner]))
        for key, value in keys.items():
            got = reader.get(key)
            self.assertTrue(got["found"], key)
            self.assertEqual(got["value"], value)
            self.assertEqual(got["node"]["id"], expected_owner(REFERENCE_IDS, chord_hash(key)))
            self.assertTrue(got["owner"])

        # STATE on every node: its primary count is exactly the keys the oracle gives it,
        # and its replica count the keys of the owners whose replica set it is in
        primary = {x: 0 for x in REFERENCE_IDS}
        replica = {x: 0 for x in REFERENCE_IDS}
        for key in keys:
            owner = expected_owner(REFERENCE_IDS, chord_hash(key))
            primary[owner] += 1
            for x in replica_set[owner]:
                replica[x] += 1
        self.assertEqual(sum(primary.values()), 100)
        for x in REFERENCE_IDS:
            self.assertEqual(cluster.state(x)["items"], {"primary": primary[x], "replica": replica[x]}, x)


class Kill(unittest.TestCase):
    def test_killing_a_node_leaves_the_others_answering(self):
        cluster = Cluster(self).start()
        cluster.wait_converged(10)
        cluster.kill(128)
        with self.assertRaises(CallFailed):
            cluster.state(128)
        for x in REFERENCE_IDS:
            if x != 128:
                self.assertEqual(cluster.state(x)["node"]["id"], x)


class TwoNodes(unittest.TestCase):
    def test_one_node_ring_answers_and_a_second_node_links_up_within_three_seconds(self):
        cluster = Cluster(self, ids=[85, 250])
        cluster.spawn(85)  # creates a ring
        client = cluster.client(85)
        client.put("solo", 1)
        self.assertEqual(client.get("solo")["value"], 1)

        cluster.spawn(250, join_id=85)
        took = cluster.wait_converged(3)
        print(f"\n  two nodes linked up {took:.1f}s after the join", file=sys.stderr)
        self.assertEqual(cluster.links(), {85: (250, 250), 250: (85, 85)})


@unittest.skipUnless(os.environ.get("CHORD_SOAK_SECONDS"), "set CHORD_SOAK_SECONDS=300 to run")
class Soak(unittest.TestCase):
    def test_eight_nodes_keep_answering(self):
        """No handler stuck behind a lock: every node answers STATE fast, the ring does not drift,
        writes keep working, and no node prints a traceback."""
        cluster = Cluster(self)
        cluster.start()
        cluster.wait_converged(10)
        client = cluster.client()
        deadline = time.monotonic() + int(os.environ["CHORD_SOAK_SECONDS"])
        rounds = 0
        while time.monotonic() < deadline:
            for x in REFERENCE_IDS:
                t0 = time.monotonic()
                cluster.state(x)
                self.assertLess(time.monotonic() - t0, 0.5, f"n{x} is slow to answer")
            self.assertTrue(cluster.converged(), "the ring drifted")
            client.put(f"soak-{rounds}", rounds)
            self.assertEqual(client.get(f"soak-{rounds}")["value"], rounds)
            rounds += 1
            time.sleep(2)
        self.assertNotIn("Traceback", cluster.logs())
        print(f"\n  soak: {rounds} rounds over {os.environ['CHORD_SOAK_SECONDS']}s, all answered", file=sys.stderr)


if __name__ == "__main__":
    unittest.main()
