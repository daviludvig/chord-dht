"""Finger tables: fix_fingers against the oracle, and the short paths they give."""

import contextlib
import io
import random
import time
import unittest

from chord.core.constants import LOOKUP_CANDIDATES, M, RING_SIZE
from chord.core.ids import chord_hash
from chord.ring import routing
from chord.ring.maintenance import fix_fingers
from tests.cluster import REFERENCE_IDS, Cluster, MemoryRing, expected_fingers, expected_owner


def one_successor(ring):
    """Each node forgets all but its first successor: the ring of the slide without fingers."""
    for node in ring.nodes.values():
        node.successors = node.successors[:1]


def path_of(ring, start, key_id):
    successors, path = routing.find_successor(ring.nodes[start], key_id)
    return successors[0].id, path


class FingerTable(unittest.TestCase):
    def setUp(self):
        self.out = io.StringIO()
        redirect = contextlib.redirect_stdout(self.out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)
        self.ring = MemoryRing(REFERENCE_IDS)
        self.ring.stabilize(30)

    def test_after_one_round_every_table_equals_the_oracle(self):
        self.ring.fix_fingers()
        self.assertEqual(self.ring.fingers(), expected_fingers(REFERENCE_IDS))

    def test_node_1_has_the_table_on_the_slides(self):
        self.ring.fix_fingers()
        self.assertEqual(self.ring.fingers()[1], [41, 41, 41, 41, 41, 41, 85, 178])

    def test_one_finger_per_call_round_robin(self):
        node = self.ring.nodes[1]
        fix_fingers(node)
        fix_fingers(node)
        self.assertEqual([f.id if f else None for f in node.fingers], [41, 41] + [None] * (M - 2))
        self.assertEqual(node.next_finger, 2)

    def test_a_finger_inside_the_gap_to_the_successor_costs_no_call(self):
        node = self.ring.nodes[1]  # starts 2, 3, 5, 9, 17, 33 all fall in (1, 41]
        calls = []
        real_call = node._remote_call
        node._remote_call = lambda *a: calls.append(a) or real_call(*a)
        for _ in range(6):
            fix_fingers(node)
        self.assertEqual(calls, [])
        fix_fingers(node)  # start 65 is past 41: a lookup
        self.assertNotEqual(calls, [])

    def test_a_failed_lookup_keeps_the_old_entry(self):
        self.ring.fix_fingers()
        node = self.ring.nodes[1]
        self.ring.crash(41)  # the successor dies; with no #7 every lookup from 1 fails
        node.next_finger = 7
        fix_fingers(node)
        self.assertEqual(node.fingers[7].id, 178)

    def test_closest_preceding_draws_on_fingers_closest_first(self):
        self.ring.fix_fingers()
        candidates = [n.id for n in routing.closest_preceding(self.ring.nodes[1], 240)]
        self.assertEqual(candidates, [178, 128, 85, 41])
        step = routing.step(self.ring.nodes[1], 240)
        self.assertEqual([c["id"] for c in step["candidates"]], candidates[:LOOKUP_CANDIDATES])

    def test_the_paths_on_the_slides(self):
        self.ring.fix_fingers()
        self.assertEqual(path_of(self.ring, 1, chord_hash("kw:curiosity")), (128, [1, 85]))
        self.assertEqual(path_of(self.ring, 233, chord_hash("kw:curiosity")), (128, [233, 41, 85]))
        self.assertEqual(path_of(self.ring, 1, chord_hash("kw:dead")), (250, [1, 178, 233]))

    def test_without_fingers_the_same_lookup_walks_the_ring(self):
        one_successor(self.ring)
        self.assertEqual(path_of(self.ring, 1, chord_hash("kw:dead")),
                         (250, [1, 41, 85, 128, 178, 191, 233]))

    def test_fingers_shorten_the_mean_path(self):
        rng = random.Random(6)
        queries = [(rng.choice(REFERENCE_IDS), rng.randrange(RING_SIZE)) for _ in range(200)]

        def mean_length():
            total = 0
            for start, key_id in queries:
                owner, path = path_of(self.ring, start, key_id)
                self.assertEqual(owner, expected_owner(REFERENCE_IDS, key_id))
                total += len(path)
            return total / len(queries)

        lists = {x: node.successors for x, node in self.ring.nodes.items()}
        one_successor(self.ring)
        without = mean_length()
        for x, node in self.ring.nodes.items():
            node.successors = lists[x]
        self.ring.fix_fingers()
        with_fingers = mean_length()
        print(f"mean path over 200 lookups: {without:.2f} without fingers, {with_fingers:.2f} with",
              file=__import__("sys").stderr)
        self.assertLess(with_fingers, without)


class RealRing(unittest.TestCase):
    def test_fingers_converge_to_the_oracle_on_real_processes(self):
        cluster = Cluster(self).start()
        cluster.wait_converged(10)
        expected = expected_fingers(REFERENCE_IDS)
        deadline = time.monotonic() + 15
        while True:
            fingers = {x: [f["id"] if f else None for f in cluster.state(x)["fingers"]] for x in REFERENCE_IDS}
            if fingers == expected or time.monotonic() > deadline:
                break
            time.sleep(0.5)
        self.assertEqual(fingers, expected)
        successors, path = cluster.client(1).lookup("kw:dead")
        self.assertEqual((successors[0].id, path), (250, [1, 178, 233]))


if __name__ == "__main__":
    unittest.main()
