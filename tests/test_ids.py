import random
import unittest

from chord.core.constants import RING_SIZE
from chord.core.ids import chord_hash, distance, in_half_open, in_open, node_id


class IntervalTable(unittest.TestCase):
    """Worked cases of the interval rules, wrap past 255 included."""

    def test_in_half_open(self):
        rows = [
            (105, 85, 128, True),
            (128, 85, 128, True),
            (85, 85, 128, False),
            (0, 250, 1, True),
            (250, 250, 1, False),
            (128, 128, 128, True),
        ]
        for x, a, b, expected in rows:
            with self.subTest(x=x, a=a, b=b):
                self.assertEqual(in_half_open(x, a, b), expected)

    def test_in_open_one_node_ring(self):
        self.assertTrue(in_open(7, 128, 128))


class ReferenceRing(unittest.TestCase):
    """The ids of the reference ring and its reference key."""

    def test_port_to_id(self):
        expected = {
            7402: 1,
            7406: 41,
            7407: 85,
            7404: 128,
            7401: 178,
            7405: 191,
            7403: 233,
            7400: 250,
        }
        for port, id_ in expected.items():
            with self.subTest(port=port):
                self.assertEqual(node_id("127.0.0.1", port), id_)

    def test_reference_key(self):
        self.assertEqual(chord_hash("kw:curiosity"), 105)


class Properties(unittest.TestCase):
    def test_two_arcs_partition_the_ring(self):
        rng = random.Random(5418)
        for _ in range(1000):
            a = rng.randrange(RING_SIZE)
            b = rng.randrange(RING_SIZE)
            if a == b:
                continue
            for x in range(RING_SIZE):
                with self.subTest(x=x, a=a, b=b):
                    self.assertNotEqual(in_half_open(x, a, b), in_half_open(x, b, a))

    def test_distance_wraps(self):
        self.assertEqual(distance(250, 1), 7)
        self.assertEqual(distance(1, 250), 249)


if __name__ == "__main__":
    unittest.main()
