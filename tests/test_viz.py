"""The ring visualizer: the picture of the ring, the key marks, the page and its endpoint."""

import json
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from urllib.request import urlopen

from chord.core.constants import DEFAULT_HOST
from tests.cluster import REFERENCE_IDS, Cluster, free_ports
from tools import viz


class KeyInfo(unittest.TestCase):
    def test_owner_and_replicas_follow_the_live_nodes(self):
        self.assertEqual(viz.key_info("kw:curiosity", REFERENCE_IDS)["replicas"], [128, 178, 191])
        without_128 = [i for i in REFERENCE_IDS if i != 128]
        info = viz.key_info("kw:curiosity", without_128)
        self.assertEqual((info["id"], info["owner"], info["replicas"]), (105, 178, [178, 191, 233]))

    def test_wraps_past_the_highest_id(self):
        self.assertEqual(viz.key_info("kw:dead", REFERENCE_IDS)["owner"], 250)
        self.assertEqual(viz.key_info("kw:dead", [1, 41])["owner"], 1)

    def test_no_live_node(self):
        self.assertIsNone(viz.key_info("k", [])["owner"])


class WithoutARing(unittest.TestCase):
    def test_nobody_answers(self):
        port = free_ports(1)[0]
        t = time.monotonic()
        snap = viz.snapshot((DEFAULT_HOST, port), [port, free_ports(1)[0]], "kw:curiosity")
        self.assertLess(time.monotonic() - t, 2)
        self.assertEqual(snap["error"], "no node answers STATE")
        self.assertFalse(snap["walk"]["complete"])
        self.assertTrue(all(not n["alive"] for n in snap["nodes"]))


class OnTheReferenceRing(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster(self).start()
        self.cluster.wait_converged(15)
        self.ports = list(self.cluster.ports.values())

    def snap(self, via=250, key=None):
        return viz.snapshot((DEFAULT_HOST, self.cluster.ports[via]), self.ports, key)

    def test_a_ring_that_works_then_a_crash_then_the_page(self):
        snap = self.snap(key="kw:curiosity")
        succ = {n["id"]: n["successor"] for n in snap["nodes"]}
        self.assertEqual(succ, {1: 41, 41: 85, 85: 128, 128: 178, 178: 191, 191: 233, 233: 250, 250: 1})
        self.assertTrue(snap["walk"]["complete"])
        self.assertEqual(snap["key"]["replicas"], [128, 178, 191])

        server = ThreadingHTTPServer((DEFAULT_HOST, 0), viz.make_handler((DEFAULT_HOST, self.cluster.ports[250])))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base = f"http://{DEFAULT_HOST}:{server.server_address[1]}"
        self.assertIn("<svg", urlopen(base + "/").read().decode())
        self.assertEqual(json.load(urlopen(base + "/ring.json?key=kw:fire"))["key"]["owner"], 178)

        self.cluster.kill(128)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:  # the ring repairs within a few rounds
            snap = self.snap(via=250, key="kw:curiosity")
            succ = {n["id"]: n.get("successor") for n in snap["nodes"]}
            if succ.get(85) == 178 and snap["walk"]["complete"]:
                break
            time.sleep(0.3)
        dead = [n["id"] for n in snap["nodes"] if not n["alive"]]
        self.assertEqual(dead, [128])
        self.assertEqual(succ[85], 178)
        self.assertEqual(snap["key"]["replicas"], [178, 191, 233])

    def test_a_dead_bootstrap_does_not_hide_the_ring(self):
        self.cluster.kill(41)
        snap = self.snap(via=41)
        self.assertEqual([n["id"] for n in snap["nodes"] if not n["alive"]], [41])
        self.assertGreaterEqual(sum(n["alive"] for n in snap["nodes"]), 6)


if __name__ == "__main__":
    unittest.main()
