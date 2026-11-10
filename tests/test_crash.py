"""Crash tolerance: successor lists, suspicion, check_predecessor and lookup fallback."""

import contextlib
import io
import os
import signal
import sys
import time
import unittest

from chord.core.ids import chord_hash
from chord.core.noderef import NodeRef
from chord.core.wire import CallFailed
from chord.ring import routing
from chord.node.handlers import dispatch
from chord.node.state import Node
from chord.ring.maintenance import JoinError, check_predecessor, join
from tests.cluster import (REFERENCE_IDS, Cluster, MemoryRing, expected_predecessor,
                           expected_successor_list)


class InMemory(unittest.TestCase):
    def setUp(self):
        self.out = io.StringIO()
        redirect = contextlib.redirect_stdout(self.out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)
        self.ring = MemoryRing(REFERENCE_IDS)
        self.ring.tick(30)

    def node(self, node_id):
        return self.ring.nodes[node_id]

    def assert_repaired(self):
        live = list(self.ring.nodes)
        self.assertEqual(self.ring.successor_lists(), expected_successor_list(live))
        preds = {x: node.snapshot()[0].id for x, node in self.ring.nodes.items()}
        self.assertEqual(preds, expected_predecessor(live))

    def test_stabilize_builds_successor_lists_of_r(self):
        self.assert_repaired()
        self.assertEqual(self.ring.successor_lists()[85], [128, 178, 191])

    def test_a_joining_node_has_r_successors_before_its_first_stabilize(self):
        self.assertEqual([s.id for s in self.ring.add(100).successors], [128, 178, 191])

    def test_suspicion_drops_every_reference_and_logs_fail_once(self):
        self.ring.fix_fingers()
        node, dead = self.node(178), self.node(128).me  # 128 is 178's predecessor
        node.on_call_failed(dead)
        node.on_call_failed(dead)
        self.assertIsNone(node.predecessor)
        self.assertNotIn(dead, node.successors)
        self.assertNotIn(dead, node.fingers)
        self.assertEqual(self.out.getvalue().count("n178 FAIL 128"), 1)

    def test_a_suspected_whole_list_falls_back_to_a_finger(self):
        self.ring.fix_fingers()  # node 85's fingers: 128 six times, 178, 233
        node = self.node(85)
        for x in (128, 178, 191):
            node.on_call_failed(self.node(x).me)
        self.assertEqual([s.id for s in node.successors], [233])

    def test_with_no_finger_left_a_node_is_alone(self):
        node = self.node(85)  # no fingers: fix_fingers never ran
        for x in (128, 178, 191):
            node.on_call_failed(self.node(x).me)
        self.assertEqual(node.successors, [node.me])

    def test_check_predecessor_clears_only_a_dead_predecessor(self):
        check_predecessor(self.node(178))
        self.assertEqual(self.node(178).predecessor.id, 128)
        self.ring.crash(128)
        check_predecessor(self.node(178))
        self.assertIsNone(self.node(178).predecessor)
        self.assertIn("n178 PRED 128 -> null", self.out.getvalue())

    def test_the_ring_repairs_after_128_crashes(self):
        self.ring.crash(128)
        self.ring.tick(3)
        self.assert_repaired()
        self.assertEqual(self.ring.successor_lists()[85], [178, 191, 233])
        self.assertEqual(self.node(178).predecessor.id, 85)
        for line in ("n85 FAIL 128", "n85 SUCC", "n178 PRED 128 -> null", "n178 PRED null -> 85"):
            self.assertIn(line, self.out.getvalue())

    def test_the_ring_repairs_after_two_crashes_at_once(self):
        self.ring.crash(128)
        self.ring.crash(178)
        self.ring.tick(5)
        self.assert_repaired()

    def test_three_consecutive_crashes_repair_through_a_finger_and_lose_their_keys(self):
        self.node(128).handle({"op": "PUT", "key": "kw:curiosity", "value": ["p77"]})
        self.ring.fix_fingers()
        for x in (128, 178, 191):  # the whole replica set of kw:curiosity
            self.ring.crash(x)
        self.ring.tick(5)
        self.assert_repaired()
        self.assertFalse(any(node.store.get("kw:curiosity") for node in self.ring.nodes.values()))

    def test_a_lookup_falls_back_past_a_dead_candidate(self):
        self.ring.fix_fingers()
        self.ring.crash(178)  # node 1's best candidate for 240
        successors, path = routing.find_successor(self.node(1), chord_hash("kw:dead"))
        self.assertEqual((successors[0].id, path), (250, [1, 128, 233]))

    def test_after_the_repair_every_lookup_of_105_names_178(self):
        self.ring.fix_fingers()
        self.ring.crash(128)
        self.ring.tick(3)
        for x, node in self.ring.nodes.items():
            self.assertEqual(routing.find_successor(node, 105)[0][0].id, 178, x)

    def test_a_restarted_node_is_told_to_wait_while_its_successor_still_lists_it(self):
        old = self.node(128).me
        self.ring.crash(128)
        self.node(85).on_call_failed(old)  # lookups skip 128, but 178 still has it as predecessor
        restarted = Node(old, dispatch, remote_call=self.ring.call)
        with self.assertRaises(JoinError) as caught:
            join(restarted, self.node(250).me.host, self.node(250).me.port)
        self.assertEqual(caught.exception.status, 2)
        self.assertIn("try again", str(caught.exception))
        check_predecessor(self.node(178))  # 178 notices: now the same command joins
        self.assertEqual(join(restarted, self.node(250).me.host, self.node(250).me.port)[0].id, 178)

    def test_a_node_suspected_by_mistake_comes_back(self):
        self.node(85).on_call_failed(self.node(128).me)  # 128 is alive, only slow
        self.ring.tick(4)  # the corrected list travels back one predecessor per round
        self.assert_repaired()


class RealProcesses(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster(self).start()
        self.cluster.wait_converged(15)

    def wait_for(self, what, timeout):
        """Seconds until what() is true; fails the test after `timeout`."""
        started = time.monotonic()
        while time.monotonic() - started < timeout:
            try:
                if what():
                    return time.monotonic() - started
            except CallFailed:
                pass
            time.sleep(0.1)
        self.fail(f"not within {timeout}s{self.cluster.logs()}")

    def holders(self, key):
        return {x for x in self.cluster.ids if self.cluster.procs[x].poll() is None
                and any(k["key"] == key for k in self.cluster.state(x, keys=True)["keys"])}

    def test_killing_128_repairs_the_ring_and_restores_three_copies(self):
        self.assertEqual(self.cluster.client().put("kw:curiosity", ["p77"])["replicas"], 3)
        self.assertEqual(self.holders("kw:curiosity"), {128, 178, 191})
        self.cluster.kill(128)
        took = self.wait_for(lambda: [s["id"] for s in self.cluster.state(85)["successors"]] == [178, 191, 233]
                             and (self.cluster.state(178)["predecessor"] or {}).get("id") == 85, 3)
        print(f"\n  ring repaired {took:.1f}s after 128 was killed", file=sys.stderr)
        self.wait_for(lambda: self.holders("kw:curiosity") == {178, 191, 233}, 5)
        client = self.cluster.client(250)
        for _ in range(20):
            self.assertEqual(client.lookup("kw:curiosity")[0][0].id, 178)

    @unittest.skipUnless(hasattr(signal, "SIGSTOP"), "needs SIGSTOP")
    def test_a_paused_node_is_suspected_and_comes_back(self):
        pid = self.cluster.procs[178].pid
        os.kill(pid, signal.SIGSTOP)
        time.sleep(2)
        os.kill(pid, signal.SIGCONT)
        self.cluster.wait_converged(10)
        self.assertIn("FAIL 178", self.cluster.logs())

    def test_a_restarted_node_joins_with_its_id_and_gets_its_keys_back(self):
        self.cluster.client().put("kw:curiosity", ["p77"])
        self.cluster.kill(128)
        for attempt in range(4):  # at once: either it joins or it says to try again
            try:
                self.cluster.spawn(128, 250)
                break
            except RuntimeError as exc:
                self.assertEqual(self.cluster.procs[128].returncode, 2)
                self.assertIn("try again", str(exc))
                time.sleep(2)
        self.cluster.wait_converged(10)
        self.wait_for(lambda: 128 in self.holders("kw:curiosity"), 5)


if __name__ == "__main__":
    unittest.main()
