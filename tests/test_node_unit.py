"""The skeleton without sockets: nodes call each other's handlers in memory."""

import contextlib
import io
import threading
import time
import unittest

from chord.core.ids import chord_hash
from chord.core.noderef import NodeRef
from chord.core.wire import CallFailed, RemoteError
from chord.node.handlers import dispatch
from chord.node.state import Node
from chord.ring import routing
from chord.ring.maintenance import JoinError, join
from tests.cluster import (REFERENCE_IDS, MemoryRing, expected_owner, expected_predecessor,
                           expected_successor)


def ref(i):
    return NodeRef(i, "127.0.0.1", 7000 + i)


class NodeRefTest(unittest.TestCase):
    def test_equality_and_hash_are_by_id(self):
        self.assertEqual(NodeRef(5, "a", 1), NodeRef(5, "b", 2))
        self.assertEqual(len({NodeRef(5, "a", 1), NodeRef(5, "b", 2)}), 1)

    def test_from_json_rejects_garbage(self):
        for bad in (None, {}, {"id": "1", "host": "h", "port": 1}, {"id": True, "host": "h", "port": 1}):
            with self.assertRaises(ValueError):
                NodeRef.from_json(bad)

    def test_json_round_trip(self):
        self.assertEqual(NodeRef.from_json(ref(41).to_json()).port, 7041)


class NodeSeamsTest(unittest.TestCase):
    def setUp(self):
        self.out = io.StringIO()
        redirect = contextlib.redirect_stdout(self.out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)

    def node(self, remote_call=None):
        return Node(ref(85), dispatch, remote_call=remote_call or self.fail_if_called)

    def fail_if_called(self, *args):
        self.fail("the node opened a connection")

    def test_a_call_to_itself_never_leaves_the_process(self):
        reply = self.node().call(ref(85), {"op": "PING"})
        self.assertEqual(reply["node"]["id"], 85)

    def test_a_local_error_raises_like_a_remote_one(self):
        with self.assertRaises(RemoteError) as caught:
            self.node().call(ref(85), {"op": "LOOKUP_STEP", "id": "x"})
        self.assertEqual(caught.exception.code, "BAD_REQUEST")

    def test_on_call_failed_runs_before_the_exception_propagates(self):
        def refuse(*args):
            raise CallFailed("refused")
        node, seen = self.node(refuse), []
        node.on_call_failed = seen.append
        with self.assertRaises(CallFailed):
            node.call(ref(128), {"op": "PING"})
        self.assertEqual([r.id for r in seen], [128])

    def test_a_remote_error_is_not_a_failed_call(self):
        def answer_error(*args):
            raise RemoteError({"ok": False, "error": "NOT_RESPONSIBLE", "message": ""})
        node, seen = self.node(answer_error), []
        node.on_call_failed = seen.append
        with self.assertRaises(RemoteError):
            node.call(ref(128), {"op": "PING"})
        self.assertEqual(seen, [])

    def test_on_neighbors_changed_fires_only_on_a_real_change(self):
        node, fired = self.node(), []
        node.on_neighbors_changed = lambda: fired.append(1)
        node.set_successors([ref(128)])
        node.set_successors([ref(128)])
        node.set_predecessor(ref(41))
        node.set_predecessor(ref(41))
        self.assertEqual(len(fired), 2)
        self.assertIn("SUCC [85] -> [128]", self.out.getvalue())
        self.assertIn("PRED null -> 41", self.out.getvalue())

    def test_every_registers_tasks_that_receive_the_node(self):
        node, ran = self.node(), []
        node.every(0.05, ran.append)
        threading.Thread(target=node._run, daemon=True).start()
        self.addCleanup(node._stop.set)
        deadline = time.monotonic() + 2
        while not ran and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertIs(ran[0], node)

    def test_the_maintenance_thread_survives_a_failing_task(self):
        node, ran = self.node(), []
        node.every(0.05, lambda n: 1 / 0)
        node.every(0.05, ran.append)
        threading.Thread(target=node._run, daemon=True).start()
        self.addCleanup(node._stop.set)
        with contextlib.redirect_stderr(io.StringIO()):
            time.sleep(0.4)
        self.assertGreaterEqual(len(ran), 2)


class RoutingTest(unittest.TestCase):
    def node(self, me, succ):
        node = Node(ref(me), dispatch)
        node.successors = [ref(succ)]
        return node

    def test_step_is_done_when_the_key_is_in_my_successor_range(self):
        reply = routing.step(self.node(85, 128), 105)
        self.assertEqual((reply["done"], reply["successors"][0]["id"]), (True, 128))

    def test_step_includes_the_successor_end_and_wraps(self):
        self.assertTrue(routing.step(self.node(85, 128), 128)["done"])
        self.assertFalse(routing.step(self.node(85, 128), 85)["done"])
        self.assertTrue(routing.step(self.node(250, 1), 0)["done"])

    def test_step_hands_over_to_the_successor_otherwise(self):
        reply = routing.step(self.node(1, 41), 105)
        self.assertEqual((reply["done"], [c["id"] for c in reply["candidates"]]), (False, [41]))

    def test_a_node_alone_owns_every_key(self):
        node = Node(ref(85), dispatch)
        for key_id in (0, 85, 86, 255):
            self.assertTrue(routing.step(node, key_id)["done"])


class MemoryRingTest(unittest.TestCase):
    def setUp(self):
        self.out = io.StringIO()
        redirect = contextlib.redirect_stdout(self.out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)

    def ring(self, ids=REFERENCE_IDS, rounds=30):
        ring = MemoryRing(ids)
        ring.stabilize(rounds)
        return ring

    def oracle(self, ids):
        pred, succ = expected_predecessor(ids), expected_successor(ids)
        return {x: (pred[x], succ[x]) for x in ids}

    def test_one_node_alone_is_its_own_successor_and_predecessor(self):
        ring = self.ring([85])
        self.assertEqual(ring.links(), {85: (85, 85)})
        node = ring.nodes[85]
        self.assertEqual(node.handle({"op": "PUT", "key": "a", "value": 1})["version"], [1, 85])
        self.assertEqual(node.handle({"op": "GET", "key": "a"})["value"], 1)

    def test_a_second_node_joins_and_each_is_the_others_neighbour(self):
        self.assertEqual(self.ring([85, 250], rounds=4).links(), {85: (250, 250), 250: (85, 85)})

    def test_eight_nodes_converge_to_the_oracle_in_any_join_order(self):
        for ids in (REFERENCE_IDS, sorted(REFERENCE_IDS), sorted(REFERENCE_IDS, reverse=True)):
            self.assertEqual(self.ring(ids).links(), self.oracle(REFERENCE_IDS), ids)

    def test_every_node_resolves_every_key_to_the_oracle_owner(self):
        ring = self.ring()
        for key_id in range(256):
            for node in ring.nodes.values():
                successors, path = routing.find_successor(node, key_id)
                self.assertEqual(successors[0].id, expected_owner(REFERENCE_IDS, key_id), (node.me.id, key_id))
                self.assertEqual(path[0], node.me.id)

    def test_lookup_of_kw_curiosity_names_node_128_from_every_node(self):
        ring = self.ring()
        self.assertEqual(chord_hash("kw:curiosity"), 105)
        for node in ring.nodes.values():
            self.assertEqual(routing.find_successor(node, 105)[0][0].id, 128)

    def test_with_one_successor_the_lookup_walks_the_ring(self):
        ring = self.ring()
        for node in ring.nodes.values():
            node.successors = node.successors[:1]
        self.assertEqual(routing.find_successor(ring.nodes[1], 105)[1], [1, 41, 85])
        self.assertEqual(routing.find_successor(ring.nodes[1], 240)[1], [1, 41, 85, 128, 178, 191, 233])

    def test_a_lookup_whose_only_candidate_is_dead_fails_and_the_next_one_goes_through(self):
        ring = self.ring()
        ring.crash(128)  # from 85, the only node known before 150 is 128
        with self.assertRaises(routing.Unavailable):
            routing.find_successor(ring.nodes[85], 150)
        reply = ring.nodes[85].handle({"op": "FIND_SUCCESSOR", "id": 150})  # 128 is suspected now
        self.assertEqual(reply["successors"][0]["id"], 178)

    def test_put_get_and_ownership(self):
        ring = self.ring()
        reply = ring.nodes[128].handle({"op": "PUT", "key": "kw:curiosity", "value": ["a"]})
        self.assertEqual((reply["version"], reply["replicas"]), ([1, 128], 3))  # 128, 178 and 191
        got = ring.nodes[128].handle({"op": "GET", "key": "kw:curiosity"})
        self.assertEqual((got["found"], got["value"], got["owner"]), (True, ["a"], True))
        wrong = ring.nodes[178].handle({"op": "PUT", "key": "kw:curiosity", "value": 1})
        self.assertEqual((wrong["error"], wrong["predecessor"]["id"]), ("NOT_RESPONSIBLE", 128))
        copy = ring.nodes[178].handle({"op": "GET", "key": "kw:curiosity"})
        self.assertEqual((copy["found"], copy["owner"]), (True, False))
        self.assertFalse(ring.nodes[233].handle({"op": "GET", "key": "kw:curiosity"})["found"])

    def test_add_is_idempotent_and_versions_count_writes(self):
        node = self.ring().nodes[128]
        add = lambda m: node.handle({"op": "ADD", "key": "kw:curiosity", "member": m})
        self.assertEqual([add("d1")["added"], add("d2")["added"], add("d1")["added"]], [True, True, False])
        got = node.handle({"op": "GET", "key": "kw:curiosity"})
        self.assertEqual((got["value"], got["version"]), (["d1", "d2"], [2, 128]))

    def test_errors(self):
        node = self.ring().nodes[128]
        node.handle({"op": "PUT", "key": "kw:curiosity", "value": "text"})
        for request, code in [
            ({"op": "ADD", "key": "kw:curiosity", "member": 1}, "TYPE_MISMATCH"),
            ({"op": "PUT", "key": "kw:curiosity", "value": "x" * 70000}, "TOO_LARGE"),
            ({"op": "LOOKUP_STEP", "id": "x"}, "BAD_REQUEST"),
            ({"op": "LOOKUP_STEP", "id": 256}, "BAD_REQUEST"),
            ({"op": "PUT", "key": "k"}, "BAD_REQUEST"),
            ({"op": "NOTIFY", "node": 3}, "BAD_REQUEST"),
            ({"op": "REPLICATE", "items": "no"}, "BAD_REQUEST"),
            ({"op": "REPLICATE", "items": [{"key": "k"}]}, "BAD_REQUEST"),
            ({"op": "NOPE"}, "UNKNOWN_OP"),
        ]:
            self.assertEqual(node.handle(request).get("error"), code, request)

    def test_replicate_is_a_merge_by_version(self):
        node = self.ring().nodes[178]
        item = lambda v: {"key": "kw:curiosity", "value": v, "version": [2, 128]}
        self.assertEqual(node.handle({"op": "REPLICATE", "items": [item("new")]})["accepted"], 1)
        self.assertEqual(node.handle({"op": "REPLICATE", "items": [item("same")]})["accepted"], 0)
        self.assertEqual(node.handle({"op": "REPLICATE", "items": [
            {"key": "kw:curiosity", "value": "old", "version": [1, 128]}]})["accepted"], 0)
        self.assertEqual(node.handle({"op": "GET", "key": "kw:curiosity"})["value"], "new")
        self.assertEqual(node.handle({"op": "STATE"})["items"], {"primary": 0, "replica": 1})

    def test_notify_accepts_only_a_closer_predecessor(self):
        node = self.ring().nodes[128]  # predecessor is 85
        self.assertFalse(node.handle({"op": "NOTIFY", "node": ref(41).to_json()})["accepted"])
        self.assertTrue(node.handle({"op": "NOTIFY", "node": ref(100).to_json()})["accepted"])
        self.assertEqual(node.predecessor.id, 100)

    def test_state_reports_the_whole_state(self):
        reply = self.ring().nodes[128].handle({"op": "STATE"})
        self.assertEqual((reply["predecessor"]["id"], [s["id"] for s in reply["successors"]]), (85, [178, 191, 233]))
        self.assertEqual(len(reply["fingers"]), 8)
        self.assertNotIn("keys", reply)

    def test_join_detects_an_id_collision(self):
        ring = self.ring()
        intruder = Node(NodeRef(85, "127.0.0.1", 9999), dispatch, remote_call=ring.call)
        first = ring.nodes[250].me
        with self.assertRaises(JoinError) as caught:
            join(intruder, first.host, first.port)
        self.assertEqual(caught.exception.status, 2)
        self.assertIn("taken", str(caught.exception))

    def test_join_of_a_restarted_node_says_try_again(self):
        ring = self.ring()
        old = ring.nodes[85].me
        again = Node(NodeRef(85, old.host, old.port), dispatch, remote_call=ring.call)
        first = ring.nodes[250].me
        with self.assertRaises(JoinError) as caught:
            join(again, first.host, first.port)
        self.assertIn("try again", str(caught.exception))

    def test_join_refuses_another_protocol(self):
        ring = self.ring()
        ring.nodes[250].handle = lambda r: {"ok": True, "node": ring.nodes[250].me.to_json(), "m": 160, "version": 1}
        newcomer = Node(ref(5), dispatch, remote_call=ring.call)
        with self.assertRaises(JoinError) as caught:
            join(newcomer, ring.nodes[250].me.host, ring.nodes[250].me.port)
        self.assertEqual(caught.exception.status, 2)

    def test_stabilize_skips_a_dead_successor(self):
        ring = self.ring()
        ring.crash(128)
        ring.stabilize()
        self.assertEqual([s.id for s in ring.nodes[85].successors], [178, 191, 233])


if __name__ == "__main__":
    unittest.main()
