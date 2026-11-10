"""Replication without sockets: the write path, the push after a crash, the handoff on join."""

import contextlib
import io
import threading
import unittest

from chord.core.constants import REPLICATE_BATCH, SUCCESSOR_LIST_LEN
from chord.core.ids import chord_hash, in_half_open
from chord.data import replication
from chord.ring import routing
from tests.cluster import REFERENCE_IDS, MemoryRing, expected_successor


def full_successor_lists(ring):
    """The successor lists of r entries that #7 builds; until then a node knows only one."""
    succ = expected_successor(list(ring.nodes))
    for node_id, node in ring.nodes.items():
        chain, x = [], node_id
        for _ in range(SUCCESSOR_LIST_LEN):
            x = succ[x]
            chain.append(ring.nodes[x].me)
        node.set_successors(chain, quiet=True)


class Replication(unittest.TestCase):
    def setUp(self):
        self.out = io.StringIO()
        redirect = contextlib.redirect_stdout(self.out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)
        self.ring = MemoryRing(REFERENCE_IDS)
        self.ring.stabilize(30)
        full_successor_lists(self.ring)
        self.ring.run_pending()

    def node(self, node_id):
        return self.ring.nodes[node_id]

    def holders(self, key):
        return sorted(x for x, node in self.ring.nodes.items() if node.store.get(key))

    def put(self, owner, key, value):
        return self.node(owner).handle({"op": "PUT", "key": key, "value": value})

    def test_a_write_reaches_r_nodes_before_the_reply(self):
        reply = self.put(128, "kw:curiosity", ["p77"])
        self.assertEqual(reply["replicas"], 3)
        self.assertEqual(self.holders("kw:curiosity"), [128, 178, 191])
        versions = {self.node(x).store.get("kw:curiosity").version for x in (128, 178, 191)}
        self.assertEqual(versions, {(1, 128)})

    def test_a_node_alone_has_no_replicas(self):
        alone = MemoryRing([128]).nodes[128]
        reply = alone.handle({"op": "PUT", "key": "kw:curiosity", "value": ["p77"]})
        self.assertEqual(reply["replicas"], 1)

    def test_a_dead_replica_lowers_the_count_but_the_write_succeeds(self):
        self.ring.crash(191)
        reply = self.put(128, "kw:curiosity", ["p77"])
        self.assertEqual((reply["ok"], reply["replicas"]), (True, 2))

    def test_an_add_already_present_still_reaches_the_replicas(self):
        self.node(128).store.write_add("kw:curiosity", "p77", 128)  # as if replication had failed
        reply = self.node(128).handle({"op": "ADD", "key": "kw:curiosity", "member": "p77"})
        self.assertEqual((reply["added"], reply["replicas"]), (False, 3))
        self.assertEqual(self.holders("kw:curiosity"), [128, 178, 191])

    def test_the_push_restores_r_copies_after_the_owner_crashes(self):
        self.put(128, "kw:curiosity", ["p77"])
        self.ring.crash(128)
        # what #7 does: 85 skips the dead successor, 178 drops the dead predecessor
        self.node(85).set_successors([self.node(x).me for x in (178, 191, 233)])
        self.node(178).set_predecessor(None)
        replication.push_primary(self.node(178))
        self.assertEqual(self.holders("kw:curiosity"), [178, 191])  # no range, no push
        self.node(178).handle({"op": "NOTIFY", "node": self.node(85).me.to_json()})
        self.ring.run_pending()
        self.assertEqual(self.holders("kw:curiosity"), [178, 191, 233])
        self.assertIn("REPL push 1 items -> 191, 233", self.out.getvalue())

    def test_a_push_that_changes_nothing_logs_nothing(self):
        self.put(128, "kw:curiosity", ["p77"])
        before = self.out.getvalue()
        replication.push_primary(self.node(128))
        self.assertEqual(self.out.getvalue(), before)

    def test_a_push_goes_in_batches(self):
        node = self.node(128)
        keys = [k for k in (f"key-{i}" for i in range(3000)) if in_half_open(chord_hash(k), 85, 128)][:300]
        for key in keys:
            node.store.write_put(key, 1, 128)
        sent = []
        real_call = self.ring.call
        def spy(host, port, request, timeout):
            if request["op"] == "REPLICATE":
                sent.append((port, len(request["items"])))
            return real_call(host, port, request, timeout)
        node._remote_call = spy
        replication.push_primary(node)
        self.assertEqual(len(sent), 2 * 3)  # two replicas, ceil(300 / 128) batches each
        self.assertTrue(all(size <= REPLICATE_BATCH for _, size in sent))
        self.assertEqual(self.node(191).store.counts(lambda k: False), (0, 300))

    def test_a_new_node_gets_its_keys_by_handoff(self):
        for key in ("kw:night", "kw:life", "kw:horror"):  # ids 95, 98, 118: all on 128
            self.put(128, key, ["p77"])
        self.ring.add(100)
        for _ in range(10):
            self.ring.stabilize()
            self.ring.run_pending()
        self.assertTrue(self.node(100).handle({"op": "GET", "key": "kw:night"})["owner"])
        self.assertEqual(self.holders("kw:life"), [100, 128, 178, 191])
        self.assertIsNone(self.node(100).store.get("kw:horror"))
        owner = routing.find_successor(self.node(1), chord_hash("kw:night"))[0][0]
        self.assertEqual(owner.id, 100)
        self.assertIn("HANDOFF 2 items -> 100", self.out.getvalue())

    def test_concurrent_adds_lose_nothing_on_any_replica(self):
        def add_many(client):
            for i in range(50):
                self.node(128).handle({"op": "ADD", "key": "kw:curiosity", "member": f"c{client}-{i}"})
        threads = [threading.Thread(target=add_many, args=(c,)) for c in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        items = [self.node(x).store.get("kw:curiosity") for x in (128, 178, 191)]
        self.assertEqual(len(items[0].value), 200)
        self.assertEqual({(len(i.value), i.version) for i in items}, {(200, (200, 128))})


if __name__ == "__main__":
    unittest.main()
