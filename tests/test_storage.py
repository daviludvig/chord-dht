import random
import threading
import unittest

from chord.core.constants import MAX_VALUE_BYTES
from chord.core.ids import in_half_open
from chord.data.storage import Item, Store, TooLarge, TypeMismatch


class Merge(unittest.TestCase):
    def test_higher_version_wins(self):
        store = Store()
        self.assertTrue(store.merge(Item("k", "old", (1, 128))))
        self.assertTrue(store.merge(Item("k", "new", (2, 128))))
        self.assertFalse(store.merge(Item("k", "old", (1, 128))))
        self.assertFalse(store.merge(Item("k", "new", (2, 128))))
        self.assertEqual(store.get("k").value, "new")

    def test_writer_id_breaks_a_tie(self):
        store = Store()
        store.merge(Item("k", "from 178", (6, 178)))
        self.assertFalse(store.merge(Item("k", "from 128", (6, 128))))
        self.assertTrue(store.merge(Item("k", "from 191", (6, 191))))
        self.assertEqual(store.get("k").value, "from 191")

    def test_any_order_and_duplicates_converge(self):
        rng = random.Random(5418)
        for _ in range(1000):
            versions = {(rng.randrange(20), rng.choice([41, 128, 178])) for _ in range(10)}
            items = [Item("k", f"written at {v}", v) for v in versions]
            highest = max(items, key=lambda item: item.version)
            delivered = items + rng.choices(items, k=10)
            rng.shuffle(delivered)
            store = Store()
            for item in delivered:
                store.merge(item)
            self.assertEqual(store.get("k"), highest)


class Json(unittest.TestCase):
    def test_round_trip(self):
        item = Item("kw:curiosity", ["p77"], (5, 128))
        wire = item.to_json()
        self.assertEqual(wire["version"], [5, 128])
        back = Item.from_json(wire)
        self.assertEqual(back, item)
        self.assertLess((4, 200), back.version)

class WritePut(unittest.TestCase):
    def test_first_write_starts_at_one(self):
        self.assertEqual(Store().write_put("k", "a", 128).version, (1, 128))

    def test_continues_the_counter_of_another_writer(self):
        store = Store()
        store.merge(Item("k", "a", (6, 128)))
        self.assertEqual(store.write_put("k", "b", 178).version, (7, 178))

    def test_size_limit(self):
        store = Store()
        store.write_put("k", "x" * (MAX_VALUE_BYTES - 2), 128)
        with self.assertRaises(TooLarge):
            store.write_put("k", "x" * (MAX_VALUE_BYTES - 1), 128)
        self.assertEqual(store.get("k").version, (1, 128))


class WriteAdd(unittest.TestCase):
    def test_missing_key(self):
        item, added = Store().write_add("k", "p77", 128)
        self.assertEqual((item.value, item.version, added), (["p77"], (1, 128), True))

    def test_new_member_appends(self):
        store = Store()
        store.write_add("k", "p77", 128)
        item, added = store.write_add("k", "p80", 128)
        self.assertEqual((item.value, item.version, added), (["p77", "p80"], (2, 128), True))

    def test_member_present_changes_nothing(self):
        store = Store()
        store.write_add("k", "p77", 128)
        item, added = store.write_add("k", "p77", 178)
        self.assertEqual((item.value, item.version, added), (["p77"], (1, 128), False))

    def test_old_item_is_not_modified(self):
        store = Store()
        first, _ = store.write_add("k", "p77", 128)
        store.write_add("k", "p80", 128)
        self.assertEqual(first.value, ["p77"])

    def test_non_list_value(self):
        store = Store()
        store.write_put("k", "text", 128)
        with self.assertRaises(TypeMismatch):
            store.write_add("k", "p77", 128)

    def test_result_over_the_limit(self):
        store = Store()
        store.write_put("k", ["x" * (MAX_VALUE_BYTES - 4)], 128)
        with self.assertRaises(TooLarge):
            store.write_add("k", "y", 128)
        self.assertEqual(store.get("k").version, (1, 128))

    def test_concurrent_adds_lose_nothing(self):
        store = Store()

        def add_many(start):
            for member in range(start, start + 500):
                store.write_add("k", member, 128)

        threads = [threading.Thread(target=add_many, args=(i * 500,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        item = store.get("k")
        self.assertEqual(len(item.value), 4000)
        self.assertEqual(item.version, (4000, 128))

class Selection(unittest.TestCase):
    def setUp(self):
        self.store = Store()
        # ids: light 251, ice 5, geneva 250, science 43
        for key in ["kw:light", "kw:ice", "kw:geneva", "kw:science"]:
            self.store.write_put(key, [], 128)

    def test_items_where_wraps_past_zero(self):
        items = self.store.items_where(lambda k: in_half_open(k, 250, 41))
        self.assertEqual({item.key for item in items}, {"kw:light", "kw:ice"})

    def test_counts(self):
        counts = self.store.counts(lambda k: in_half_open(k, 250, 41))
        self.assertEqual(counts, (2, 2))

    def test_callback_may_use_the_store(self):
        items = self.store.items_where(lambda k: self.store.get("kw:ice") is not None)
        self.assertEqual(len(items), 4)


if __name__ == "__main__":
    unittest.main()
