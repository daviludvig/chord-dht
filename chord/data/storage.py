"""Local item store: versioned items and last-writer-wins merge."""

import json
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from chord.core.constants import MAX_VALUE_BYTES
from chord.core.ids import chord_hash

Version = tuple[int, int]


class TypeMismatch(Exception):
    """ADD on a key whose value is not a list."""


class TooLarge(Exception):
    """The value is over MAX_VALUE_BYTES."""


@dataclass(frozen=True)
class Item:
    key: str
    value: Any
    version: Version

    def to_json(self) -> dict:
        return {"key": self.key, "value": self.value, "version": list(self.version)}

    @staticmethod
    def from_json(d: dict) -> "Item":
        counter, writer_id = d["version"]
        return Item(d["key"], d["value"], (counter, writer_id))


def _check_size(value: Any) -> None:
    size = len(json.dumps(value, separators=(",", ":")).encode("utf-8"))
    if size > MAX_VALUE_BYTES:
        raise TooLarge(f"{size} bytes, limit {MAX_VALUE_BYTES}")


class Store:
    def __init__(self):
        self._lock = threading.Lock()
        self._items: dict[str, Item] = {}

    def get(self, key: str) -> Item | None:
        with self._lock:
            return self._items.get(key)

    def merge(self, item: Item) -> bool:
        with self._lock:
            current = self._items.get(item.key)
            if current is None or item.version > current.version:
                self._items[item.key] = item
                return True
            return False

    def write_put(self, key: str, value: Any, writer_id: int) -> Item:
        _check_size(value)
        with self._lock:
            return self._write(key, value, writer_id)

    def _write(self, key: str, value: Any, writer_id: int) -> Item:
        """Caller holds the lock."""
        current = self._items.get(key)  # do not call get() because it would require the lock again
        counter = current.version[0] + 1 if current else 1
        item = Item(key, value, (counter, writer_id))
        self._items[key] = item  # do not call merge() because it would require the lock again
        return item

    def write_add(self, key: str, member: Any, writer_id: int) -> tuple[Item, bool]:
        with self._lock:
            current = self._items.get(key)  # do not call get() because it would require the lock again
            members = current.value if current else []
            if not isinstance(members, list):
                raise TypeMismatch(f"{key} is not a list")
            if member in members:
                return current, False
            value = members + [member]
            _check_size(value)
            return self._write(key, value, writer_id), True

    def items_where(self, key_id_matches: Callable[[int], bool]) -> list[Item]:
        return [item for item in self._snapshot() if key_id_matches(chord_hash(item.key))]

    def counts(self, is_primary: Callable[[int], bool]) -> tuple[int, int]:
        items = self._snapshot()
        primary = sum(1 for item in items if is_primary(chord_hash(item.key)))
        return primary, len(items) - primary

    def _snapshot(self) -> list[Item]:
        with self._lock:
            return list(self._items.values())


