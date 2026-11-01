"""Identifier space: hashing and circular intervals"""

import hashlib

from chord.core.constants import RING_SIZE


def chord_hash(text: str) -> int:
    digest = hashlib.sha1(text.encode("utf-8")).digest()
    return int.from_bytes(digest, "big") % RING_SIZE


def node_id(host: str, port: int) -> int:
    return chord_hash(f"{host}:{port}")


def in_open(x: int, a: int, b: int) -> bool:
    """x in (a, b), clockwise."""
    if a < b:
        return a < x < b
    if a > b:
        return x > a or x < b
    return x != a


def in_half_open(x: int, a: int, b: int) -> bool:
    """x in (a, b], clockwise."""
    if a == b:
        return True
    return in_open(x, a, b) or x == b


def distance(a: int, b: int) -> int:
    """Clockwise distance from a to b."""
    return (b - a) % RING_SIZE
