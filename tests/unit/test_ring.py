import pytest
from src.nodes.queue_node import ConsistentRing, hash_key

def test_ring_deterministic():
    ring = ConsistentRing(["a","b","c"], vnodes=10)
    pick1 = ring.pick("foo")
    pick2 = ring.pick("foo")
    assert pick1 == pick2

def test_hash_key_range():
    h = hash_key("x")
    assert isinstance(h, int) and h > 0