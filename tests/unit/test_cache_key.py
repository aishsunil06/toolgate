from __future__ import annotations

from toolgate.cache import cache_key


def test_key_is_order_independent() -> None:
    assert cache_key("t", {"a": 1, "b": 2}) == cache_key("t", {"b": 2, "a": 1})


def test_key_separates_tools() -> None:
    assert cache_key("a", {"x": 1}) != cache_key("b", {"x": 1})


def test_key_normalizes_numeric_forms() -> None:
    assert cache_key("t", {"n": 1}) == cache_key("t", {"n": 1.0})


def test_key_distinguishes_nesting() -> None:
    assert cache_key("t", {"a": {"b": 1}}) != cache_key("t", {"a.b": 1})


def test_key_is_stable_across_calls() -> None:
    assert cache_key("t", {"a": [1, 2, 3]}) == cache_key("t", {"a": [1, 2, 3]})


def test_key_respects_list_order() -> None:
    assert cache_key("t", {"a": [1, 2]}) != cache_key("t", {"a": [2, 1]})
