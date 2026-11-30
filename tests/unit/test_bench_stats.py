from __future__ import annotations

import pytest

from bench.common import summarize
from bench.experiments.cache import zipf_keys


def test_summarize_reports_median_and_percentiles() -> None:
    s = summarize([1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
    assert s["median"] == 5.5
    assert s["min"] == 1
    assert s["max"] == 10
    assert s["p95"] == pytest.approx(10, abs=1)


def test_summarize_rejects_a_single_sample() -> None:
    with pytest.raises(ValueError):
        summarize([1.0])


def test_summarize_reports_spread() -> None:
    assert summarize([1.0, 1.0, 1.0])["stdev"] == 0.0
    assert summarize([1.0, 5.0])["stdev"] > 0.0


def test_zipf_keys_are_skewed_towards_the_head() -> None:
    keys = zipf_keys(2000, 20, seed=1)
    assert keys.count("key-0") > keys.count("key-19") * 3


def test_zipf_keys_are_reproducible_for_a_seed() -> None:
    assert zipf_keys(50, 10, seed=7) == zipf_keys(50, 10, seed=7)
