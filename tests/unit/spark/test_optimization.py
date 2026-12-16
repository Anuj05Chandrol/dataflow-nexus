"""Unit tests for performance benchmark utilities."""

import pytest

from processing.spark.optimization.benchmarks import (
    assert_equivalent,
    calculate_speedup,
    classify_speedup,
    compare_queries,
    summarize_timings,
)


def test_median_timing():
    result = summarize_timings([3.0, 1.0, 2.0])

    assert result["median_seconds"] == 2.0


def test_timing_count():
    assert summarize_timings([1.0, 2.0])["runs"] == 2


def test_minimum_timing():
    assert summarize_timings([3.0, 1.0])["minimum_seconds"] == 1.0


def test_maximum_timing():
    assert summarize_timings([3.0, 1.0])["maximum_seconds"] == 3.0


def test_empty_timings():
    with pytest.raises(ValueError):
        summarize_timings([])


@pytest.mark.parametrize(
    "value",
    [0, -1, float("inf"), float("nan")],
)
def test_invalid_timing(value):
    with pytest.raises(ValueError):
        summarize_timings([value])


@pytest.mark.parametrize(
    "baseline,candidate,expected",
    [
        (10, 5, 2.0),
        (10, 10, 1.0),
        (5, 10, 0.5),
        (20, 5, 4.0),
    ],
)
def test_speedup(baseline, candidate, expected):
    assert (
        calculate_speedup(
            baseline,
            candidate,
        )["speedup"]
        == expected
    )


def test_time_reduction():
    assert calculate_speedup(10, 5)["time_reduction_percent"] == 50.0


def test_negative_time_reduction():
    assert calculate_speedup(5, 10)["time_reduction_percent"] == -100.0


def test_faster_candidate():
    assert calculate_speedup(10, 5)["faster"]


def test_slower_candidate():
    assert not calculate_speedup(5, 10)["faster"]


@pytest.mark.parametrize(
    "baseline,candidate",
    [
        (0, 1),
        (1, 0),
        (-1, 1),
        (1, -1),
        (float("inf"), 1),
        (1, float("nan")),
    ],
)
def test_invalid_speedup_inputs(baseline, candidate):
    with pytest.raises(ValueError):
        calculate_speedup(baseline, candidate)


def test_equivalent_results():
    assert_equivalent([1, 2], [1, 2])


def test_different_results():
    with pytest.raises(RuntimeError):
        assert_equivalent([1, 2], [1, 3])


def test_compare_queries():
    baseline = {
        "result": [100],
        "median_seconds": 2.0,
    }

    candidate = {
        "result": [100],
        "median_seconds": 1.0,
    }

    result = compare_queries(baseline, candidate)

    assert result["result_verified"]
    assert result["speedup"] == 2.0


def test_compare_queries_mismatch():
    baseline = {
        "result": [100],
        "median_seconds": 2.0,
    }

    candidate = {
        "result": [99],
        "median_seconds": 1.0,
    }

    with pytest.raises(RuntimeError):
        compare_queries(baseline, candidate)


@pytest.mark.parametrize(
    "speedup,expected",
    [
        (2.0, "improved"),
        (1.05, "improved"),
        (1.0, "approximately_equal"),
        (1.02, "approximately_equal"),
        (0.98, "approximately_equal"),
        (0.95, "regressed"),
        (0.5, "regressed"),
    ],
)
def test_speedup_classification(speedup, expected):
    assert classify_speedup(speedup) == expected


@pytest.mark.parametrize(
    "value",
    [0, -1, float("inf"), float("nan")],
)
def test_invalid_classification(value):
    with pytest.raises(ValueError):
        classify_speedup(value)
