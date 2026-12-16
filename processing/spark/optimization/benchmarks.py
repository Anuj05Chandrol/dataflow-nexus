"""Reusable performance benchmark utilities."""

from math import isfinite
from statistics import median
from time import perf_counter


def summarize_timings(samples):
    """Summarize repeated execution measurements."""

    if not samples:
        raise ValueError("At least one timing is required.")

    if any(not isfinite(value) or value <= 0 for value in samples):
        raise ValueError("Timings must be finite and positive.")

    return {
        "runs": len(samples),
        "samples_seconds": [round(value, 6) for value in samples],
        "median_seconds": round(median(samples), 6),
        "minimum_seconds": round(min(samples), 6),
        "maximum_seconds": round(max(samples), 6),
    }


def calculate_speedup(baseline, candidate):
    """Calculate relative speedup and time reduction."""

    if (
        not isfinite(baseline)
        or not isfinite(candidate)
        or baseline <= 0
        or candidate <= 0
    ):
        raise ValueError("Execution times must be positive.")

    return {
        "speedup": round(baseline / candidate, 4),
        "time_reduction_percent": round(
            (baseline - candidate) / baseline * 100,
            4,
        ),
        "faster": candidate < baseline,
    }


def assert_equivalent(expected, actual):
    """Reject benchmark results with different outputs."""

    if expected != actual:
        raise RuntimeError(
            f"Benchmark result mismatch: expected={expected}, actual={actual}"
        )


def benchmark_query(factory, repeats=3, warmups=1):
    """Measure a query that returns a small aggregate result."""

    if repeats < 1 or warmups < 0:
        raise ValueError("Invalid benchmark repetition count.")

    expected = None

    for _ in range(warmups):
        result = factory().collect()

        if expected is None:
            expected = result
        else:
            assert_equivalent(expected, result)

    samples = []
    plan = ""

    for _ in range(repeats):
        started = perf_counter()

        query = factory()
        result = query.collect()

        elapsed = perf_counter() - started

        if expected is None:
            expected = result
        else:
            assert_equivalent(expected, result)

        samples.append(elapsed)

        plan = query._jdf.queryExecution().executedPlan().toString()

    return {
        **summarize_timings(samples),
        "result": expected,
        "physical_plan": plan,
    }


def compare_queries(baseline, candidate):
    """Compare equivalent benchmark results."""

    assert_equivalent(
        baseline["result"],
        candidate["result"],
    )

    return {
        **calculate_speedup(
            baseline["median_seconds"],
            candidate["median_seconds"],
        ),
        "result_verified": True,
    }


def classify_speedup(speedup):
    """Classify measured performance without hiding regressions."""

    if not isfinite(speedup) or speedup <= 0:
        raise ValueError("Invalid speedup.")

    if speedup >= 1.05:
        return "improved"

    if speedup <= 0.95:
        return "regressed"

    return "approximately_equal"
