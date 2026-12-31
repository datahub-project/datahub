#!/usr/bin/env python3
"""Time one hard delete of a dataset that has 0, 10, 50 and 100 assertions, so the request
time the assertion cascade adds is (N) - (0).

Not a test: pytest never collects it (it sits outside tests/e2e and has no test_ name), and it
runs only when started by hand against a running stack. Each run creates a unique dataset with N
assertions and waits until their Asserts edges are readable. It times only the hard delete call,
then, outside the timing, waits until the dataset and every assertion are gone and cleans up.
Logs p50, p99 (nearest rank) and max per N, and writes them to build/cascade-timing.json next to
this file.

    eval "$(scripts/dev/datahub-dev.sh shell-env --tests)"
    smoke-test/venv/bin/python smoke-test/cascade_timing.py [--runs 5]
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import time
from pathlib import Path
from typing import Callable, Dict, List

from datahub.ingestion.graph.client import DataHubGraph
from tests.e2e.conftest import build_auth_session, build_graph_client
from tests.e2e.delete.delete_assertion_cascade_test import (
    _cleanup,
    _emit_dataset,
    _emit_dbt_style_assertion,
    _wait_until_gone,
)
from tests.e2e.utils import unique_dataset_urn, unique_suffix, with_test_retry

logger = logging.getLogger(__name__)

SIZES = (0, 10, 50, 100)
BUILD_DIR = Path(__file__).resolve().parent / "build"

# Creates entities that hang off the assertions and waits until they are readable. It appends
# each URN to the last list before creating it, so cleanup finds it even after a failure.
AddExtras = Callable[[DataHubGraph, str, List[str], List[str]], None]


def _no_extras(
    graph: DataHubGraph, dataset_urn: str, assertion_urns: List[str], created: List[str]
) -> None:
    pass


@with_test_retry()
def _wait_until_readable(
    graph: DataHubGraph, dataset_urn: str, assertion_urns: List[str]
) -> None:
    # The cascade finds the assertions through these edges; one not readable yet would be left
    # out of the delete and the timing.
    assert graph.exists(dataset_urn)
    related = {
        e.urn
        for e in graph.get_related_entities(
            dataset_urn,
            relationship_types=["Asserts"],
            direction=DataHubGraph.RelationshipDirection.INCOMING,
        )
    }
    missing = set(assertion_urns) - related
    assert not missing, f"{len(missing)} Asserts edges not readable yet"


def _time_one_delete(graph: DataHubGraph, n: int, add_extras: AddExtras) -> float:
    dataset_urn = unique_dataset_urn("assertion-cascade-timing")
    assertion_urns = [
        f"urn:li:assertion:cascade-timing-{unique_suffix()}" for _ in range(n)
    ]
    extra_urns: List[str] = []
    try:
        _emit_dataset(graph, dataset_urn)
        for assertion_urn in assertion_urns:
            _emit_dbt_style_assertion(graph, assertion_urn, dataset_urn, dataset_urn)
        _wait_until_readable(graph, dataset_urn, assertion_urns)
        add_extras(graph, dataset_urn, assertion_urns, extra_urns)

        start = time.perf_counter()
        graph.hard_delete_entity(dataset_urn)
        elapsed_ms = (time.perf_counter() - start) * 1000

        _wait_until_gone(graph, [dataset_urn, *assertion_urns, *extra_urns])
        return elapsed_ms
    finally:
        _cleanup(graph, [dataset_urn, *assertion_urns, *extra_urns])


def _nearest_rank(sorted_ms: List[float], percentile: int) -> float:
    rank = max(math.ceil(percentile / 100 * len(sorted_ms)), 1)
    return sorted_ms[rank - 1]


def run(out_name: str, add_extras: AddExtras = _no_extras) -> None:
    parser = argparse.ArgumentParser(
        description="Time one hard delete of a dataset with N assertions."
    )
    parser.add_argument(
        "--runs", type=int, default=5, help="hard deletes timed per assertion count"
    )
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be at least 1")

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    # The shared helpers log one line per emitted entity; keep their warnings only.
    logging.getLogger("tests").setLevel(logging.WARNING)

    session = build_auth_session()
    try:
        graph = build_graph_client(session)
        # Untimed: the first delete after a start pays one-off costs that are not the cascade's.
        _time_one_delete(graph, 0, add_extras)

        results: Dict[str, Dict[str, object]] = {}
        baseline_p50 = 0.0
        for n in SIZES:
            samples = sorted(
                _time_one_delete(graph, n, add_extras) for _ in range(args.runs)
            )
            p50 = _nearest_rank(samples, 50)
            p99 = _nearest_rank(samples, 99)
            if n == 0:
                baseline_p50 = p50
            results[str(n)] = {
                "p50_ms": round(p50, 1),
                "p99_ms": round(p99, 1),
                "max_ms": round(samples[-1], 1),
                "p50_minus_n0_ms": round(p50 - baseline_p50, 1),
                "samples_ms": [round(s, 1) for s in samples],
            }
            logger.info(
                f"N={n}: p50 {p50:.1f} ms, p99 {p99:.1f} ms, "
                f"max {samples[-1]:.1f} ms, p50 - N=0 {p50 - baseline_p50:.1f} ms "
                f"({args.runs} runs)"
            )
    finally:
        session.destroy()

    BUILD_DIR.mkdir(exist_ok=True)
    out_path = BUILD_DIR / out_name
    out_path.write_text(json.dumps({"runs": args.runs, "sizes": results}, indent=2))
    logger.info(f"Wrote {out_path}")


if __name__ == "__main__":
    run("cascade-timing.json")
