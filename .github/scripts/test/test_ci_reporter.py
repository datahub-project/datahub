"""Tests for the lane property in ci_reporter.py"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from utils.posthog.ci_reporter import PostHogCIReporter, lane_from_job_name


@pytest.mark.parametrize(
    "name,lane",
    [
        ("docker / Smoke Tests (2)", "docker"),
        ("docker-free / Smoke Tests (2)", "docker-free"),
        ("build / docker / x", ""),
        ("lint", ""),
        (None, ""),
    ],
)
def test_lane_from_job_name(name, lane):
    assert lane_from_job_name(name) == lane


def test_job_props_carry_lane_and_keep_job_name():
    props = PostHogCIReporter.__new__(PostHogCIReporter)._job_props(
        {"name": "docker-free / setup"}
    )
    assert props["lane"] == "docker-free"
    assert props["job_name"] == "docker-free / setup"
