"""Unit tests for the snapshot diff in compose_env_snapshot."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import compose_env_snapshot as snapshot


def test_diff_reports_changed_added_removed_and_render_failures() -> None:
    base: snapshot.Snapshot = {
        "bare/quickstart": {
            "gms": {"environment": {"A": "1", "B": "2", "GONE": None}, "image": "gms:head"},
        },
        "bare/debug": {"gms": {"environment": {"A": "1"}}},
    }
    head: snapshot.Snapshot = {
        "bare/quickstart": {
            "gms": {"environment": {"A": "1", "B": "3", "NEW": "x"}, "image": "gms:head"},
        },
        "bare/debug": {"error": "service x depends on undefined service y"},
    }

    changes = {c.path: (c.base, c.head) for c in snapshot.diff(base, head)}

    assert changes == {
        "bare/quickstart | gms | environment.B": ('"2"', '"3"'),
        "bare/quickstart | gms | environment.NEW": (None, '"x"'),
        "bare/quickstart | gms | environment.GONE": ("null", None),
        "bare/debug | gms | environment.A": ('"1"', None),
        "bare/debug | <render error>": (None, "failed"),
    }
    assert snapshot.diff(base, base) == []


def test_known_broken_counts_only_with_its_recorded_error() -> None:
    result: snapshot.Snapshot = {
        "bare/debug-frontend": {
            "error": 'service "x" depends on undefined service "system-update-debug"'
        },
        "shell/debug-frontend": {"error": "some other failure"},
        "bare/quickstart": {"gms": {"environment": {}}},
    }

    assert snapshot.unexpected_failures(result) == ["shell/debug-frontend"]
