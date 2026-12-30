"""Path and timing helpers for test sharding."""

from __future__ import annotations

import json
import os


def canonical(path: str) -> str:
    return os.path.normcase(os.path.abspath(path))


def resolve_glob(pattern: str, repo_root: str) -> str:
    return pattern if os.path.isabs(pattern) else os.path.join(repo_root, pattern)


def relative_path(path: str, repo_root: str) -> str | None:
    rel = os.path.relpath(os.path.abspath(path), repo_root)
    if rel == ".." or rel.startswith(".." + os.sep):
        return None
    return rel.replace(os.sep, "/")


def load_weights(weights_path: str | None, key: str) -> dict[str, float]:
    if not weights_path or not os.path.isfile(weights_path):
        return {}
    try:
        with open(weights_path, encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return {}
    weights: dict[str, float] = {}
    for item in data:
        test_id = item.get(key)
        duration = item.get("duration", "")
        if not test_id or not isinstance(duration, str) or not duration.endswith("s"):
            continue
        try:
            weights[test_id] = float(duration[:-1])
        except ValueError:
            continue
    return weights
