from __future__ import annotations

import logging
from typing import Any

from .context import TestContext
from .es_client import ElasticsearchClient


def check_dashboard_writes(
    ctx: TestContext,
    urns: list[str],
    es: ElasticsearchClient,
    log: logging.Logger,
    *,
    dual: bool,
) -> list[str]:
    def _safe_get_doc(index_name: str, doc_id: str) -> dict[str, Any] | None:
        try:
            return es.get_doc(index_name, doc_id)
        except Exception as exc:
            log.warning("ES get_doc failed for %s/%s: %s", index_name, doc_id, exc)
            return None

    if not ctx.upgrade_blocking or not ctx.upgrade_blocking.indices:
        return []

    target = next(
        (
            idx
            for idx in ctx.upgrade_blocking.indices
            if "dashboard" in idx.alias.lower()
        ),
        None,
    )
    if target is None:
        return []
    old_idx = target.old_backing_index_name
    new_idx = target.next_index_name
    if old_idx is None or new_idx is None or old_idx == new_idx:
        index_name = old_idx or new_idx
        if (
            index_name is not None
            and urns
            and _safe_get_doc(index_name, urns[0]) is None
        ):
            phase = "InjectTrafficDual" if dual else "InjectTrafficPre"
            log.warning(
                f"{phase} sanity: %s not in single-image index %s", urns[0], index_name
            )
        return []

    warnings: list[str] = []
    for urn in urns:
        doc_id = urn  # get_doc looks the doc up by its urn field.
        old_doc = _safe_get_doc(old_idx, doc_id)
        new_doc = _safe_get_doc(new_idx, doc_id)
        if old_doc is None:
            warnings.append(f"{urn}: missing from OLD index {old_idx}")
        if dual and new_doc is None:
            warnings.append(f"{urn}: missing from NEW index {new_idx}")
        elif not dual and new_doc is not None:
            warnings.append(f"{urn}: leaked into NEW index {new_idx} during gap window")
    return warnings
