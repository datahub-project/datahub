from typing import Optional, Tuple
from unittest.mock import MagicMock

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.repository_documents.okf_frontmatter import (
    parse_okf_frontmatter,
)
from datahub.ingestion.source.repository_documents.okf_mapping import (
    OkfLookupCache,
    OkfMapping,
    map_okf,
    resolve_reference,
)
from datahub.ingestion.source.repository_documents.report import (
    RepositoryDocumentsSourceReport,
)
from datahub.metadata.schema_classes import (
    GlossaryTermInfoClass,
    OkfBundleClass,
    OkfPropertiesClass,
    OkfRevisionClass,
)
from datahub.utilities.urns.error import InvalidUrnError


def _ctx(
    *, user_exists: bool = False, term_urns: Tuple[str, ...] = ()
) -> PipelineContext:
    ctx = PipelineContext(run_id="test")
    graph = MagicMock()
    graph.exists.return_value = user_exists
    graph.get_urns_by_filter.return_value = list(term_urns)
    graph.get_aspect.return_value = GlossaryTermInfoClass(
        name="Active User", definition="", termSource="INTERNAL"
    )
    ctx.graph = graph
    return ctx


def test_urn_values_are_kept_only_for_the_matching_entity_type() -> None:
    ctx, cache = _ctx(), OkfLookupCache()
    group = "urn:li:corpGroup:data"
    assert resolve_reference(group, "owners", ctx, cache) == group
    assert resolve_reference(group, "tags", ctx, cache) is None
    assert resolve_reference("urn:li:tag:pii", "tags", ctx, cache) == "urn:li:tag:pii"


def test_owners_map_emails_directly_and_names_only_when_the_user_exists() -> None:
    cache = OkfLookupCache()
    assert (
        resolve_reference("a@example.com", "owners", _ctx(), cache)
        == "urn:li:corpuser:a@example.com"
    )
    assert resolve_reference("alice", "owners", _ctx(user_exists=False), cache) is None
    # The lookup is cached per name, so a later graph answer is not consulted.
    assert resolve_reference("alice", "owners", _ctx(user_exists=True), cache) is None


def test_tags_need_not_exist_and_terms_resolve_by_name() -> None:
    term = "urn:li:glossaryTerm:active-user"
    ctx, cache = _ctx(term_urns=(term,)), OkfLookupCache()
    assert resolve_reference("metrics", "tags", ctx, cache) == "urn:li:tag:metrics"
    assert resolve_reference("Active User", "glossary_terms", ctx, cache) == term


def test_malformed_urn_raises() -> None:
    with pytest.raises(InvalidUrnError):
        resolve_reference("urn:li:", "owners", _ctx(), OkfLookupCache())


def _map(fields: str, report: RepositoryDocumentsSourceReport) -> OkfMapping:
    content = f"---\ntype: Guide\n{fields}---\nBody"
    parsed = parse_okf_frontmatter(content, path="guides/mau.md", report=report)
    assert parsed is not None
    mapped = map_okf(
        parsed,
        document_urn="urn:li:document:example",
        bundle=OkfBundleClass(
            location="https://github.com/example-org/analytics", rootPath="."
        ),
        file_path="guides/mau.md",
        revision=OkfRevisionClass(ref="main"),
        attribution_source=None,
        ctx=PipelineContext(run_id="test"),
        report=report,
    )
    assert mapped is not None
    return mapped


def _declared_id(mapped: OkfMapping) -> Optional[str]:
    properties = next(a for a in mapped.aspects if isinstance(a, OkfPropertiesClass))
    return properties.declaredId


def _patched_urns(mapped: OkfMapping) -> str:
    return " ".join(
        patch.aspect.value.decode() if patch.aspect else "" for patch in mapped.patches
    )


def test_x_datahub_aliases_map_like_the_unprefixed_keys() -> None:
    report = RepositoryDocumentsSourceReport()
    mapped = _map(
        "x-datahub-id: producer:mau\n"
        "x-datahub-owners: [alice@example.com]\n"
        'x-datahub-glossary_terms: ["urn:li:glossaryTerm:active-user"]\n',
        report,
    )
    assert _declared_id(mapped) == "producer:mau"
    patched = _patched_urns(mapped)
    assert "urn:li:corpuser:alice@example.com" in patched
    assert "urn:li:glossaryTerm:active-user" in patched
    assert not report.warnings


def test_unprefixed_key_wins_over_its_alias_with_a_warning() -> None:
    report = RepositoryDocumentsSourceReport()
    mapped = _map(
        "id: plain-id\n"
        "x-datahub-id: prefixed-id\n"
        "owners: [alice@example.com]\n"
        "x-datahub-owners: [bob@example.com]\n",
        report,
    )
    assert _declared_id(mapped) == "plain-id"
    patched = _patched_urns(mapped)
    assert "urn:li:corpuser:alice@example.com" in patched
    assert "urn:li:corpuser:bob@example.com" not in patched
    assert report.okf_conflicting_alias_keys == 2
    assert [w.title for w in report.warnings] == ["Conflicting OKF alias keys"]


def test_an_empty_unprefixed_key_does_not_hide_its_alias() -> None:
    report = RepositoryDocumentsSourceReport()
    mapped = _map("id: ''\nx-datahub-id: prefixed-id\n", report)
    assert _declared_id(mapped) == "prefixed-id"
    assert not report.warnings


def test_alias_with_the_same_value_is_not_a_conflict() -> None:
    report = RepositoryDocumentsSourceReport()
    mapped = _map("id: same\nx-datahub-id: same\n", report)
    assert _declared_id(mapped) == "same"
    assert not report.warnings
