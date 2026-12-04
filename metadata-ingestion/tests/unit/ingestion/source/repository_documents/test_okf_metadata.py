from datetime import datetime, timezone
from typing import Dict

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.repository_documents.okf_frontmatter import (
    parse_okf_frontmatter,
)
from datahub.ingestion.source.repository_documents.okf_mapping import map_okf
from datahub.ingestion.source.repository_documents.okf_metadata import (
    MAX_EXTENSION_KEY_LENGTH,
    MAX_EXTENSION_KEYS,
    MAX_EXTENSION_VALUE_LENGTH,
)
from datahub.ingestion.source.repository_documents.report import (
    RepositoryDocumentsSourceReport,
)
from datahub.metadata.schema_classes import (
    OkfBundleClass,
    OkfPropertiesClass,
    OkfRevisionClass,
)


def _raw_frontmatter_values(properties: OkfPropertiesClass) -> Dict[str, object]:
    assert properties.raw is not None
    parsed = parse_okf_frontmatter(
        properties.raw,
        path="context/guides/mau.md",
        report=RepositoryDocumentsSourceReport(),
    )
    assert parsed is not None
    return parsed.values


def _properties(
    fields: str, report: RepositoryDocumentsSourceReport
) -> OkfPropertiesClass:
    content = f"---\ntype: Guide\n{fields}---\nBody"
    parsed = parse_okf_frontmatter(content, path="context/guides/mau.md", report=report)
    assert parsed is not None
    mapped = map_okf(
        parsed,
        document_urn="urn:li:document:example",
        bundle=OkfBundleClass(
            location="https://github.com/example-org/analytics",
            rootPath="context",
            okfVersion="0.2",
        ),
        file_path="context/guides/mau.md",
        revision=OkfRevisionClass(ref="main"),
        attribution_source=None,
        ctx=PipelineContext(run_id="test"),
        report=report,
    )
    assert mapped is not None
    # Trust and lifecycle fields must not create native association patches.
    assert mapped.patches == []
    return next(a for a in mapped.aspects if isinstance(a, OkfPropertiesClass))


def test_lifecycle_trust_and_declared_id_are_typed_without_losing_frontmatter() -> None:
    report = RepositoryDocumentsSourceReport()
    fields = (
        "id: producer:mau\n"
        'okfVersion: "99"\n'
        'okf_version: "98"\n'
        "status: experimental\n"
        "stale_after: 2026-09-23T02:00:00+02:00\n"
        "generated: {by: reference_agent/model, at: 2026-06-20T22:53:05Z}\n"
        "verified: {by: human:alice, at: 2026-06-25T09:00:00Z}\n"
    )
    properties = _properties(fields, report)
    assert properties.conceptId == "guides/mau"
    assert properties.declaredId == "producer:mau"
    assert properties.bundle is not None
    assert properties.bundle.okfVersion == "0.2"
    assert properties.status == "experimental"
    assert properties.staleAfter == int(
        datetime(2026, 9, 23, tzinfo=timezone.utc).timestamp() * 1000
    )
    assert properties.generated is not None
    assert properties.generated.by == "reference_agent/model"
    assert properties.generated.at == int(
        datetime(2026, 6, 20, 22, 53, 5, tzinfo=timezone.utc).timestamp() * 1000
    )
    assert properties.verified is not None and len(properties.verified) == 1
    assert properties.verified[0].by == "human:alice"
    assert properties.verified[0].at == int(
        datetime(2026, 6, 25, 9, tzinfo=timezone.utc).timestamp() * 1000
    )
    values = _raw_frontmatter_values(properties)
    assert values["status"] == "experimental"
    assert values["stale_after"] == "2026-09-23T02:00:00+02:00"
    generated = values["generated"]
    assert isinstance(generated, dict)
    assert generated["by"] == "reference_agent/model"
    assert isinstance(values["verified"], dict)
    assert values["okfVersion"] == "99"
    assert values["okf_version"] == "98"
    assert properties.raw == f"---\ntype: Guide\n{fields}---\n"
    assert report.okf_invalid_values == 0


def test_verified_list_and_stamps_without_times() -> None:
    report = RepositoryDocumentsSourceReport()
    properties = _properties(
        "generated: {by: human:alice}\n"
        "verified:\n"
        "  - {by: human:alice}\n"
        "  - {by: process:nightly, at: 2026-06-25T09:00:00Z}\n",
        report,
    )
    assert properties.generated is not None
    assert properties.generated.at is None
    assert properties.verified is not None
    assert [stamp.by for stamp in properties.verified] == [
        "human:alice",
        "process:nightly",
    ]
    assert properties.verified[0].at is None
    assert properties.verified[1].at is not None
    assert report.okf_invalid_values == 0


def test_verified_without_valid_entries_is_omitted() -> None:
    report = RepositoryDocumentsSourceReport()
    properties = _properties("verified: [{at: 2026-06-25T09:00:00Z}]\n", report)
    assert properties.verified is None
    assert report.okf_invalid_values == 1
    assert report.warnings


@pytest.mark.parametrize("value", ["not-a-date", "2026-09-23", "2026-09-23T00:00:00"])
def test_invalid_or_offsetless_stale_after_warns_and_preserves_value(
    value: str,
) -> None:
    report = RepositoryDocumentsSourceReport()
    properties = _properties(f"stale_after: {value}\n", report)
    assert properties.staleAfter is None
    assert _raw_frontmatter_values(properties)["stale_after"] == value
    assert report.okf_invalid_values == 1
    assert report.warnings


def test_invalid_stamp_fields_warn_without_discarding_the_concept() -> None:
    report = RepositoryDocumentsSourceReport()
    properties = _properties(
        "generated: {by: human:alice, at: invalid}\n"
        "verified: [{at: 2026-06-25T09:00:00Z}, {by: process:nightly}]\n",
        report,
    )
    assert properties.generated is not None
    assert properties.generated.by == "human:alice"
    assert properties.generated.at is None
    assert properties.verified is not None
    assert [stamp.by for stamp in properties.verified] == ["process:nightly"]
    verified = _raw_frontmatter_values(properties)["verified"]
    assert isinstance(verified, list) and len(verified) == 2
    assert report.okf_invalid_values == 2


def test_optional_lifecycle_and_trust_fields_remain_unset() -> None:
    properties = _properties("", RepositoryDocumentsSourceReport())
    assert properties.status is None
    assert properties.staleAfter is None
    assert properties.generated is None
    assert properties.verified is None
    assert properties.declaredId is None


def test_non_string_status_is_preserved_and_reported() -> None:
    report = RepositoryDocumentsSourceReport()
    properties = _properties("status: 42\n", report)
    assert properties.status is None
    assert _raw_frontmatter_values(properties)["status"] == 42
    assert report.okf_invalid_values == 1
    assert report.warnings


def test_unmapped_scalar_keys_become_extensions() -> None:
    report = RepositoryDocumentsSourceReport()
    properties = _properties(
        "id: guide:mau\n"
        "title: Monthly active users\n"
        "description: How MAU is defined.\n"
        "status: stable\n"
        "domain: finance\n"
        "audience: [analysts, engineers]\n"
        "reviewed: 2026-01-01\n"
        "public: true\n"
        "priority: 2\n"
        "score: 0.5\n"
        "mixed: [a, 1, false]\n"
        "x-domain: sales\n"
        "x-datahub-id: guide:mau\n"
        "x-datahub-owners: [alice@example.com]\n"
        "x-datahub-glossary_terms: [Active User]\n"
        "x-team: {name: core, lead: {name: alice, contact: {email: a@example.com}}}\n"
        "empty_object: {}\n"
        "deep_empty: {a: {b: {c: null}}}\n"
        "padded_list: [' ', a]\n"
        "list_of_objects: [{a: 1}]\n"
        "nested_list: [[a]]\n"
        "with_null: [a, null]\n"
        "empty: ''\n"
        "blank: '  '\n"
        "none: null\n"
        "empty_list: []\n",
        report,
    )

    assert properties.extensions == {
        "domain": "finance",
        "audience": "analysts, engineers",
        "reviewed": "2026-01-01",
        "public": "true",
        "priority": "2",
        "score": "0.5",
        "mixed": "a, 1, false",
        "x-domain": "sales",
        "x-team.name": "core",
        "x-team.lead.name": "alice",
        "padded_list": "a",
    }
    # Only the level beyond the depth cap is reported; values that are not
    # indexable by design are skipped silently. All stay in raw.
    assert report.okf_extensions_dropped == 1
    assert len(report.warnings) == 1
    assert _raw_frontmatter_values(properties)["x-team"] == {
        "name": "core",
        "lead": {"name": "alice", "contact": {"email": "a@example.com"}},
    }


def test_no_unmapped_keys_leaves_extensions_unset() -> None:
    report = RepositoryDocumentsSourceReport()
    assert _properties("status: draft\n", report).extensions is None


def test_extensions_over_the_caps_are_dropped_with_one_warning() -> None:
    report = RepositoryDocumentsSourceReport()
    keys = "".join(f"key{i}: value{i}\n" for i in range(MAX_EXTENSION_KEYS + 2))
    long_value = "x" * (MAX_EXTENSION_VALUE_LENGTH + 1)
    long_key = "k" * (MAX_EXTENSION_KEY_LENGTH + 1)
    properties = _properties(
        f"long: {long_value}\n{long_key}: v\n'a=b': c\n{keys}", report
    )

    assert properties.extensions is not None
    assert len(properties.extensions) == MAX_EXTENSION_KEYS
    assert properties.extensions["key0"] == "value0"
    assert f"key{MAX_EXTENSION_KEYS - 1}" in properties.extensions
    assert f"key{MAX_EXTENSION_KEYS}" not in properties.extensions
    assert "long" not in properties.extensions
    assert "a=b" not in properties.extensions
    assert report.okf_extensions_dropped == 5
    assert len(report.warnings) == 1
    # Dropped keys are still in the stored frontmatter.
    assert _raw_frontmatter_values(properties)["long"] == long_value


def test_colliding_dotted_keys_keep_the_first_and_warn() -> None:
    report = RepositoryDocumentsSourceReport()
    properties = _properties("x-team: {lead: alice}\nx-team.lead: bob\n", report)

    assert properties.extensions == {"x-team.lead": "alice"}
    assert report.okf_extensions_dropped == 1
    assert len(report.warnings) == 1
