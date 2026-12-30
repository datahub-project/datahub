import pytest

from datahub.ingestion.source.documents.document_import_mode import DocumentImportMode
from datahub.ingestion.source.documents.kit.builder import (
    SourceDocumentBuilder,
    make_source_document_id,
)
from datahub.metadata.schema_classes import (
    DataPlatformInstanceClass,
    DocumentInfoClass,
    StatusClass,
)


def test_document_id_includes_the_instance_only_when_given() -> None:
    assert make_source_document_id("example", "42") == "example.42"
    assert make_source_document_id("example", "42", "tenant") == "example.tenant.42"


def test_document_id_requires_a_native_id() -> None:
    with pytest.raises(ValueError):
        make_source_document_id("example", "")


@pytest.mark.parametrize("mode", list(DocumentImportMode))
def test_both_import_modes_carry_the_platform_and_are_not_removed(
    mode: DocumentImportMode,
) -> None:
    doc = SourceDocumentBuilder("example", "tenant", mode).build(
        document_id="example.tenant.42",
        external_id="42",
        external_url="https://example.com/42",
        title="Runbook",
        text="body",
        custom_properties={},
    )

    info = doc._get_aspect(DocumentInfoClass)
    assert info is not None and info.source is not None
    assert info.source.sourceType == mode.value
    instance = doc._get_aspect(DataPlatformInstanceClass)
    assert instance is not None
    assert instance.platform == "urn:li:dataPlatform:example"
    assert instance.instance is not None and "tenant" in instance.instance
    status = doc._get_aspect(StatusClass)
    assert status is not None and status.removed is False
