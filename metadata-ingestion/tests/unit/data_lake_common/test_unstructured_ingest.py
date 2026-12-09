from typing import Any, List, Optional, Set

import pytest

from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.data_lake_common.data_lake_utils import (
    ContainerWUCreator,
)
from datahub.ingestion.source.data_lake_common.path_spec import PathSpec
from datahub.ingestion.source.data_lake_common.unstructured.emitter import (
    FileObjectEmitter,
)
from datahub.ingestion.source.data_lake_common.unstructured.ingest import (
    unstructured_workunits,
)
from datahub.ingestion.source.data_lake_common.unstructured.report import (
    UnstructuredSourceReport,
)
from datahub.metadata.schema_classes import DatasetPropertiesClass
from tests.unit.data_lake_common.unstructured_fakes import FakeLister


def _run(
    include: str,
    keys: List[str],
    denied: Optional[Set[str]] = None,
    detail_failures: Optional[Set[str]] = None,
    **unstructured: Any,
) -> tuple:
    path_spec = PathSpec.model_validate(
        {"include": include, "unstructured": {"enabled": True, **unstructured}}
    )
    lister = FakeLister(keys, denied, detail_failures)
    report = UnstructuredSourceReport()
    emitter = FileObjectEmitter(
        ContainerWUCreator("s3", None, "PROD"),
        dataset_name=lambda uri: uri[len("s3://") :],
    )
    wus = list(unstructured_workunits(path_spec, include, lister, emitter, report))
    return wus, report, lister


def _files(wus: List[MetadataWorkUnit]) -> List[str]:
    return [
        wu.metadata.aspect.name  # type: ignore[union-attr]
        for wu in wus
        if isinstance(getattr(wu.metadata, "aspect", None), DatasetPropertiesClass)
    ]


def test_one_unreadable_folder_does_not_stop_the_others() -> None:
    wus, report, _ = _run(
        "s3://bucket/*/", ["a/1.pdf", "b/2.pdf", "c/3.pdf"], denied={"b/"}
    )

    assert _files(wus) == ["1.pdf", "3.pdf"]
    assert len(report.failures) == 1
    assert report.unstructured_corpora_scanned == 3


def test_a_detail_failure_keeps_the_file() -> None:
    wus, report, _ = _run(
        "s3://bucket/docs/",
        ["docs/1.pdf", "docs/2.pdf"],
        detail_failures={"docs/2.pdf"},
    )

    assert _files(wus) == ["1.pdf", "2.pdf"]
    assert len(report.warnings) == 1
    assert not report.failures


@pytest.mark.parametrize(
    "include, keys, warning",
    [
        ("s3://bucket/empty/", [], "Unstructured path holds no files"),
        ("s3://bucket/*/", [], "Unstructured path matched no folders"),
    ],
)
def test_empty_results_warn(include: str, keys: List[str], warning: str) -> None:
    wus, report, _ = _run(include, keys)

    assert not wus
    assert [entry.title for entry in report.warnings] == [warning]


def test_single_file_and_missing_file() -> None:
    wus, report, _ = _run("s3://bucket/docs/a.pdf", ["docs/a.pdf"])

    assert _files(wus) == ["a.pdf"]
    assert report.unstructured_files_cataloged == 1


def test_folders_are_emitted_in_path_order_using_several_threads() -> None:
    keys = [f"f{i:02d}/doc.pdf" for i in range(40)]

    wus, report, lister = _run("s3://bucket/*/", keys, max_workers=8)

    assert _files(wus) == ["doc.pdf"] * 40
    urns = [wu.get_urn() for wu in wus if "doc.pdf" in wu.get_urn()]
    assert urns == sorted(urns, key=lambda urn: urn.split("/")[1])
    assert len(lister.threads) > 1
    assert report.unstructured_files_cataloged == 40


def test_sampled_folders_are_reported() -> None:
    _, report, _ = _run(
        "s3://bucket/docs/", [f"docs/{i}.pdf" for i in range(5)], max_objects=2
    )

    assert list(report.unstructured_corpora_sampled) == ["s3://bucket/docs/"]
    assert report.unstructured_files_cataloged == 2
