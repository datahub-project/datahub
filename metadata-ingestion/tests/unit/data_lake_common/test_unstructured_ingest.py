from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Set

import pytest
from pydantic import BaseModel, ConfigDict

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
from datahub.ingestion.source.data_lake_common.unstructured.models import (
    ModifiedBy,
    StoredObject,
)
from datahub.ingestion.source.data_lake_common.unstructured.modified_by import (
    ModifiedByLookupError,
)
from datahub.ingestion.source.data_lake_common.unstructured.report import (
    UnstructuredSourceReport,
)
from datahub.ingestion.source.data_lake_common.unstructured.state import (
    CatalogedFileKeeper,
)
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DatasetPropertiesClass,
)
from tests.unit.data_lake_common.unstructured_fakes import FakeLister


class FakeKeeper(CatalogedFileKeeper):
    def __init__(self, previous: FrozenSet[str] = frozenset()) -> None:
        super().__init__(None, "s3")
        self._previous = previous
        self.kept: List[str] = []

    def keep(self, urn: str) -> None:
        self.kept.append(urn)


class RunResult(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    workunits: List[MetadataWorkUnit]
    report: UnstructuredSourceReport
    lister: FakeLister
    keeper: FakeKeeper

    @property
    def files(self) -> List[str]:
        return [
            wu.metadata.aspect.name or ""  # type: ignore[union-attr]
            for wu in self.workunits
            if isinstance(getattr(wu.metadata, "aspect", None), DatasetPropertiesClass)
        ]


def _emitter() -> FileObjectEmitter:
    return FileObjectEmitter(
        ContainerWUCreator("s3", None, "PROD"),
        dataset_name=lambda uri: uri[len("s3://") :],
    )


def _run(
    include: str,
    keys: List[str],
    denied: Optional[Set[str]] = None,
    detail_failures: Optional[Set[str]] = None,
    previous: FrozenSet[str] = frozenset(),
    max_workers: int = 4,
    exclude: Optional[List[str]] = None,
    **unstructured: Any,
) -> RunResult:
    path_spec = PathSpec.model_validate(
        {
            "include": include,
            "exclude": exclude,
            "unstructured": {"enabled": True, **unstructured},
        }
    )
    lister = FakeLister(keys, denied, detail_failures)
    report = UnstructuredSourceReport()
    keeper = FakeKeeper(previous)
    workunits = list(
        unstructured_workunits(
            path_spec, lister, _emitter(), report, keeper, max_workers
        )
    )
    return RunResult(workunits=workunits, report=report, lister=lister, keeper=keeper)


def test_one_unreadable_folder_does_not_stop_the_others() -> None:
    run = _run("s3://bucket/*/", ["a/1.pdf", "b/2.pdf", "c/3.pdf"], denied={"b/"})

    assert run.files == ["1.pdf", "3.pdf"]
    assert len(run.report.failures) == 1
    assert run.report.unstructured_corpora_scanned == 3


def test_excludes_match_brackets_and_question_marks_literally() -> None:
    run = _run(
        "s3://bucket/docs/",
        ["docs/file[1].pdf", "docs/file1.pdf", "docs/why?.pdf", "docs/whyx.pdf"],
        exclude=["s3://bucket/docs/file[1].pdf", "s3://bucket/docs/why?.pdf"],
    )

    assert run.files == ["file1.pdf", "whyx.pdf"]


def test_a_table_include_catalogs_only_the_documents() -> None:
    run = _run(
        "s3://bucket/finance/{table}/*.*",
        [
            "finance/policy.pdf",
            "finance/sales/1.parquet",
            "finance/sales/2.parquet",
            "finance/sales/memo.docx",
        ],
    )

    assert run.files == ["policy.pdf", "memo.docx"]
    assert run.report.unstructured_files_listed == 2


def test_a_detail_failure_keeps_the_file() -> None:
    run = _run(
        "s3://bucket/docs/",
        ["docs/1.pdf", "docs/2.pdf"],
        detail_failures={"docs/2.pdf"},
    )

    assert run.files == ["1.pdf", "2.pdf"]
    assert [w.title for w in run.report.warnings] == [
        "Unstructured file details could not be read"
    ]
    assert not run.report.failures


@pytest.mark.parametrize(
    "include, keys, warning",
    [
        ("s3://bucket/empty/", [], "Unstructured path holds no files"),
        ("s3://bucket/*/", [], "Unstructured path matched no folders"),
        # A file name under a wildcard is looked up, never listed as a folder.
        ("s3://bucket/*/missing.pdf", ["a/1.pdf"], "Unstructured file not found"),
    ],
)
def test_empty_results_warn(include: str, keys: List[str], warning: str) -> None:
    run = _run(include, keys)

    assert not run.files
    assert [entry.title for entry in run.report.warnings] == [warning]


@pytest.mark.parametrize(
    "include, expected",
    [
        ("s3://bucket/docs/a.pdf", ["a.pdf"]),
        # No trailing slash and no such file: treated as a folder.
        ("s3://bucket/docs", ["a.pdf", "b.pdf"]),
    ],
)
def test_file_or_folder_paths(include: str, expected: List[str]) -> None:
    run = _run(include, ["docs/a.pdf", "docs/b.pdf"])

    assert run.files == expected


def test_a_folder_with_files_only_below_max_depth_still_reports_statistics() -> None:
    run = _run("s3://bucket/docs/", ["docs/a/b/deep.pdf"], max_depth=1)

    stats = [
        wu.metadata.aspect.customProperties  # type: ignore[union-attr]
        for wu in run.workunits
        if isinstance(getattr(wu.metadata, "aspect", None), ContainerPropertiesClass)
        and "number_of_files" in wu.metadata.aspect.customProperties  # type: ignore[union-attr]
    ]
    assert stats[0]["files_beyond_max_depth"] == "1"
    assert not run.report.warnings


def test_folders_are_emitted_in_path_order_using_several_threads() -> None:
    keys = [f"f{i:02d}/doc.pdf" for i in range(40)]

    run = _run("s3://bucket/*/", keys, max_workers=8)

    urns = [
        wu.get_urn()
        for wu in run.workunits
        if isinstance(getattr(wu.metadata, "aspect", None), DatasetPropertiesClass)
    ]
    assert urns == sorted(urns)
    assert len(urns) == 40
    assert len(run.lister.threads) > 1


def test_sampled_out_files_from_earlier_runs_are_kept_in_state() -> None:
    emitter = _emitter()
    previous = frozenset(
        emitter.dataset_urn(f"s3://bucket/docs/{i}.pdf") for i in (0, 4)
    )

    run = _run(
        "s3://bucket/docs/",
        [f"docs/{i}.pdf" for i in range(5)],
        previous=previous,
        max_objects=2,
    )

    assert run.files == ["0.pdf", "1.pdf"]
    assert run.keeper.kept == [emitter.dataset_urn("s3://bucket/docs/4.pdf")]
    assert run.report.unstructured_files_kept_from_earlier_runs == 1
    assert list(run.report.unstructured_corpora_sampled) == ["s3://bucket/docs/"]


class FakeModifiedBy:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail

    def lookup(self, objects: Sequence[StoredObject]) -> Dict[str, ModifiedBy]:
        if self.fail:
            raise ModifiedByLookupError("workspace unreachable")
        return {
            obj.uri: ModifiedBy(
                actor="ann@example.com", actor_urn="urn:li:corpuser:ann"
            )
            for obj in objects
            if obj.name.startswith("a")
        }


@pytest.mark.parametrize("fail", [False, True])
def test_last_modified_by(fail: bool) -> None:
    path_spec = PathSpec.model_validate(
        {"include": "s3://bucket/docs/", "unstructured": {"enabled": True}}
    )
    report = UnstructuredSourceReport()
    workunits = list(
        unstructured_workunits(
            path_spec,
            FakeLister(["docs/a.pdf", "docs/b.pdf"]),
            _emitter(),
            report,
            FakeKeeper(),
            2,
            modified_by=FakeModifiedBy(fail),
        )
    )

    properties: Dict[str, DatasetPropertiesClass] = {}
    for wu in workunits:
        aspect = getattr(wu.metadata, "aspect", None)
        if isinstance(aspect, DatasetPropertiesClass):
            properties[aspect.name or ""] = aspect
    # A lookup failure never drops files.
    assert set(properties) == {"a.pdf", "b.pdf"}
    a = properties["a.pdf"]
    if fail:
        assert "last_modified_by" not in a.customProperties
        assert [w.title for w in report.warnings] == [
            "Unstructured last-modified-by could not be read"
        ]
    else:
        assert a.customProperties["last_modified_by"] == "ann@example.com"
        assert a.lastModified is None or a.lastModified.actor in (
            None,
            "urn:li:corpuser:ann",
        )
        assert "last_modified_by" not in properties["b.pdf"].customProperties
        assert report.unstructured_files_with_modified_by == 1


def test_a_single_file_writer_is_counted() -> None:
    path_spec = PathSpec.model_validate(
        {"include": "s3://bucket/docs/a.pdf", "unstructured": {"enabled": True}}
    )
    report = UnstructuredSourceReport()

    list(
        unstructured_workunits(
            path_spec,
            FakeLister(["docs/a.pdf"]),
            _emitter(),
            report,
            FakeKeeper(),
            1,
            modified_by=FakeModifiedBy(),
        )
    )

    assert report.unstructured_files_with_modified_by == 1
