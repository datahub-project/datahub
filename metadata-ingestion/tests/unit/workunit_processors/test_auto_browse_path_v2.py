from itertools import zip_longest
from typing import Any, Dict, Iterable, List, Optional
from unittest import mock

import pytest

import datahub.metadata.schema_classes as models
from datahub.configuration.source_common import (
    EnvConfigMixin,
    PlatformInstanceConfigMixin,
)
from datahub.emitter.mce_builder import (
    make_container_urn,
    make_data_flow_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import DatabaseKey, SchemaKey
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.sql.sql_utils import gen_schema_container
from datahub.ingestion.workunit_processors.auto_browse_path_v2 import (
    AutoBrowsePathV2Processor,
    _prepend_platform_instance,
)
from datahub.ingestion.workunit_processors.auto_status_aspect import (
    AutoStatusAspectProcessor,
)
from datahub.metadata.schema_classes import BrowsePathEntryClass, BrowsePathsV2Class


class _TestConfig(PlatformInstanceConfigMixin, EnvConfigMixin):
    """Minimal config for tests that need platform_instance or env."""


def _make_processor(
    platform: Optional[str] = None,
    platform_instance: Optional[str] = None,
    env: Optional[str] = None,
    dry_run: bool = False,
) -> AutoBrowsePathV2Processor:
    flags = mock.MagicMock()
    flags.generate_browse_path_v2 = True
    flags.generate_browse_path_v2_dry_run = dry_run

    pipeline_ctx = mock.MagicMock()
    pipeline_ctx.flags = flags

    if platform_instance is not None:
        config: Any = _TestConfig(
            platform_instance=platform_instance, env=env or "PROD"
        )
    elif env is not None:
        config = _TestConfig(env=env)
    else:
        config = mock.MagicMock()
        config.env = None

    ctx = mock.MagicMock()
    ctx.pipeline_context = pipeline_ctx
    ctx.source_platform = platform
    ctx.infer_platform.return_value = platform
    ctx.source_config = config

    return AutoBrowsePathV2Processor.create(ctx)


def _auto_status_aspect(stream):
    """Helper function to apply auto status aspect processor."""
    processor = AutoStatusAspectProcessor.create(mock.MagicMock())
    return processor.process(stream)


def test_auto_browse_path_v2_gen_containers_threaded():
    database_key = DatabaseKey(platform="snowflake", database="db")
    schema_keys = [
        SchemaKey(platform="snowflake", database="db", schema=f"schema_{i}")
        for i in range(10)
    ]

    wus_per_schema = [
        gen_schema_container(
            schema=key.db_schema,
            database=key.database,
            sub_types=[],
            database_container_key=database_key,
            schema_container_key=key,
        )
        for key in schema_keys
    ]
    for wu in _make_processor().process(_iterate_wus_round_robin(wus_per_schema)):
        aspect = wu.get_aspect_of_type(BrowsePathsV2Class)
        if aspect:
            assert aspect.path == [
                BrowsePathEntryClass(
                    id=database_key.as_urn(), urn=database_key.as_urn()
                )
            ]


def _iterate_wus_round_robin(
    mcps_per_schema: List[Iterable[MetadataWorkUnit]],
) -> Iterable[MetadataWorkUnit]:
    for wus in zip_longest(*mcps_per_schema, fillvalue=None):
        for wu in wus:
            if wu is not None:
                yield wu


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_by_container_hierarchy(telemetry_ping_mock):
    structure = {
        "one": {
            "a": {"i": ["1", "2", "3"], "ii": ["4"]},
            "b": {"iii": ["5", "6"]},
        },
        "two": {
            "c": {"iv": [], "v": ["7", "8"]},
        },
        "three": {"d": {}},
        "four": {},
    }

    wus = list(_auto_status_aspect(_create_container_aspects(structure)))
    assert (  # Sanity check
        sum(bool(wu.get_aspect_of_type(models.StatusClass)) for wu in wus) == 21
    )

    new_wus = list(_make_processor().process(wus))
    assert not telemetry_ping_mock.call_count, telemetry_ping_mock.call_args_list
    assert (
        sum(bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus)
        == 21
    )

    paths = _get_browse_paths_from_wu(new_wus)
    assert paths["one"] == []
    assert (
        paths["7"]
        == paths["8"]
        == _make_container_browse_path_entries(["two", "c", "v"])
    )
    assert paths["d"] == _make_container_browse_path_entries(["three"])
    assert paths["i"] == _make_container_browse_path_entries(["one", "a"])

    # Check urns emitted on demand -- not all at end
    for urn in {wu.get_urn() for wu in new_wus}:
        try:
            idx = next(
                i
                for i, wu in enumerate(new_wus)
                if wu.get_aspect_of_type(models.ContainerClass) and wu.get_urn() == urn
            )
        except StopIteration:
            idx = next(
                i
                for i, wu in enumerate(new_wus)
                if wu.get_aspect_of_type(models.StatusClass) and wu.get_urn() == urn
            )
        assert new_wus[idx + 1].get_aspect_of_type(
            models.BrowsePathsV2Class
        ) or new_wus[idx + 2].get_aspect_of_type(models.BrowsePathsV2Class)


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_ignores_urns_already_with(telemetry_ping_mock):
    structure = {"a": {"b": {"c": {"d": ["e"]}}}}

    wus = [
        *_auto_status_aspect(
            _create_container_aspects(
                structure,
                other_aspects={
                    "f": [
                        models.BrowsePathsClass(paths=["/one/two"]),
                        models.BrowsePathsV2Class(
                            path=_make_browse_path_entries(["my", "path"])
                        ),
                    ],
                    "c": [
                        models.BrowsePathsV2Class(
                            path=_make_container_browse_path_entries(["custom", "path"])
                        )
                    ],
                },
            ),
        )
    ]
    new_wus = list(_make_processor().process(wus))
    assert not telemetry_ping_mock.call_count, telemetry_ping_mock.call_args_list
    assert (
        sum(bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus)
        == 6
    )

    paths = _get_browse_paths_from_wu(new_wus)
    assert paths["a"] == []
    assert paths["c"] == _make_container_browse_path_entries(["custom", "path"])
    assert paths["f"] == _make_browse_path_entries(["my", "path"])
    assert paths["d"] == _make_container_browse_path_entries(["custom", "path", "c"])
    assert paths["e"] == _make_container_browse_path_entries(
        ["custom", "path", "c", "d"]
    )


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_with_platform_instance_and_source_browse_path_v2(
    telemetry_ping_mock,
):
    structure = {"a": {"b": {"c": {"d": ["e"]}}}}

    platform = "platform"
    instance = "instance"

    wus = [
        *_auto_status_aspect(
            _create_container_aspects(
                structure,
                other_aspects={
                    "a": [
                        models.BrowsePathsV2Class(
                            path=_make_browse_path_entries(["my", "path"]),
                        ),
                    ],
                },
            ),
        )
    ]
    new_wus = list(
        _make_processor(platform=platform, platform_instance=instance).process(wus)
    )
    assert not telemetry_ping_mock.call_count, telemetry_ping_mock.call_args_list
    assert (
        sum(bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus)
        == 5
    )

    paths = _get_browse_paths_from_wu(new_wus)
    assert paths["a"] == _with_platform_instance(
        _make_browse_path_entries(["my", "path"]),
    )
    assert paths["b"] == _with_platform_instance(
        [
            *_make_browse_path_entries(["my", "path"]),
            *_make_container_browse_path_entries(["a"]),
        ],
    )
    assert paths["c"] == _with_platform_instance(
        [
            *_make_browse_path_entries(["my", "path"]),
            *_make_container_browse_path_entries(["a", "b"]),
        ],
    )
    assert paths["d"] == _with_platform_instance(
        [
            *_make_browse_path_entries(["my", "path"]),
            *_make_container_browse_path_entries(["a", "b", "c"]),
        ],
    )
    assert paths["e"] == _with_platform_instance(
        [
            *_make_browse_path_entries(["my", "path"]),
            *_make_container_browse_path_entries(["a", "b", "c", "d"]),
        ],
    )


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_legacy_browse_path(telemetry_ping_mock):
    platform = "platform"
    env = "PROD"
    wus = [
        MetadataChangeProposalWrapper(
            entityUrn=make_dataset_urn(platform, "dataset-1", env),
            aspect=models.BrowsePathsClass(["/one/two"]),
        ).as_workunit(),
        MetadataChangeProposalWrapper(
            entityUrn=make_dataset_urn(platform, "dataset-2", env),
            aspect=models.BrowsePathsClass([f"/{platform}/{env}/something"]),
        ).as_workunit(),
        MetadataChangeProposalWrapper(
            entityUrn=make_dataset_urn(platform, "dataset-3", env),
            aspect=models.BrowsePathsClass([f"/{platform}/one/two"]),
        ).as_workunit(),
    ]
    # platform="platform", env="PROD" → drop_dirs includes "platform" and "PROD"
    new_wus = list(_make_processor(platform=platform, env=env).process(wus))
    assert not telemetry_ping_mock.call_count, telemetry_ping_mock.call_args_list
    assert len(new_wus) == 6
    paths = _get_browse_paths_from_wu(new_wus)
    assert (
        paths["platform,dataset-1,PROD)"]
        == paths["platform,dataset-3,PROD)"]
        == _make_browse_path_entries(["one", "two"])
    )
    assert paths["platform,dataset-2,PROD)"] == _make_browse_path_entries(["something"])


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_container_over_legacy_browse_path(telemetry_ping_mock):
    structure = {"a": {"b": ["c"]}}
    wus = list(
        _auto_status_aspect(
            _create_container_aspects(
                structure,
                other_aspects={"b": [models.BrowsePathsClass(paths=["/one/two"])]},
            ),
        )
    )
    new_wus = list(_make_processor().process(wus))
    assert not telemetry_ping_mock.call_count, telemetry_ping_mock.call_args_list
    assert (
        sum(bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus)
        == 3
    )

    paths = _get_browse_paths_from_wu(new_wus)
    assert paths["a"] == []
    assert paths["b"] == _make_container_browse_path_entries(["a"])
    assert paths["c"] == _make_container_browse_path_entries(["a", "b"])


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_with_platform_instance(telemetry_ping_mock):
    platform = "my_platform"
    platform_instance = "my_instance"
    platform_instance_urn = make_dataplatform_instance_urn(platform, platform_instance)
    platform_instance_entry = models.BrowsePathEntryClass(
        platform_instance_urn, platform_instance_urn
    )

    structure = {"a": {"b": ["c"]}}
    wus = list(_auto_status_aspect(_create_container_aspects(structure)))

    new_wus = list(
        _make_processor(platform=platform, platform_instance=platform_instance).process(
            wus
        )
    )
    assert telemetry_ping_mock.call_count == 0

    assert (
        sum(bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus)
        == 3
    )
    paths = _get_browse_paths_from_wu(new_wus)
    assert paths["a"] == [platform_instance_entry]
    assert paths["b"] == [
        platform_instance_entry,
        *_make_container_browse_path_entries(["a"]),
    ]
    assert paths["c"] == [
        platform_instance_entry,
        *_make_container_browse_path_entries(["a", "b"]),
    ]


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_prevents_platform_instance_duplication(
    telemetry_ping_mock,
):
    """Test that _prepend_platform_instance doesn't duplicate platform instance when it's already present."""
    platform = "my_platform"
    platform_instance = "my_instance"
    platform_instance_urn = make_dataplatform_instance_urn(platform, platform_instance)
    platform_instance_entry = models.BrowsePathEntryClass(
        id=platform_instance_urn, urn=platform_instance_urn
    )

    # Test case: platform instance already in the path
    entries_with_platform = [
        platform_instance_entry,
        *_make_container_browse_path_entries(["a", "b"]),
    ]
    result = _prepend_platform_instance(
        entries_with_platform, platform, platform_instance
    )
    assert result == entries_with_platform
    assert len(result) == 3
    assert result[0].urn == platform_instance_urn

    # Test case: platform instance not in the path
    entries_without_platform = _make_container_browse_path_entries(["a", "b"])
    result = _prepend_platform_instance(
        entries_without_platform, platform, platform_instance
    )
    assert len(result) == 3
    assert result[0].urn == platform_instance_urn
    assert result[1:] == entries_without_platform

    # Test case: empty path
    result = _prepend_platform_instance([], platform, platform_instance)
    assert len(result) == 1
    assert result[0].urn == platform_instance_urn

    # Test case: no platform/instance
    entries = _make_container_browse_path_entries(["a"])
    result = _prepend_platform_instance(entries, None, None)
    assert result == entries


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_invalid_batch_telemetry(telemetry_ping_mock):
    structure = {"a": {"b": ["c"]}}
    b_urn = make_container_urn("b")
    wus = [
        *_create_container_aspects(structure),
        MetadataChangeProposalWrapper(
            entityUrn=b_urn,
            aspect=models.BrowsePathsClass(paths=["/one/two"]),
        ).as_workunit(),
    ]
    wus = list(_auto_status_aspect(wus))

    assert telemetry_ping_mock.call_count == 0
    _ = list(_make_processor().process(wus))
    assert telemetry_ping_mock.call_count == 1
    assert telemetry_ping_mock.call_args_list[0][0][0] == "incorrect_browse_path_v2"
    assert telemetry_ping_mock.call_args_list[0][0][1]["num_out_of_order"] == 0
    assert telemetry_ping_mock.call_args_list[0][0][1]["num_out_of_batch"] == 1


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_no_invalid_batch_telemetry_for_unrelated_aspects(
    telemetry_ping_mock,
):
    structure = {"a": {"b": ["c"]}}
    b_urn = make_container_urn("b")
    wus = [
        *_create_container_aspects(structure),
        MetadataChangeProposalWrapper(
            entityUrn=b_urn,
            aspect=models.ContainerPropertiesClass("container name"),
        ).as_workunit(),
    ]
    wus = list(_auto_status_aspect(wus))

    assert telemetry_ping_mock.call_count == 0
    _ = list(_make_processor().process(wus))
    assert telemetry_ping_mock.call_count == 0


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_invalid_order_telemetry(telemetry_ping_mock):
    structure = {"a": {"b": ["c"]}}
    wus = list(reversed(list(_create_container_aspects(structure))))
    wus = list(_auto_status_aspect(wus))

    assert telemetry_ping_mock.call_count == 0
    new_wus = list(_make_processor().process(wus))
    assert (
        sum(bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus)
        > 0
    )
    assert telemetry_ping_mock.call_count == 1
    assert telemetry_ping_mock.call_args_list[0][0][0] == "incorrect_browse_path_v2"
    assert telemetry_ping_mock.call_args_list[0][0][1]["num_out_of_order"] == 1
    assert telemetry_ping_mock.call_args_list[0][0][1]["num_out_of_batch"] == 0


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_dry_run(telemetry_ping_mock):
    structure = {"a": {"b": ["c"]}}
    wus = list(reversed(list(_create_container_aspects(structure))))
    wus = list(_auto_status_aspect(wus))

    assert telemetry_ping_mock.call_count == 0
    new_wus = list(_make_processor(dry_run=True).process(wus))
    assert wus == new_wus
    assert (
        sum(bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus)
        == 0
    )
    assert telemetry_ping_mock.call_count == 1


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_dataflow_with_platform_instance(telemetry_ping_mock):
    """DataFlow with platform_instance but no container gets [pi] fallback."""
    platform = "fivetran"
    platform_instance = "my-fivetran"
    pi_urn = make_dataplatform_instance_urn(platform, platform_instance)
    pi_entry = models.BrowsePathEntryClass(pi_urn, pi_urn)

    flow_urn = make_data_flow_urn(
        platform, "my_flow", platform_instance=platform_instance
    )
    wus = [
        MetadataChangeProposalWrapper(
            entityUrn=flow_urn,
            aspect=models.StatusClass(removed=False),
        ).as_workunit(),
    ]

    new_wus = list(
        _make_processor(platform=platform, platform_instance=platform_instance).process(
            wus
        )
    )

    paths = _get_browse_paths_from_wu(new_wus)
    flow_key = flow_urn.split(":")[-1]
    assert flow_key in paths
    assert paths[flow_key] == [pi_entry]


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_skips_non_primary_dataflow_fallback(telemetry_ping_mock):
    flow_urn = make_data_flow_urn("lambda", "worker", platform_instance="account")
    workunit = MetadataChangeProposalWrapper(
        entityUrn=flow_urn,
        aspect=models.StatusClass(removed=False),
    ).as_workunit(is_primary_source=False)

    processor = _make_processor(platform="sqs", platform_instance="account")
    new_wus = list(processor.process([workunit]))

    assert new_wus == [workunit]
    assert processor.report.num_fallback_skipped_non_primary == 1


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_skips_non_primary_root_container_fallback(
    telemetry_ping_mock,
):
    workunit = MetadataChangeProposalWrapper(
        entityUrn=make_container_urn("region"),
        aspect=models.StatusClass(removed=False),
    ).as_workunit(is_primary_source=False)

    new_wus = list(_make_processor(platform="sqs").process([workunit]))

    assert new_wus == [workunit]


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_non_primary_with_own_path_not_counted_as_skipped(
    telemetry_ping_mock,
):
    urn = make_container_urn("region")
    workunits = [
        MetadataChangeProposalWrapper(
            entityUrn=urn, aspect=models.StatusClass(removed=False)
        ).as_workunit(is_primary_source=False),
        MetadataChangeProposalWrapper(
            entityUrn=urn, aspect=BrowsePathsV2Class(path=[])
        ).as_workunit(is_primary_source=False),
    ]

    processor = _make_processor(platform="sqs")
    new_wus = list(processor.process(workunits))

    assert new_wus == workunits
    assert processor.report.num_fallback_skipped_non_primary == 0


@pytest.mark.parametrize("path_first", [True, False])
@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_non_primary_path_in_another_batch_not_counted_as_skipped(
    telemetry_ping_mock, path_first
):
    # The urn's batches are split by another urn, so the path and the
    # path-less reference reach the processor as separate batches.
    urn = make_container_urn("region")
    with_path = MetadataChangeProposalWrapper(
        entityUrn=urn, aspect=BrowsePathsV2Class(path=[])
    ).as_workunit(is_primary_source=False)
    without_path = MetadataChangeProposalWrapper(
        entityUrn=urn, aspect=models.StatusClass(removed=False)
    ).as_workunit(is_primary_source=False)
    other = MetadataChangeProposalWrapper(
        entityUrn=make_container_urn("other"),
        aspect=BrowsePathsV2Class(path=[]),
    ).as_workunit()
    first, last = (with_path, without_path) if path_first else (without_path, with_path)

    processor = _make_processor(platform="sqs")
    list(processor.process([first, other, last]))

    assert processor.report.num_fallback_skipped_non_primary == 0


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_later_primary_fallback_not_counted_as_skipped(
    telemetry_ping_mock,
):
    urn = make_container_urn("region")
    reference = MetadataChangeProposalWrapper(
        entityUrn=urn, aspect=models.StatusClass(removed=False)
    ).as_workunit(is_primary_source=False)
    other = MetadataChangeProposalWrapper(
        entityUrn=make_container_urn("other"),
        aspect=BrowsePathsV2Class(path=[]),
    ).as_workunit()
    owner = MetadataChangeProposalWrapper(
        entityUrn=urn, aspect=models.StatusClass(removed=False)
    ).as_workunit()

    processor = _make_processor(platform="sqs")
    region_paths = [
        wu
        for wu in processor.process([reference, other, owner])
        if wu.get_urn() == urn and wu.get_aspect_of_type(BrowsePathsV2Class)
    ]

    assert len(region_paths) == 1
    assert processor.report.num_fallback_skipped_non_primary == 0


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_skip_counted_when_stream_is_cut_short(
    telemetry_ping_mock,
):
    # Preview mode stops reading the stream after a set number of workunits.
    reference = MetadataChangeProposalWrapper(
        entityUrn=make_container_urn("region"),
        aspect=models.StatusClass(removed=False),
    ).as_workunit(is_primary_source=False)
    other = MetadataChangeProposalWrapper(
        entityUrn=make_container_urn("other"),
        aspect=BrowsePathsV2Class(path=[]),
    ).as_workunit()

    processor = _make_processor(platform="sqs")
    stream = iter(processor.process([reference, other]))
    next(stream)
    next(stream)

    assert processor.report.num_fallback_skipped_non_primary == 1


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_keeps_owner_path_after_non_primary_reference(
    telemetry_ping_mock,
):
    # A referencing source's batch arrives before the owner's batch for the
    # same urn. The referencing batch must not claim the urn with a fallback,
    # or the owner's real path is dropped as out of batch.
    flow_urn = make_data_flow_urn("lambda", "worker", platform_instance="account")
    reference = MetadataChangeProposalWrapper(
        entityUrn=flow_urn,
        aspect=models.StatusClass(removed=False),
    ).as_workunit(is_primary_source=False)
    owner_path = [BrowsePathEntryClass(id="functions")]
    other = MetadataChangeProposalWrapper(
        entityUrn=make_container_urn("other"),
        aspect=models.StatusClass(removed=False),
    ).as_workunit()
    owner = MetadataChangeProposalWrapper(
        entityUrn=flow_urn,
        aspect=BrowsePathsV2Class(path=owner_path),
    ).as_workunit()

    processor = _make_processor(platform="lambda", platform_instance="account")
    flow_paths = [
        wu.get_aspect_of_type(BrowsePathsV2Class)
        for wu in processor.process([reference, other, owner])
        if wu.get_urn() == flow_urn and wu.get_aspect_of_type(BrowsePathsV2Class)
    ]

    instance_urn = make_dataplatform_instance_urn("lambda", "account")
    assert [p.path for p in flow_paths if p is not None] == [
        [
            BrowsePathEntryClass(id=instance_urn, urn=instance_urn),
            *owner_path,
        ]
    ]
    assert processor.report.num_out_of_batch == 0


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_dataflow_without_platform_instance(telemetry_ping_mock):
    """DataFlow without platform_instance does NOT get a fallback browse path."""
    platform = "fivetran"

    flow_urn = make_data_flow_urn(platform, "my_flow")
    wus = [
        MetadataChangeProposalWrapper(
            entityUrn=flow_urn,
            aspect=models.StatusClass(removed=False),
        ).as_workunit(),
    ]

    new_wus = list(_make_processor(platform=platform).process(wus))

    browse_path_count = sum(
        bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus
    )
    assert browse_path_count == 0


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_dataset_no_fallback_with_platform_instance(
    telemetry_ping_mock,
):
    """Dataset with platform_instance but no container does NOT get a fallback.
    Only DataFlow/DataJob get the platform_instance fallback."""
    platform = "delta-lake"
    platform_instance = "my-platform"

    dataset_urn = make_dataset_urn(platform, "my_dataset", env="PROD")
    wus = [
        MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=models.StatusClass(removed=False),
        ).as_workunit(),
    ]

    new_wus = list(
        _make_processor(platform=platform, platform_instance=platform_instance).process(
            wus
        )
    )

    browse_path_count = sum(
        bool(wu.get_aspect_of_type(models.BrowsePathsV2Class)) for wu in new_wus
    )
    assert browse_path_count == 0


@mock.patch(
    "datahub.ingestion.workunit_processors.auto_browse_path_v2.telemetry.telemetry_instance.ping"
)
def test_auto_browse_path_v2_mixed_entities_with_platform_instance(
    telemetry_ping_mock,
):
    """Mix of containers (with hierarchy) and a standalone DataFlow."""
    platform = "fivetran"
    platform_instance = "my-fivetran"
    pi_urn = make_dataplatform_instance_urn(platform, platform_instance)
    pi_entry = models.BrowsePathEntryClass(pi_urn, pi_urn)

    container_wus = list(
        _auto_status_aspect(_create_container_aspects({"a": {"b": []}}))
    )

    flow_urn = make_data_flow_urn(
        platform, "my_flow", platform_instance=platform_instance
    )
    flow_wus = [
        MetadataChangeProposalWrapper(
            entityUrn=flow_urn,
            aspect=models.StatusClass(removed=False),
        ).as_workunit(),
    ]

    new_wus = list(
        _make_processor(platform=platform, platform_instance=platform_instance).process(
            container_wus + flow_wus
        )
    )

    paths = _get_browse_paths_from_wu(new_wus)

    assert paths["a"] == [pi_entry]
    assert paths["b"] == [
        pi_entry,
        *_make_container_browse_path_entries(["a"]),
    ]

    flow_key = flow_urn.split(":")[-1]
    assert paths[flow_key] == [pi_entry]


def _with_platform_instance(
    path: List[models.BrowsePathEntryClass],
) -> List[models.BrowsePathEntryClass]:
    platform = "platform"
    instance = "instance"
    return _prepend_platform_instance(path, platform, instance)


def _get_browse_paths_from_wu(
    stream: Iterable[MetadataWorkUnit],
) -> Dict[str, List[models.BrowsePathEntryClass]]:
    paths = {}
    for wu in stream:
        browse_path_v2 = wu.get_aspect_of_type(models.BrowsePathsV2Class)
        if browse_path_v2:
            name = wu.get_urn().split(":")[-1]
            paths[name] = browse_path_v2.path
    return paths


def _create_container_aspects(
    d: Dict[str, Any],
    other_aspects: Optional[Dict[str, List[models._Aspect]]] = None,
    root: bool = True,
) -> Iterable[MetadataWorkUnit]:
    if other_aspects is None:
        other_aspects = {}
    for k, v in d.items():
        urn = make_container_urn(k)
        yield MetadataChangeProposalWrapper(
            entityUrn=urn, aspect=models.StatusClass(removed=False)
        ).as_workunit()

        for aspect in other_aspects.pop(k, []):
            yield MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=aspect
            ).as_workunit()

        for child in list(v):
            yield MetadataChangeProposalWrapper(
                entityUrn=make_container_urn(child),
                aspect=models.ContainerClass(container=urn),
            ).as_workunit()
        if isinstance(v, dict):
            yield from _create_container_aspects(
                v, other_aspects=other_aspects, root=False
            )

    if root:
        for k, v in other_aspects.items():
            for aspect in v:
                yield MetadataChangeProposalWrapper(
                    entityUrn=make_container_urn(k), aspect=aspect
                ).as_workunit()


def _make_container_browse_path_entries(
    path: List[str],
) -> List[models.BrowsePathEntryClass]:
    return [
        models.BrowsePathEntryClass(id=make_container_urn(s), urn=make_container_urn(s))
        for s in path
    ]


def _make_browse_path_entries(path: List[str]) -> List[models.BrowsePathEntryClass]:
    return [models.BrowsePathEntryClass(id=s, urn=None) for s in path]
