"""Config validation that fails fast, and the probe helpers that translate a
`--parent` path into the identifiers ingestion actually filters on."""

import pathlib
from typing import Any, Dict, List, Optional, Tuple

import pytest

from datahub.configuration.common import AllowDenyPattern, ConfigurationWarning
from datahub.ingestion.agent.verdicts import ClassifyContext
from datahub.ingestion.source.common.subtypes import DatasetContainerSubTypes
from datahub.ingestion.source.unity.config import UnityCatalogSourceConfig
from tests.unit.unity.conftest import unity_config


def test_local_temp_path_must_be_an_existing_directory(
    tmp_path: pathlib.Path,
) -> None:
    with pytest.raises(ValueError):
        unity_config(local_temp_path=str(tmp_path / "missing"))
    assert unity_config(local_temp_path=str(tmp_path)).local_temp_path == tmp_path


@pytest.mark.parametrize(
    "value", [True, "true", "True", "yes", "y", "t", 1, "not-a-bool"]
)
def test_include_metastore_true_is_rejected(value: object) -> None:
    with pytest.raises(ValueError, match="include_metastore"):
        unity_config(include_metastore=value)


@pytest.mark.parametrize(
    "removed",
    [
        {"include_metastore": False},
        {"include_metastore": "false"},
        {"include_metastore": "0"},
        {"ingest_data_platform_instance_aspect": True},
        {"workspace_name": "my_workspace"},
    ],
)
def test_removed_fields_only_warn(removed: Dict[str, Any]) -> None:
    with pytest.warns(ConfigurationWarning):
        config = unity_config(**removed)
    assert not set(removed) & set(config.model_dump())


def test_profiling_needs_a_warehouse_from_either_level() -> None:
    with pytest.raises(ValueError):
        unity_config(profiling={"enabled": True, "method": "analyze"})
    inherited = unity_config(
        warehouse_id="wh", profiling={"enabled": True, "method": "analyze"}
    )
    assert inherited.profiling.warehouse_id == "wh"


def test_information_schema_is_denied_when_the_recipe_sets_no_schema_pattern() -> None:
    config = unity_config()

    assert not config.schema_pattern.allowed("my_catalog.information_schema")
    assert config.schema_pattern.allowed("my_catalog.my_schema")


def test_information_schema_is_denied_alongside_an_explicit_schema_pattern() -> None:
    config = unity_config(
        schema_pattern={"allow": [".*"], "deny": ["my_catalog\\.other"]}
    )

    assert not config.schema_pattern.allowed("my_catalog.information_schema")
    assert not config.schema_pattern.allowed("my_catalog.other")
    assert config.schema_pattern.allowed("my_catalog.my_schema")


def test_schemas_that_only_start_with_information_schema_are_still_ingested() -> None:
    config = unity_config()

    assert config.schema_pattern.allowed("my_catalog.information_schema_archive")
    assert config.schema_pattern.allowed("my_catalog.my_information_schema")
    assert not config.schema_pattern.allowed(
        "my_metastore.my_catalog.information_schema"
    )


def test_the_information_schema_deny_is_listed_once() -> None:
    written = unity_config(schema_pattern={"deny": [".*\\.information_schema$"]})
    round_tripped = UnityCatalogSourceConfig.model_validate(unity_config().model_dump())

    assert written.schema_pattern.deny == [".*\\.information_schema$"]
    assert round_tripped.schema_pattern.deny == [".*\\.information_schema$"]


def test_a_caller_supplied_schema_pattern_object_is_not_mutated() -> None:
    mine = AllowDenyPattern(allow=["^prod.*"])

    config = unity_config(schema_pattern=mine)

    assert mine.deny == []
    assert not config.schema_pattern.allowed("prod_catalog.information_schema")
    assert config.schema_pattern.allowed("prod_catalog.my_schema")


class _Warnings:
    def __init__(self) -> None:
        self.messages: List[str] = []

    def __call__(self, message: str) -> None:
        self.messages.append(message)


def test_table_verdict_target_uses_the_parent_or_single_pinned_catalog() -> None:
    """The probe's --parent (database) or a single pinned catalog qualifies a
    table; with several pinned catalogs and no parent it declines with a
    warning rather than guessing."""
    warnings = _Warnings()

    assert (
        unity_config().probe_filter_target("sales", "orders", warnings, database="main")
        == "main.sales.orders"
    )
    assert (
        unity_config(catalogs=["main"]).probe_filter_target("sales", "orders", warnings)
        == "main.sales.orders"
    )
    assert warnings.messages == []

    # Several pinned catalogs and no --parent: there is no single right answer.
    assert (
        unity_config(catalogs=["main", "dev"]).probe_filter_target(
            "sales", "orders", warnings
        )
        is None
    )
    assert warnings.messages


def _ctx(
    config: UnityCatalogSourceConfig, kind: str, name: str, parents: Tuple[str, ...]
) -> Tuple[ClassifyContext, _Warnings]:
    warnings = _Warnings()
    ctx = ClassifyContext(
        config=config,
        name=name,
        fqn=".".join([*parents, name]),
        pattern_field=None,
        parent_path=parents,
        warn=warnings,
        kind=kind,
    )
    return ctx, warnings


@pytest.mark.parametrize(
    ("config_kwargs", "kind", "parents", "expected", "warned"),
    [
        ({}, DatasetContainerSubTypes.CATALOG, (), "main", False),
        ({}, DatasetContainerSubTypes.SCHEMA, ("main",), "main.sales", False),
        # A metastore name from an old --parent habit is outermost, so ignored.
        ({}, DatasetContainerSubTypes.SCHEMA, ("ms", "main"), "main.sales", False),
        ({}, DatasetContainerSubTypes.CATALOG, ("ms",), "main", False),
        (
            {"catalogs": ["main"]},
            DatasetContainerSubTypes.SCHEMA,
            (),
            "main.sales",
            False,
        ),
        ({}, DatasetContainerSubTypes.SCHEMA, (), "sales", True),
    ],
)
def test_container_verdicts_match_the_ids_ingestion_filters_on(
    config_kwargs: Dict[str, Any],
    kind: str,
    parents: Tuple[str, ...],
    expected: Optional[str],
    warned: bool,
) -> None:
    """Catalog / schema verdicts must be judged on the same id ingestion
    filters on, and warn
    when the parent path is too short to build that id."""
    name = "main" if kind == DatasetContainerSubTypes.CATALOG else "sales"
    ctx, warnings = _ctx(unity_config(**config_kwargs), kind, name, parents)

    assert unity_config(**config_kwargs).probe_match_target(ctx) == expected
    assert bool(warnings.messages) == warned
