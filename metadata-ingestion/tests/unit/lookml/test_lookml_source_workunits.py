"""End-to-end LookMLSource runs over small LookML projects on disk (no Looker API).

These exercise the model/view discovery loop, container + dataset emission,
lineage, custom properties and the reporting paths that only run when the
whole source is driven, rather than individual helpers.
"""

import logging
import pathlib
from typing import Dict, List, Union
from unittest import mock

import pytest
from looker_sdk.error import SDKError
from looker_sdk.sdk.api40.models import LookmlModel

from datahub.configuration.git import GitInfo
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.looker.lookml_config import LookMLSourceConfig
from datahub.ingestion.source.looker.lookml_source import LookMLSource
from datahub.metadata.schema_classes import (
    ContainerPropertiesClass,
    DatasetPropertiesClass,
    GlobalTagsClass,
    SchemaMetadataClass,
    TagPropertiesClass,
    UpstreamLineageClass,
    ViewPropertiesClass,
)
from datahub.sdk.entity import Entity
from tests.unit.lookml.conftest import LOOKER_API_CONFIG, write_lkml

ORDERS_VIEW = """
view: orders {
  sql_table_name: @{schema_name}.orders ;;
  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
  }
  dimension: customer_id {
    type: number
    sql: ${TABLE}.customer_id ;;
  }
  dimension_group: created {
    type: time
    timeframes: [date, week]
    sql: ${TABLE}.created_at ;;
  }
  measure: count {
    type: count
  }
}
"""

CUSTOMERS_VIEW = """
view: customers {
  sql_table_name: analytics.customers ;;
  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
  }
  dimension: email {
    type: string
    sql: ${TABLE}.email ;;
  }
}
"""

ORDER_FACTS_VIEW = """
view: order_facts {
  derived_table: {
    sql: SELECT customer_id, COUNT(*) AS order_count FROM analytics.orders GROUP BY 1 ;;
  }
  dimension: customer_id {
    type: number
    sql: ${TABLE}.customer_id ;;
  }
  dimension: order_count {
    type: number
    sql: ${TABLE}.order_count ;;
  }
}
"""

ORPHAN_VIEW = """
view: orphan {
  sql_table_name: analytics.orphan ;;
  dimension: id {
    type: number
    sql: ${TABLE}.id ;;
  }
}
"""

SALES_MODEL = """
connection: "my_connection"
include: "/views/*.view.lkml"

explore: orders {
  join: customers {
    sql_on: ${orders.customer_id} = ${customers.id} ;;
    relationship: many_to_one
  }
  join: order_facts {
    sql_on: ${orders.customer_id} = ${order_facts.customer_id} ;;
    relationship: one_to_one
  }
}
"""

MANIFEST = """
project_name: "my_project"
constant: schema_name {
  value: "analytics"
}
"""


def make_project(root: pathlib.Path, with_manifest: bool = True) -> pathlib.Path:
    write_lkml(root / "views" / "orders.view.lkml", ORDERS_VIEW)
    write_lkml(root / "views" / "customers.view.lkml", CUSTOMERS_VIEW)
    write_lkml(root / "views" / "order_facts.view.lkml", ORDER_FACTS_VIEW)
    write_lkml(root / "unreferenced" / "orphan.view.lkml", ORPHAN_VIEW)
    write_lkml(root / "models" / "sales.model.lkml", SALES_MODEL)
    if with_manifest:
        write_lkml(root / "manifest.lkml", MANIFEST)
    return root


def base_config(root: pathlib.Path, **overrides: object) -> Dict[str, object]:
    config: Dict[str, object] = {
        "base_folder": str(root),
        "project_name": "my_project",
        "connection_to_platform_map": {
            "my_connection": {
                "platform": "postgres",
                "default_db": "warehouse",
                "default_schema": "public",
            }
        },
    }
    config.update(overrides)
    return config


def run_source(config: Dict[str, object]) -> "SourceRun":
    source = LookMLSource(
        LookMLSourceConfig.model_validate(config), PipelineContext(run_id="t")
    )
    workunits: List[Union[MetadataWorkUnit, Entity]] = []
    for workunit in source.get_workunits():
        # The pipeline counts produced events; the source checks that count
        # at the end of its run, so mirror it here.
        source.get_report().report_workunit(workunit)
        workunits.append(workunit)
    return SourceRun(source, workunits)


class SourceRun:
    def __init__(
        self, source: LookMLSource, workunits: List[Union[MetadataWorkUnit, Entity]]
    ):
        self.source = source
        self.workunits = workunits

    def _aspects(self, cls: type) -> Dict[str, object]:
        found: Dict[str, object] = {}
        for wu in self.workunits:
            if not isinstance(wu, MetadataWorkUnit):
                continue
            aspect = wu.get_aspect_of_type(cls)
            if aspect is not None:
                found[wu.get_urn()] = aspect
        return found

    def aspects(self, cls: type) -> Dict[str, object]:
        return self._aspects(cls)

    def urns_with(self, cls: type) -> List[str]:
        return sorted(self._aspects(cls).keys())


def dataset_urn(name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:looker,{name},PROD)"


@pytest.fixture
def project(tmp_path: pathlib.Path) -> pathlib.Path:
    return make_project(tmp_path / "repo")


class TestLookMLSourceEmission:
    def test_emits_project_container_and_reachable_views(
        self, project: pathlib.Path
    ) -> None:
        run = run_source(base_config(project))

        view_urns = run.urns_with(ViewPropertiesClass)
        assert view_urns == [
            dataset_urn("my_project.view.customers"),
            dataset_urn("my_project.view.order_facts"),
            dataset_urn("my_project.view.orders"),
        ]
        container_urns = run.urns_with(ContainerPropertiesClass)
        assert len(container_urns) == 1
        container = run.aspects(ContainerPropertiesClass)[container_urns[0]]
        assert isinstance(container, ContainerPropertiesClass)
        assert container.name == "my_project"
        assert run.source.processed_projects == ["my_project"]

    def test_manifest_constant_resolves_sql_table_name(
        self, project: pathlib.Path
    ) -> None:
        run = run_source(base_config(project))
        lineage = run.aspects(UpstreamLineageClass)
        orders = lineage[dataset_urn("my_project.view.orders")]
        assert isinstance(orders, UpstreamLineageClass)
        # @{schema_name} is defined in manifest.lkml.
        assert [u.dataset for u in orders.upstreams] == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.orders,PROD)"
        ]
        assert run.source.manifest_constants["schema_name"].value == "analytics"

    def test_config_constant_takes_precedence_over_manifest(
        self, project: pathlib.Path
    ) -> None:
        run = run_source(
            base_config(project, lookml_constants={"schema_name": "config_schema"})
        )
        lineage = run.aspects(UpstreamLineageClass)
        orders = lineage[dataset_urn("my_project.view.orders")]
        assert isinstance(orders, UpstreamLineageClass)
        assert [u.dataset for u in orders.upstreams] == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.config_schema.orders,PROD)"
        ]

    def test_missing_manifest_is_reported_and_constant_left_unresolved(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = make_project(tmp_path / "repo", with_manifest=False)
        run = run_source(base_config(root))
        assert any(
            w.title == "Manifest File Missing" for w in run.source.reporter.warnings
        )
        assert any(
            w.title == "LookML constant not found" for w in run.source.reporter.warnings
        )
        orders = run.aspects(UpstreamLineageClass)[
            dataset_urn("my_project.view.orders")
        ]
        assert isinstance(orders, UpstreamLineageClass)
        assert [u.dataset for u in orders.upstreams] == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.@{schema_name}.orders,PROD)"
        ]

    def test_column_lineage_and_schema_for_regular_view(
        self, project: pathlib.Path
    ) -> None:
        run = run_source(base_config(project))
        orders_urn = dataset_urn("my_project.view.orders")

        schema = run.aspects(SchemaMetadataClass)[orders_urn]
        assert isinstance(schema, SchemaMetadataClass)
        assert [f.fieldPath for f in schema.fields] == [
            "id",
            "customer_id",
            "created",
            "count",
        ]
        assert schema.primaryKeys == ["id"]
        tags_by_field = {
            f.fieldPath: [t.tag for t in f.globalTags.tags] if f.globalTags else []
            for f in schema.fields
        }
        assert tags_by_field["created"] == [
            "urn:li:tag:Dimension",
            "urn:li:tag:Temporal",
        ]
        assert tags_by_field["count"] == ["urn:li:tag:Measure"]

        lineage = run.aspects(UpstreamLineageClass)[orders_urn]
        assert isinstance(lineage, UpstreamLineageClass)
        assert lineage.fineGrainedLineages is not None
        by_downstream = {
            (fgl.downstreams or [""])[0].split(",")[-1]: fgl.upstreams
            for fgl in lineage.fineGrainedLineages
        }
        assert by_downstream["id)"] == [
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.orders,PROD),id)"
        ]
        # A field without `sql` is assumed to map onto a same-named column.
        assert by_downstream["count)"] == [
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.orders,PROD),count)"
        ]

    def test_derived_sql_view_lineage_and_view_logic(
        self, project: pathlib.Path
    ) -> None:
        run = run_source(base_config(project))
        facts_urn = dataset_urn("my_project.view.order_facts")

        view_props = run.aspects(ViewPropertiesClass)[facts_urn]
        assert isinstance(view_props, ViewPropertiesClass)
        assert view_props.viewLanguage == "sql"
        assert "COUNT(*) AS order_count" in view_props.viewLogic

        lineage = run.aspects(UpstreamLineageClass)[facts_urn]
        assert isinstance(lineage, UpstreamLineageClass)
        assert [u.dataset for u in lineage.upstreams] == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.orders,PROD)"
        ]

    def test_custom_properties_and_external_url_from_git_info(
        self, project: pathlib.Path
    ) -> None:
        run = run_source(
            base_config(
                project,
                git_info={"repo": "example-org/lookml-repo", "branch": "main"},
            )
        )
        props = run.aspects(DatasetPropertiesClass)[
            dataset_urn("my_project.view.orders")
        ]
        assert isinstance(props, DatasetPropertiesClass)
        assert props.customProperties == {
            "looker.file.path": "views/orders.view.lkml",
            "looker.model": "sales",
        }
        assert (
            props.externalUrl
            == "https://github.com/example-org/lookml-repo/blob/main/views/orders.view.lkml"
        )

    def test_tag_definitions_emitted_once_views_are_produced(
        self, project: pathlib.Path
    ) -> None:
        """The Dimension/Temporal/Measure tag entities are emitted exactly once
        per run, after the views that reference them."""
        run = run_source(base_config(project))
        # Status aspects for the tags are added by the workunit processors, so
        # count the definitions (TagProperties) only.
        tag_urns = [
            wu.get_urn()
            for wu in run.workunits
            if isinstance(wu, MetadataWorkUnit)
            and isinstance(getattr(wu.metadata, "aspect", None), TagPropertiesClass)
        ]
        assert sorted(tag_urns) == [
            "urn:li:tag:Dimension",
            "urn:li:tag:Measure",
            "urn:li:tag:Temporal",
        ]

    def test_tags_disabled_puts_field_type_in_description(
        self, project: pathlib.Path
    ) -> None:
        run = run_source(base_config(project, tag_measures_and_dimensions=False))
        schema = run.aspects(SchemaMetadataClass)[dataset_urn("my_project.view.orders")]
        assert isinstance(schema, SchemaMetadataClass)
        count_field = next(f for f in schema.fields if f.fieldPath == "count")
        assert (count_field.description or "").startswith("Measure.")
        assert count_field.globalTags is None
        assert run.aspects(GlobalTagsClass) == {}

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "lookml_source checks self.report (the StatefulIngestionSourceBase "
            "default, which nobody reads) instead of self.reporter, so the 'No "
            "metadata was produced' failure never reaches the report returned "
            "by get_report()"
        ),
    )
    def test_run_without_models_is_reported_as_a_failure(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        run = run_source(base_config(root))
        assert run.workunits == []
        assert any(
            (f.message or "").startswith("No metadata was produced")
            for f in run.source.get_report().failures
        )


class TestLookMLSourceFiltering:
    def test_unreferenced_view_file_is_reported_not_emitted(
        self, project: pathlib.Path
    ) -> None:
        run = run_source(base_config(project, emit_reachable_views_only=False))
        assert dataset_urn("my_project.view.orphan") not in run.urns_with(
            ViewPropertiesClass
        )
        skipped = [
            w for w in run.source.reporter.warnings if w.title == "Skipped View File"
        ]
        assert len(skipped) == 1
        assert "orphan.view.lkml" in skipped[0].context[0]

    def test_included_but_unreachable_view_is_dropped(
        self, project: pathlib.Path
    ) -> None:
        """With ``emit_reachable_views_only`` (the default) a view that a model
        includes but no explore joins is dropped and counted, not emitted."""
        write_lkml(
            project / "views" / "lonely.view.lkml",
            "view: lonely { sql_table_name: analytics.lonely ;; dimension: id { type: number sql: ${TABLE}.id ;; } }",
        )
        run = run_source(base_config(project))
        assert dataset_urn("my_project.view.lonely") not in run.urns_with(
            ViewPropertiesClass
        )
        assert "lonely" in run.source.reporter.views_dropped_unreachable

    def test_view_pattern_drops_views(self, project: pathlib.Path) -> None:
        run = run_source(base_config(project, view_pattern={"deny": ["^customers$"]}))
        assert dataset_urn("my_project.view.customers") not in run.urns_with(
            ViewPropertiesClass
        )
        assert any("customers" in v for v in run.source.reporter.views_dropped)

    def test_model_pattern_drops_models(self, project: pathlib.Path) -> None:
        run = run_source(base_config(project, model_pattern={"deny": ["^sales$"]}))
        assert run.urns_with(ViewPropertiesClass) == []
        assert list(run.source.reporter.models_dropped) == ["sales"]
        assert run.source.reporter.models_discovered == 1

    def test_unknown_connection_without_api_drops_model(
        self, project: pathlib.Path
    ) -> None:
        write_lkml(
            project / "models" / "other.model.lkml",
            'connection: "unknown_connection"\ninclude: "/views/customers.view.lkml"\nexplore: customers {}',
        )
        run = run_source(base_config(project))
        assert list(run.source.reporter.models_dropped) == ["other"]
        assert any(
            w.title == "Failed to Load Connection" for w in run.source.reporter.warnings
        )
        # The healthy model is unaffected.
        assert dataset_urn("my_project.view.orders") in run.urns_with(
            ViewPropertiesClass
        )

    def test_unparseable_model_is_reported_and_skipped(
        self, project: pathlib.Path
    ) -> None:
        write_lkml(
            project / "models" / "broken.model.lkml", "connection: {{{ not lookml"
        )
        run = run_source(base_config(project))
        assert any(
            w.title == "Error Loading Model File" for w in run.source.reporter.warnings
        )
        assert dataset_urn("my_project.view.orders") in run.urns_with(
            ViewPropertiesClass
        )

    def test_view_seen_via_second_connection_is_emitted_once(
        self, project: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A view file included by two models (different connections) is
        processed under the first model only; the duplicate is logged."""
        write_lkml(
            project / "models" / "other.model.lkml",
            'connection: "other_connection"\ninclude: "/views/customers.view.lkml"\nexplore: customers {}',
        )
        config = base_config(project)
        connections = config["connection_to_platform_map"]
        assert isinstance(connections, dict)
        connections["other_connection"] = {
            "platform": "snowflake",
            "default_db": "db",
            "default_schema": "schema",
        }
        with caplog.at_level(logging.WARNING):
            run = run_source(config)
        customers_urn = dataset_urn("my_project.view.customers")
        emitted = [
            wu
            for wu in run.workunits
            if isinstance(wu, MetadataWorkUnit)
            and wu.get_urn() == customers_urn
            and wu.get_aspect_of_type(ViewPropertiesClass) is not None
        ]
        assert len(emitted) == 1
        assert "was previously processed via model" in caplog.text


class TestLookMLSourceProjects:
    def test_local_dependency_views_keep_their_project(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = make_project(tmp_path / "repo")
        write_lkml(
            root / "manifest.lkml",
            MANIFEST + '\nlocal_dependency: {\n  project: "dep_project"\n}\n',
        )
        dep = tmp_path / "dep"
        write_lkml(
            dep / "views" / "regions.view.lkml",
            "view: regions { sql_table_name: analytics.regions ;; dimension: id { type: number sql: ${TABLE}.id ;; } }",
        )
        write_lkml(dep / "manifest.lkml", 'project_name: "dep_project"')
        write_lkml(
            root / "models" / "geo.model.lkml",
            'connection: "my_connection"\ninclude: "//dep_project/views/regions.view.lkml"\nexplore: regions {}',
        )

        run = run_source(
            base_config(root, project_dependencies={"dep_project": str(dep)})
        )
        assert dataset_urn("dep_project.view.regions") in run.urns_with(
            ViewPropertiesClass
        )
        assert set(run.source.processed_projects) == {"my_project", "dep_project"}
        props = run.aspects(DatasetPropertiesClass)[
            dataset_urn("dep_project.view.regions")
        ]
        assert isinstance(props, DatasetPropertiesClass)
        assert props.customProperties["looker.file.path"] == "views/regions.view.lkml"

    def test_views_of_a_project_mapped_elsewhere_are_not_emitted(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = make_project(tmp_path / "repo")
        write_lkml(
            root / "manifest.lkml",
            MANIFEST + '\nlocal_dependency: {\n  project: "dep_project"\n}\n',
        )
        dep = tmp_path / "dep"
        write_lkml(
            dep / "views" / "regions.view.lkml",
            "view: regions { sql_table_name: analytics.regions ;; dimension: id { type: number sql: ${TABLE}.id ;; } }",
        )
        write_lkml(dep / "manifest.lkml", 'project_name: "dep_project"')
        write_lkml(
            root / "models" / "geo.model.lkml",
            'connection: "my_connection"\ninclude: "//dep_project/views/regions.view.lkml"\nexplore: regions {}',
        )

        run = run_source(
            base_config(
                root,
                project_dependencies={"dep_project": str(dep)},
                project_to_platform_instance={
                    "dep_project": {"platform_instance": "lookml_dep"}
                },
            )
        )

        # dep_project is ingested by the lookml_dep recipe, so this run leaves
        # its views and project container alone.
        assert run.urns_with(ViewPropertiesClass) == [
            dataset_urn("my_project.view.customers"),
            dataset_urn("my_project.view.order_facts"),
            dataset_urn("my_project.view.orders"),
        ]
        assert run.source.processed_projects == ["my_project"]
        assert list(run.source.reporter.views_owned_elsewhere) == [
            "urn:li:dataset:(urn:li:dataPlatform:looker,lookml_dep.dep_project.view.regions,PROD)"
        ]

    def test_manifest_project_name_mismatch_is_logged(
        self, project: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING):
            run_source(base_config(project, project_name="configured_name"))
        assert "does not match the configured project name" in caplog.text

    def test_missing_dependency_folder_is_logged(
        self, project: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        write_lkml(
            project / "manifest.lkml",
            MANIFEST + '\nlocal_dependency: {\n  project: "missing_dep"\n}\n',
        )
        with caplog.at_level(logging.WARNING):
            run_source(base_config(project))
        assert "Could not find missing_dep in the project_dependencies" in caplog.text

    def test_repo_is_cloned_when_no_base_folder(self, tmp_path: pathlib.Path) -> None:
        """Without ``base_folder`` the project is checked out from ``git_info``
        into a temp dir and ingested from there."""
        checkout = make_project(tmp_path / "checkout")
        config = base_config(checkout)
        del config["base_folder"]
        config["git_info"] = {"repo": "example-org/lookml-repo", "branch": "main"}

        with mock.patch.object(GitInfo, "clone", return_value=checkout) as clone:
            run = run_source(config)

        clone.assert_called_once()
        assert run.source.reporter.git_clone_latency is not None
        assert dataset_urn("my_project.view.orders") in run.urns_with(
            ViewPropertiesClass
        )

    def test_dependency_clone_failure_is_tolerated(
        self, project: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = base_config(
            project,
            project_dependencies={
                "dep_project": {"repo": "example-org/dep", "branch": "main"}
            },
        )
        with (
            mock.patch.object(GitInfo, "clone", side_effect=RuntimeError("no ssh")),
            caplog.at_level(logging.WARNING),
        ):
            run = run_source(config)
        assert "Failed to clone project dependency dep_project" in caplog.text
        assert "dep_project" not in run.source.base_projects_folder
        assert dataset_urn("my_project.view.orders") in run.urns_with(
            ViewPropertiesClass
        )


class TestProjectNameFromApi:
    def _api_config(self, project: pathlib.Path) -> Dict[str, object]:
        config = base_config(project)
        del config["project_name"]
        config["api"] = LOOKER_API_CONFIG
        return config

    def test_project_name_resolved_through_lookml_model(
        self, project: pathlib.Path
    ) -> None:
        client = mock.MagicMock()
        client.lookml_model.return_value = LookmlModel(
            name="sales", project_name="api_project"
        )
        # manifest.lkml names the project; without it the API is consulted.
        (project / "manifest.lkml").unlink()
        with mock.patch("looker_sdk.init40", return_value=client):
            run = run_source(self._api_config(project))
        assert dataset_urn("api_project.view.orders") in run.urns_with(
            ViewPropertiesClass
        )
        client.lookml_model.assert_called_once()

    def test_project_name_lookup_failure_reports_and_aborts(
        self, project: pathlib.Path
    ) -> None:
        client = mock.MagicMock()
        client.lookml_model.side_effect = SDKError("boom")
        (project / "manifest.lkml").unlink()
        with mock.patch("looker_sdk.init40", return_value=client):
            source = LookMLSource(
                LookMLSourceConfig.model_validate(self._api_config(project)),
                PipelineContext(run_id="t"),
            )
            with pytest.raises(ValueError, match="project name"):
                list(source.get_workunits())
        assert any(
            f.title == "Failed to find a project name for model"
            for f in source.reporter.failures
        )

    def test_connections_permission_failure_rejects_source(
        self, project: pathlib.Path
    ) -> None:
        client = mock.MagicMock()
        client.all_connections.side_effect = SDKError("forbidden")
        with (
            mock.patch("looker_sdk.init40", return_value=client),
            pytest.raises(ValueError, match="manage_models"),
        ):
            LookMLSource(
                LookMLSourceConfig.model_validate(self._api_config(project)),
                PipelineContext(run_id="t"),
            )


class TestViewExploreOptimisation:
    def test_views_assigned_to_largest_shared_explore(
        self, project: pathlib.Path
    ) -> None:
        source = LookMLSource(
            LookMLSourceConfig.model_validate(base_config(project)),
            PipelineContext(run_id="t"),
        )
        mapping = source._optimize_views_by_common_explore(
            view_to_explores={
                "orders": {"orders_explore", "small_explore"},
                "customers": {"orders_explore"},
                "items": {"orders_explore"},
                "regions": {"small_explore"},
                "unused": set(),
            },
            explore_to_views={
                "orders_explore": {"orders", "customers", "items"},
                "small_explore": {"orders", "regions"},
            },
        )
        assert mapping == {
            "orders": "orders_explore",
            "customers": "orders_explore",
            "items": "orders_explore",
            "regions": "small_explore",
        }

    def test_empty_explores_yield_empty_mapping(self, project: pathlib.Path) -> None:
        source = LookMLSource(
            LookMLSourceConfig.model_validate(base_config(project)),
            PipelineContext(run_id="t"),
        )
        assert source._optimize_views_by_common_explore({}, {}) == {}


class TestLookMLRefinementsEndToEnd:
    def _upstreams_for(self, run: SourceRun, urn: str) -> List[str]:
        aspect = run.aspects(UpstreamLineageClass)[urn]
        assert isinstance(aspect, UpstreamLineageClass)
        return [u.dataset for u in aspect.upstreams]

    def test_process_refinements_false_skips_model_constants_without_warning(
        self, tmp_path: pathlib.Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        root = make_project(tmp_path / "repo")
        write_lkml(
            root / "models" / "sales.model.lkml",
            SALES_MODEL
            + "\nview: +orders {\n  sql_table_name: @{missing_const}.orders ;;\n}\n",
        )

        with caplog.at_level(logging.WARNING):
            run = run_source(base_config(root, process_refinements=False))

        assert self._upstreams_for(run, dataset_urn("my_project.view.orders")) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.orders,PROD)"
        ]
        assert run.source.reporter.warnings.total_elements == 0
        assert "LookML constant not found" not in caplog.text

    def test_local_wildcard_does_not_apply_imported_refinement_unless_explicitly_included(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(
            root / "views" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: raw.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        foreign_dir = root / "imported_projects" / "foreign"
        write_lkml(
            foreign_dir / "views" / "events_refine.view.lkml",
            "view: +events {\n  sql_table_name: clean.events ;;\n}\n",
        )
        write_lkml(
            root / "models" / "local_only.model.lkml",
            'connection: "my_connection"\ninclude: "/**/*.view"\nexplore: events {}\n',
        )

        run_local = run_source(base_config(root, process_refinements=True))
        assert self._upstreams_for(
            run_local, dataset_urn("my_project.view.events")
        ) == ["urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.raw.events,PROD)"]

        # Explicit //foreign/... include still resolves and applies the imported refinement
        write_lkml(
            root / "models" / "local_only.model.lkml",
            'connection: "my_connection"\n'
            'include: "/**/*.view"\n'
            'include: "//foreign/views/events_refine.view"\n'
            "explore: events {}\n",
        )
        run_explicit = run_source(
            base_config(
                root,
                process_refinements=True,
                project_dependencies={"foreign": str(foreign_dir)},
            )
        )
        assert self._upstreams_for(
            run_explicit, dataset_urn("my_project.view.events")
        ) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.clean.events,PROD)"
        ]

    def test_model_inline_refinement_respects_source_order_with_includes(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(
            root / "views" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: raw.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "refinements" / "staging.lkml",
            'include: "/views/events.view"\n'
            "view: +events { sql_table_name: staging.events ;; }\n",
        )
        write_lkml(
            root / "refinements" / "prod.lkml",
            'include: "/views/events.view"\n'
            "view: +events { sql_table_name: prod.events ;; }\n",
        )
        write_lkml(
            root / "models" / "m_before.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/events.view"\n'
            "view: +events { sql_table_name: model_inline.events ;; }\n"
            'include: "/refinements/staging.lkml"\n'
            "explore: events {}\n",
        )
        write_lkml(
            root / "models" / "m_after.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/events.view"\n'
            'include: "/refinements/staging.lkml"\n'
            "view: +events { sql_table_name: model_inline.events ;; }\n"
            "explore: events {}\n",
        )
        write_lkml(
            root / "models" / "m_middle.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/events.view"\n'
            'include: "/refinements/staging.lkml"\n'
            "view: +events { sql_table_name: model_inline.events ;; }\n"
            'include: "/refinements/prod.lkml"\n'
            "explore: events {}\n",
        )

        run = run_source(
            base_config(
                root,
                process_refinements=True,
                view_naming_pattern="{project}.{model}.view.{name}",
            )
        )

        assert self._upstreams_for(
            run, dataset_urn("my_project.m_before.view.events")
        ) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.staging.events,PROD)"
        ]
        assert self._upstreams_for(
            run, dataset_urn("my_project.m_after.view.events")
        ) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.model_inline.events,PROD)"
        ]
        assert self._upstreams_for(
            run, dataset_urn("my_project.m_middle.view.events")
        ) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.prod.events,PROD)"
        ]

    def test_conflicting_refinements_across_models_warns_and_keeps_first(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: raw.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "models" / "a_raw.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/events.view"\n'
            "explore: events {}\n",
        )
        write_lkml(
            root / "models" / "b_clean.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/events.view"\n'
            "view: +events { sql_table_name: clean.events ;; }\n"
            "explore: events {}\n",
        )

        # Default view_naming_pattern: first model wins and a warning recommends {model}
        run_default = run_source(base_config(root, process_refinements=True))
        assert self._upstreams_for(
            run_default, dataset_urn("my_project.view.events")
        ) == ["urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.raw.events,PROD)"]
        conflict_warnings = [
            w
            for w in run_default.source.reporter.warnings
            if w.title == "Conflicting LookML View Refinements Across Models"
        ]
        assert len(conflict_warnings) == 1
        assert "{model}" in conflict_warnings[0].message
        assert "view_naming_pattern" in conflict_warnings[0].message
        assert "events" not in conflict_warnings[0].message
        assert any("view=events" in ctx for ctx in conflict_warnings[0].context)
        assert any(
            "first_model=a_raw" in ctx and "other_model=b_clean" in ctx
            for ctx in conflict_warnings[0].context
        )

        # Model-scoped view_naming_pattern: both models emit their own version with no conflict warning
        run_scoped = run_source(
            base_config(
                root,
                process_refinements=True,
                view_naming_pattern="{project}.{model}.view.{name}",
            )
        )
        assert self._upstreams_for(
            run_scoped, dataset_urn("my_project.a_raw.view.events")
        ) == ["urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.raw.events,PROD)"]
        assert self._upstreams_for(
            run_scoped, dataset_urn("my_project.b_clean.view.events")
        ) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.clean.events,PROD)"
        ]
        assert run_scoped.source.reporter.warnings.total_elements == 0

    def test_multiple_conflicting_views_group_into_single_warning_entry(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: raw.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "orders.view.lkml",
            "view: orders {\n"
            "  sql_table_name: raw.orders ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "models" / "a_raw.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/*.view"\n'
            "explore: events {}\n"
            "explore: orders {}\n",
        )
        write_lkml(
            root / "models" / "b_clean.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/*.view"\n'
            "view: +events { sql_table_name: clean.events ;; }\n"
            "view: +orders { sql_table_name: clean.orders ;; }\n"
            "explore: events {}\n"
            "explore: orders {}\n",
        )

        run = run_source(base_config(root, process_refinements=True))
        conflict_warnings = [
            w
            for w in run.source.reporter.warnings
            if w.title == "Conflicting LookML View Refinements Across Models"
        ]
        assert len(conflict_warnings) == 1
        assert len(conflict_warnings[0].context) == 2
        assert "events" not in conflict_warnings[0].message
        assert "orders" not in conflict_warnings[0].message
        assert any("view=events" in ctx for ctx in conflict_warnings[0].context)
        assert any("view=orders" in ctx for ctx in conflict_warnings[0].context)

    def test_identical_models_with_extends_do_not_warn_on_refinement_conflict(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "parent.view.lkml",
            "view: parent {\n"
            "  sql_table_name: analytics.parent ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "child.view.lkml",
            'include: "/views/parent.view"\n'
            "view: child {\n"
            "  extends: [parent]\n"
            "  dimension: extra { type: string sql: ${TABLE}.extra ;; }\n"
            "}\n",
        )
        model_lkml = (
            'connection: "my_connection"\ninclude: "/views/*.view"\nexplore: child {}\n'
        )
        write_lkml(root / "models" / "model_a.model.lkml", model_lkml)
        write_lkml(root / "models" / "model_b.model.lkml", model_lkml)

        run = run_source(base_config(root, process_refinements=True))
        assert dataset_urn("my_project.view.child") in run.urns_with(
            ViewPropertiesClass
        )
        assert run.source.reporter.warnings.total_elements == 0

    def test_same_view_name_in_different_files_does_not_warn_on_refinement_conflict(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views_a" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: schema_a.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views_b" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: schema_b.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "models" / "model_a.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views_a/events.view"\n'
            "explore: events {}\n",
        )
        write_lkml(
            root / "models" / "model_b.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views_b/events.view"\n'
            "explore: events {}\n",
        )

        run = run_source(base_config(root, process_refinements=True))
        assert self._upstreams_for(run, dataset_urn("my_project.view.events")) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.schema_a.events,PROD)"
        ]
        conflict_warnings = [
            w
            for w in run.source.reporter.warnings
            if w.title == "Conflicting LookML View Refinements Across Models"
        ]
        assert conflict_warnings == []

    def test_malformed_layer_file_warns_once_and_ingests_base_view(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "orders.view.lkml",
            "view: orders {\n"
            "  sql_table_name: analytics.orders ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "refinements" / "broken.layer.lkml",
            "view: +orders {\n  sql_table_name: analytics.broken ;;\n",
        )
        write_lkml(
            root / "models" / "sales.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/orders.view.lkml"\n'
            'include: "/refinements/broken.layer.lkml"\n'
            "explore: orders {}\n",
        )

        run = run_source(base_config(root, process_refinements=True))
        assert self._upstreams_for(run, dataset_urn("my_project.view.orders")) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.orders,PROD)"
        ]
        broken_warnings = [
            w
            for w in run.source.reporter.warnings
            if any("broken.layer.lkml" in ctx for ctx in w.context)
        ]
        assert len(broken_warnings) == 1

    def test_refinement_switching_derived_table_and_sql_table_name_updates_lineage(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "base_orders.view.lkml",
            "view: base_orders {\n"
            "  sql_table_name: raw.base_orders ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "graduated.view.lkml",
            "view: graduated {\n"
            "  derived_table: { sql: SELECT id FROM raw.old_pdt ;; }\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "from_dot_ref.view.lkml",
            "view: from_dot_ref {\n"
            "  sql_table_name: ${base_orders.SQL_TABLE_NAME} ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "sql_to_ndt.view.lkml",
            "view: sql_to_ndt {\n"
            "  derived_table: { sql: SELECT id FROM raw.legacy_sql ;; }\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "models" / "sales.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/*.view"\n'
            "view: +graduated { sql_table_name: analytics.graduated_dbt ;; }\n"
            "view: +from_dot_ref { derived_table: { sql: SELECT id FROM analytics.derived_src ;; } }\n"
            "view: +sql_to_ndt {\n"
            "  derived_table: {\n"
            "    explore_source: base_orders {\n"
            "      column: id {}\n"
            "    }\n"
            "  }\n"
            "}\n"
            "explore: base_orders {}\n"
            "explore: graduated {}\n"
            "explore: from_dot_ref {}\n"
            "explore: sql_to_ndt {}\n",
        )

        run = run_source(base_config(root, process_refinements=True))
        assert self._upstreams_for(run, dataset_urn("my_project.view.graduated")) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.graduated_dbt,PROD)"
        ]
        assert self._upstreams_for(
            run, dataset_urn("my_project.view.from_dot_ref")
        ) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.derived_src,PROD)"
        ]
        assert self._upstreams_for(run, dataset_urn("my_project.view.sql_to_ndt")) == [
            dataset_urn("sales.explore.base_orders")
        ]

    def test_extends_only_and_equivalent_refinements_across_models_do_not_warn(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: raw.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "orders.view.lkml",
            "view: orders {\n"
            "  sql_table_name: raw.orders ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "models" / "model_a.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/*.view"\n'
            "view: +orders { sql_table_name: staging.orders ;; }\n"
            "view: +orders { sql_table_name: prod.orders ;; }\n"
            "explore: events {}\n"
            "explore: orders {}\n",
        )
        write_lkml(
            root / "models" / "model_b.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/*.view"\n'
            "view: +events { extends: [audit_mixin] }\n"
            "view: +orders { sql_table_name: prod.orders ;; }\n"
            "explore: events {}\n"
            "explore: orders {}\n",
        )

        run = run_source(base_config(root, process_refinements=True))
        assert run.source.reporter.warnings.total_elements == 0

    def test_malformed_refinement_field_without_name_does_not_crash_in_either_model(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: raw.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "models" / "a_first.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/events.view"\n'
            "view: +events {\n"
            "  dimension: { type: string }\n"
            "}\n"
            "explore: events {}\n",
        )
        write_lkml(
            root / "models" / "b_second.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/events.view"\n'
            "view: +events {\n"
            "  sql_table_name: clean.events ;;\n"
            "  dimension: { type: string }\n"
            "}\n"
            "explore: events {}\n",
        )

        run = run_source(base_config(root, process_refinements=True))
        assert self._upstreams_for(run, dataset_urn("my_project.view.events")) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.raw.events,PROD)"
        ]
        conflict_warnings = [
            w
            for w in run.source.reporter.warnings
            if w.title == "Conflicting LookML View Refinements Across Models"
        ]
        assert len(conflict_warnings) == 1

    def test_identical_refinements_across_models_do_not_warn(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "events.view.lkml",
            "view: events {\n"
            "  sql_table_name: raw.events ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "refinements" / "events.layer.lkml",
            "view: +events { sql_table_name: clean.events ;; }\n",
        )
        model_lkml = (
            'connection: "my_connection"\n'
            'include: "/views/events.view"\n'
            'include: "/refinements/events.layer.lkml"\n'
            "explore: events {}\n"
        )
        write_lkml(root / "models" / "model_a.model.lkml", model_lkml)
        write_lkml(root / "models" / "model_b.model.lkml", model_lkml)

        run = run_source(base_config(root, process_refinements=True))
        assert self._upstreams_for(run, dataset_urn("my_project.view.events")) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.clean.events,PROD)"
        ]
        assert run.source.reporter.warnings.total_elements == 0

    def test_three_level_extends_preserves_grandparent_columns_and_lineage_when_refinements_disabled(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "grandparent.view.lkml",
            "view: grandparent {\n"
            "  sql_table_name: analytics.orders ;;\n"
            "  dimension: gp_id { type: number sql: ${TABLE}.gp_id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "parent.view.lkml",
            'include: "/views/grandparent.view"\n'
            "view: parent {\n"
            "  extends: [grandparent]\n"
            "  sql_table_name: analytics.orders ;;\n"
            "  dimension: parent_col { type: string sql: ${TABLE}.parent_col ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "child.view.lkml",
            'include: "/views/parent.view"\n'
            "view: child {\n"
            "  extends: [parent]\n"
            "  dimension: child_col { type: string sql: ${TABLE}.child_col ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "models" / "sales.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/*.view"\n'
            "explore: child {}\n",
        )

        run = run_source(base_config(root, process_refinements=False))
        child_urn = dataset_urn("my_project.view.child")
        schema = run.aspects(SchemaMetadataClass)[child_urn]
        assert isinstance(schema, SchemaMetadataClass)
        assert {f.fieldPath for f in schema.fields} == {
            "gp_id",
            "parent_col",
            "child_col",
        }
        lineage = run.aspects(UpstreamLineageClass)[child_urn]
        assert isinstance(lineage, UpstreamLineageClass)
        assert lineage.fineGrainedLineages is not None
        upstream_fields = {
            u for fgl in lineage.fineGrainedLineages for u in (fgl.upstreams or [])
        }
        assert (
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.orders,PROD),gp_id)"
            in upstream_fields
        )

    def test_unresolvable_grandparent_still_emits_child_view(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "repo"
        write_lkml(root / "manifest.lkml", MANIFEST)
        write_lkml(
            root / "views" / "parent.view.lkml",
            "view: parent {\n"
            "  extends: [missing_grandparent]\n"
            "  sql_table_name: analytics.orders ;;\n"
            "  dimension: parent_col { type: string sql: ${TABLE}.parent_col ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "views" / "child.view.lkml",
            'include: "/views/parent.view"\n'
            "view: child {\n"
            "  extends: [parent]\n"
            "  dimension: child_col { type: string sql: ${TABLE}.child_col ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "models" / "sales.model.lkml",
            'connection: "my_connection"\n'
            'include: "/views/*.view"\n'
            "explore: child {}\n",
        )

        run = run_source(base_config(root, process_refinements=False))
        child_urn = dataset_urn("my_project.view.child")
        schema = run.aspects(SchemaMetadataClass)[child_urn]
        assert isinstance(schema, SchemaMetadataClass)
        assert {f.fieldPath for f in schema.fields} == {"parent_col", "child_col"}

    def test_monorepo_project_in_project_dependencies_emits_its_own_views(
        self, tmp_path: pathlib.Path
    ) -> None:
        root = tmp_path / "monorepo"
        write_lkml(
            root / "projects" / "a" / "views" / "orders.view.lkml",
            "view: orders {\n"
            "  sql_table_name: analytics.orders ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )
        write_lkml(
            root / "projects" / "a" / "models" / "sales.model.lkml",
            'connection: "my_connection"\n'
            'include: "../views/*.view.lkml"\n'
            'include: "/**/*.view.lkml"\n'
            "explore: orders {}\n"
            "explore: other {}\n",
        )
        write_lkml(
            root / "projects" / "b" / "views" / "other.view.lkml",
            "view: other {\n"
            "  sql_table_name: analytics.other ;;\n"
            "  dimension: id { type: number sql: ${TABLE}.id ;; }\n"
            "}\n",
        )

        run = run_source(
            base_config(
                root,
                project_dependencies={
                    "a": str(root / "projects" / "a"),
                    "b": str(root / "projects" / "b"),
                },
            )
        )
        assert self._upstreams_for(run, dataset_urn("my_project.view.orders")) == [
            "urn:li:dataset:(urn:li:dataPlatform:postgres,warehouse.analytics.orders,PROD)"
        ]
        assert dataset_urn("my_project.view.other") not in run.urns_with(
            ViewPropertiesClass
        )
