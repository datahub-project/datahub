"""BigQuerySchemaApi: translating BigQuery client / INFORMATION_SCHEMA responses into
the connector's dataclasses, and how per-row failures are reported."""

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, PropertyMock, patch

import pytest
from google.cloud.bigquery.table import Row

from datahub.ingestion.source.bigquery_v2.bigquery_config import BigQueryV2Config
from datahub.ingestion.source.bigquery_v2.bigquery_report import (
    BigQuerySchemaApiPerfReport,
    BigQueryV2Report,
)
from datahub.ingestion.source.bigquery_v2.bigquery_schema import (
    BigqueryDataset,
    BigQuerySchemaApi,
    PartitionInfo,
    query_project_list_from_labels,
)
from datahub.ingestion.source.bigquery_v2.common import BigQueryFilter
from tests.unit.bigquery.conftest import DATASET, PROJECT, as_mock

NOW = datetime(2024, 1, 1, tzinfo=timezone.utc)


def make_row(**fields: Any) -> Row:
    """A google.cloud.bigquery Row, which is what INFORMATION_SCHEMA queries yield:
    columns are reachable as attributes and via .get()."""
    return Row(tuple(fields.values()), {name: i for i, name in enumerate(fields)})


def make_api() -> BigQuerySchemaApi:
    return BigQuerySchemaApi(
        BigQuerySchemaApiPerfReport(),
        client=MagicMock(),
        projects_client=MagicMock(),
    )


def table_row(
    name: str,
    table_type: str = "BASE TABLE",
    ddl: Optional[str] = None,
    comment: Optional[str] = None,
) -> Row:
    return make_row(
        table_name=name,
        created=NOW,
        table_type=table_type,
        comment=comment,
        ddl=ddl,
    )


def view_row(name: str, comment: Optional[str] = None) -> Row:
    return make_row(
        table_name=name,
        created=NOW,
        comment=comment,
        view_definition="SELECT 1",
        table_type="VIEW",
        labels=None,
    )


def snapshot_row(name: str, comment: Optional[str] = None) -> Row:
    return make_row(
        table_name=name,
        created=NOW,
        comment=comment,
        ddl="CREATE SNAPSHOT",
        snapshot_time=NOW,
        base_table_catalog=PROJECT,
        base_table_schema=DATASET,
        base_table_name="base",
    )


def constraint_row(
    table: str, ctype: str, column: str, referenced: Optional[Dict[str, str]] = None
) -> Row:
    ref = referenced or {}
    return make_row(
        table_name=table,
        constraint_name=f"{ctype}_{column}",
        table_catalog=PROJECT,
        table_schema=DATASET,
        constraint_type=ctype,
        column_name=column,
        referenced_catalog=ref.get("catalog"),
        referenced_schema=ref.get("schema"),
        referenced_table=ref.get("table"),
        referenced_column=ref.get("column"),
    )


class TestProjects:
    def test_projects_with_labels_are_filtered_by_project_id_pattern(self) -> None:
        api = make_api()
        as_mock(api.projects_client).search_projects.return_value = [
            SimpleNamespace(project_id="keep-me", display_name="Keep"),
            SimpleNamespace(project_id="drop-me", display_name="Drop"),
        ]
        report = BigQueryV2Report()
        config = BigQueryV2Config.model_validate(
            {
                "project_labels": ["team:data"],
                "project_id_pattern": {"deny": ["drop.*"]},
            }
        )

        projects = list(
            query_project_list_from_labels(api, report, BigQueryFilter(config, report))
        )

        assert [p.id for p in projects] == ["keep-me"]
        assert (
            "labels.team:data"
            in as_mock(api.projects_client).search_projects.call_args.kwargs["query"]
        )

    def test_label_search_failure_is_reported_as_no_projects(self) -> None:
        api = make_api()
        as_mock(api.projects_client).search_projects.side_effect = RuntimeError(
            "forbidden"
        )
        report = BigQueryV2Report()
        config = BigQueryV2Config.model_validate({"project_labels": ["team:data"]})

        projects = list(
            query_project_list_from_labels(api, report, BigQueryFilter(config, report))
        )

        assert projects == []
        assert report.failures


class TestDatasets:
    def test_filtered_out_datasets_skip_metadata_enrichment(self) -> None:
        """Only datasets that pass the filter are enriched from SCHEMATA, and a
        dataset absent from the SCHEMATA result keeps its listing-only fields."""
        api = make_api()
        as_mock(api.bq_client).list_datasets.return_value = [
            SimpleNamespace(
                dataset_id="keep",
                labels={},
                _properties={"location": "US", "type": "DEFAULT"},
            ),
            SimpleNamespace(dataset_id="skip", labels={}, _properties={}),
        ]
        with patch.object(
            api, "_fetch_dataset_metadata_batch", return_value={}
        ) as fetch:
            datasets = api.get_datasets_for_project_id(
                PROJECT, dataset_filter=lambda name: name == "keep"
            )

        assert [d.name for d in datasets] == ["keep"]
        assert datasets[0].location == "US"
        # Missing from SCHEMATA: no enrichment, but not an error either.
        assert datasets[0].comment is None
        fetch.assert_called_once_with(PROJECT, "US", {"keep"})

    def test_everything_filtered_out_means_no_metadata_query(self) -> None:
        api = make_api()
        as_mock(api.bq_client).list_datasets.return_value = [
            SimpleNamespace(dataset_id="skip", labels={}, _properties={})
        ]
        with patch.object(api, "_fetch_dataset_metadata_batch") as fetch:
            datasets = api.get_datasets_for_project_id(
                PROJECT, dataset_filter=lambda name: False
            )

        assert datasets == []
        fetch.assert_not_called()
        assert api.report.num_datasets_missing_type == 0

    @pytest.mark.parametrize(
        "location,expected",
        [
            ("US", True),
            ("aws-us-east-1", False),
            ("azure-eastus2", False),
            (None, True),
        ],
    )
    def test_biglake_datasets_do_not_support_constraints_or_partitions(
        self, location: Optional[str], expected: bool
    ) -> None:
        dataset = BigqueryDataset(name=DATASET, location=location)
        assert dataset.supports_table_constraints() is expected
        assert dataset.supports_table_partitions() is expected


class TestTables:
    def test_broken_row_is_reported_and_remaining_rows_still_yielded(self) -> None:
        api = make_api()
        report = BigQueryV2Report()
        broken = make_row(table_name="broken")  # missing every other column
        with patch.object(
            api,
            "get_query_result",
            return_value=[table_row("ok"), broken, table_row("ok2")],
        ):
            tables = list(
                api.get_tables_for_dataset(
                    PROJECT, DATASET, {}, report, with_partitions=False
                )
            )

        assert [t.name for t in tables] == ["ok", "ok2"]
        failed = [w for w in report.warnings if w.title == "Failed to process table"]
        assert len(failed) == 1
        assert f"{PROJECT}.{DATASET}.broken" in str(failed[0].context)

    def test_table_list_item_properties_are_merged_in(self) -> None:
        """Fields that only the tables.list item carries (labels, clustering,
        expiry, range partitioning) are merged with the INFORMATION_SCHEMA row,
        and the shard id and external-table options are derived from it."""
        item = MagicMock()
        item.labels = {"env": "prod"}
        item.clustering_fields = ["a"]
        item.expires = NOW
        item.time_partitioning = None
        item._properties = {"rangePartitioning": {"field": "bucket"}}

        table = BigQuerySchemaApi._make_bigquery_table(
            table_row(
                "events_20240101",
                table_type="EXTERNAL",
                ddl="CREATE EXTERNAL TABLE t OPTIONS(format='CSV', uris=['gs://b/x'])",
            ),
            item,
        )

        assert table.labels == {"env": "prod"}
        assert table.clustering_fields == ["a"]
        assert table.expires == NOW
        assert table.max_shard_id == "20240101"
        assert table.external and table.external_source_format == "CSV"
        assert table.external_source_uris == ["gs://b/x"]
        assert table.partition_info == PartitionInfo(fields=("bucket",), type="RANGE")

    def test_unrepresentable_expiration_is_dropped(self) -> None:
        """BigQuery accepts expiry timestamps that Python's datetime cannot
        represent; the table must still be ingested, just without an expiry."""
        item = MagicMock()
        type(item).expires = PropertyMock(
            side_effect=OverflowError("year out of range")
        )
        item.time_partitioning = None
        item._properties = {}
        item.labels = None
        item.clustering_fields = None

        table = BigQuerySchemaApi._make_bigquery_table(table_row("t"), item)

        assert table.expires is None

    def test_comment_is_decoded(self) -> None:
        """table.comment reaches here as an escaped BigQuery SQL string literal."""
        table = BigQuerySchemaApi._make_bigquery_table(
            table_row("t", comment='"a\\nb \\"q\\""'), None
        )

        assert table.comment == 'a\nb "q"'


class TestViewsAndSnapshots:
    def test_broken_view_row_is_reported(self) -> None:
        api = make_api()
        report = BigQueryV2Report()
        with patch.object(
            api,
            "get_query_result",
            return_value=[make_row(table_name="broken"), view_row("v")],
        ):
            views = list(api.get_views_for_dataset(PROJECT, DATASET, False, report))

        assert [v.name for v in views] == ["v"]
        assert "Failed to process view" in {w.title for w in report.warnings}

    def test_broken_snapshot_row_is_reported(self) -> None:
        api = make_api()
        report = BigQueryV2Report()
        with patch.object(
            api,
            "get_query_result",
            return_value=[make_row(table_name="broken"), snapshot_row("s")],
        ):
            snapshots = list(
                api.get_snapshots_for_dataset(PROJECT, DATASET, True, report)
            )

        assert len(snapshots) == 1
        assert snapshots[0].base_table_identifier is not None
        assert snapshots[0].base_table_identifier.table == "base"
        assert "Failed to process snapshot" in {w.title for w in report.warnings}

    def test_view_comment_is_decoded(self) -> None:
        api = make_api()
        with patch.object(
            api,
            "get_query_result",
            return_value=[view_row("v", comment='"a\\nb \\"q\\""')],
        ):
            views = list(
                api.get_views_for_dataset(PROJECT, DATASET, False, BigQueryV2Report())
            )

        assert views[0].comment == 'a\nb "q"'

    def test_snapshot_comment_is_decoded(self) -> None:
        api = make_api()
        with patch.object(
            api,
            "get_query_result",
            return_value=[snapshot_row("s", comment='"a\\nb \\"q\\""')],
        ):
            snapshots = list(
                api.get_snapshots_for_dataset(
                    PROJECT, DATASET, True, BigQueryV2Report()
                )
            )

        assert snapshots[0].comment == 'a\nb "q"'


class TestConstraints:
    def test_constraints_are_grouped_by_table_with_references_only_for_foreign_keys(
        self,
    ) -> None:
        api = make_api()
        report = BigQueryV2Report()
        rows = [
            constraint_row(
                "orders",
                "PRIMARY KEY",
                "id",
                {"catalog": "ignored", "table": "ignored"},
            ),
            constraint_row(
                "orders",
                "FOREIGN KEY",
                "customer_id",
                {
                    "catalog": PROJECT,
                    "schema": DATASET,
                    "table": "customers",
                    "column": "id",
                },
            ),
            constraint_row("customers", "PRIMARY KEY", "id"),
        ]
        with patch.object(api, "get_query_result", return_value=rows) as run_query:
            constraints = api.get_table_constraints_for_dataset(
                PROJECT, DATASET, report, location="europe-west1"
            )

        assert run_query.call_args.kwargs["location"] == "europe-west1"
        assert constraints is not None
        assert set(constraints) == {"orders", "customers"}
        pk, fk = constraints["orders"]
        assert pk.referenced_table_name is None
        assert fk.referenced_table_name == "customers"
        assert fk.referenced_column_name == "id"

    def test_constraint_query_failure_is_reported_and_returns_none(self) -> None:
        api = make_api()
        report = BigQueryV2Report()
        with patch.object(api, "get_query_result", side_effect=RuntimeError("denied")):
            assert (
                api.get_table_constraints_for_dataset(PROJECT, DATASET, report) is None
            )
        assert "Failed to retrieve table constraints for dataset" in {
            w.title for w in report.warnings
        }


class TestColumns:
    def _column_row(
        self,
        table: str,
        name: str,
        position: int,
        is_partitioning_column: str = "NO",
        **extra: Any,
    ) -> Row:
        return make_row(
            table_name=table,
            column_name=name,
            ordinal_position=position,
            field_path=name,
            is_nullable="YES",
            data_type="STRING",
            comment=None,
            is_partitioning_column=is_partitioning_column,
            clustering_ordinal_position=None,
            **extra,
        )

    @pytest.mark.parametrize("optimized", [False, True])
    def test_rows_are_grouped_per_table(self, optimized: bool) -> None:
        api = make_api()
        report = BigQueryV2Report()
        rows = [self._column_row("wide", f"c{i}", i) for i in range(3)] + [
            self._column_row("narrow", "c0", 1, is_partitioning_column="YES")
        ]
        with patch.object(api, "get_query_result", return_value=rows) as run_query:
            columns = api.get_columns_for_dataset(
                PROJECT,
                DATASET,
                column_limit=10,
                report=report,
                run_optimized_column_query=optimized,
                location="europe-west1",
            )

        assert run_query.call_args.kwargs["location"] == "europe-west1"
        assert columns is not None
        assert [c.name for c in columns["wide"]] == ["c0", "c1", "c2"]
        assert columns["narrow"][0].is_partition_column is True

    def test_column_query_failure_is_reported_and_returns_none(self) -> None:
        api = make_api()
        report = BigQueryV2Report()
        with patch.object(api, "get_query_result", side_effect=RuntimeError("denied")):
            assert (
                api.get_columns_for_dataset(
                    PROJECT, DATASET, column_limit=10, report=report
                )
                is None
            )
        assert "Failed to retrieve columns for dataset" in {
            w.title for w in report.warnings
        }

    def test_column_limit_caps_the_columns_kept_per_table(self) -> None:
        api = make_api()
        report = BigQueryV2Report()
        rows = [self._column_row("wide", f"c{i}", i) for i in range(3)]
        with patch.object(api, "get_query_result", return_value=rows):
            columns = api.get_columns_for_dataset(
                PROJECT, DATASET, column_limit=2, report=report
            )

        assert columns is not None
        assert [c.name for c in columns["wide"]] == ["c0", "c1"]

    def test_unreadable_policy_tags_column_disables_policy_tag_extraction(self) -> None:
        """An INFORMATION_SCHEMA without the policy_tags column surfaces as a
        non-iterable value; extraction must degrade rather than abort the
        dataset."""
        api = make_api()
        report = BigQueryV2Report()
        rows = [self._column_row("t", "c0", 1, policy_tags=123)]
        with (
            patch.object(api, "get_query_result", return_value=rows),
            patch.object(api, "build_policy_tag_display_name_mapping") as build_mapping,
        ):
            columns = api.get_columns_for_dataset(
                PROJECT,
                DATASET,
                column_limit=10,
                report=report,
                extract_policy_tags_from_catalog=True,
            )

        assert columns is not None and columns["t"][0].policy_tags == []
        build_mapping.assert_not_called()
        assert "Policy tags column not available in INFORMATION_SCHEMA" in {
            w.title for w in report.warnings
        }

    def test_policy_tag_failure_mid_stream_clears_raw_tags(self) -> None:
        # Tags streamed before the failure must not be emitted as raw resource names.
        api = make_api()
        report = BigQueryV2Report()
        rows = [
            self._column_row(
                "t1", "c0", 1, policy_tags=["projects/p/taxonomies/1/policyTags/2"]
            ),
            self._column_row("t2", "c0", 1, policy_tags=123),
        ]
        with (
            patch.object(api, "get_query_result", return_value=rows),
            patch.object(api, "build_policy_tag_display_name_mapping") as build_mapping,
        ):
            columns = api.get_columns_for_dataset(
                PROJECT,
                DATASET,
                column_limit=10,
                report=report,
                extract_policy_tags_from_catalog=True,
            )

        assert columns is not None
        assert columns["t1"][0].policy_tags == []
        assert columns["t2"][0].policy_tags == []
        build_mapping.assert_not_called()

    def test_policy_tags_are_resolved_to_display_names(self) -> None:
        api = make_api()
        report = BigQueryV2Report()
        tag = "projects/p/taxonomies/1/policyTags/2"
        rows = [
            self._column_row("tagged", "c0", 1, policy_tags=[tag]),
            self._column_row("plain", "c0", 1, policy_tags=None),
        ]
        with (
            patch.object(api, "get_query_result", return_value=rows),
            patch.object(
                api, "build_policy_tag_display_name_mapping", return_value={tag: "PII"}
            ),
        ):
            columns = api.get_columns_for_dataset(
                PROJECT,
                DATASET,
                column_limit=10,
                report=report,
                extract_policy_tags_from_catalog=True,
            )

        assert columns is not None
        assert columns["tagged"][0].policy_tags == ["PII"]
        assert columns["plain"][0].policy_tags == []

    def test_non_contiguous_table_rows_are_merged_and_reported(self) -> None:
        api = make_api()
        report = BigQueryV2Report()
        rows = [
            self._column_row("a", "c0", 1),
            self._column_row("b", "c0", 1),
            self._column_row("a", "c1", 2),
        ]
        with patch.object(api, "get_query_result", return_value=rows):
            columns = api.get_columns_for_dataset(
                PROJECT, DATASET, column_limit=10, report=report
            )

        assert columns is not None
        assert [c.name for c in columns["a"]] == ["c0", "c1"]
        assert "Column rows for a table were not contiguous" in {
            w.title for w in report.warnings
        }


def test_partition_info_rejects_blank_field_names() -> None:
    with pytest.raises(ValueError):
        PartitionInfo(fields=("dt", " "))


def test_dataset_metadata_batch_groups_by_location() -> None:
    """INFORMATION_SCHEMA.SCHEMATA is regional, so datasets are enriched with
    one query per location and location-less datasets default to US."""
    api = make_api()
    datasets = [
        BigqueryDataset(name="a", location="EU"),
        BigqueryDataset(name="b", location=None),
    ]
    calls: List[Dict[str, Any]] = []

    def fetch(project_id: str, location: str, names: Any) -> Dict[str, Dict[str, Any]]:
        calls.append({"location": location, "names": set(names)})
        return {name: {"description": f"{name} doc"} for name in names}

    with patch.object(api, "_fetch_dataset_metadata_batch", side_effect=fetch):
        api._enrich_datasets_with_metadata(PROJECT, datasets)

    assert calls == [
        {"location": "EU", "names": {"a"}},
        {"location": "US", "names": {"b"}},
    ]
    assert [d.comment for d in datasets] == ["a doc", "b doc"]


def test_dataset_comment_is_decoded() -> None:
    """dataset.comment reaches here as an escaped BigQuery SQL string literal."""
    api = make_api()
    datasets = [BigqueryDataset(name="a", location="US")]

    with patch.object(
        api,
        "_fetch_dataset_metadata_batch",
        return_value={"a": {"description": '"a\\nb \\"q\\""'}},
    ):
        api._enrich_datasets_with_metadata(PROJECT, datasets)

    assert datasets[0].comment == 'a\nb "q"'
