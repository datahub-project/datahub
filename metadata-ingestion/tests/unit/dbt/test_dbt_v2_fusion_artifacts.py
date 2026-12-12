"""dbt v2 (Fusion) artifact compatibility.

dbt Core writes lowercase statuses (``success``/``pass``/``error``) and a ``data_type: null``
column key. dbt v2 (Fusion) capitalizes the statuses and omits ``data_type`` entirely, which used
to turn passing tests into failures and drop nodes with a ``KeyError``.
"""

from __future__ import annotations

from datahub.ingestion.source.dbt.dbt_core import (
    DBTRunMetadata,
    DBTRunResult,
    _parse_model_run,
    _parse_test_result,
    extract_contract_columns,
    get_columns,
)
from datahub.ingestion.source.dbt.dbt_tests import (
    ContractRunClassification,
    DBTTestResult,
    _map_dbt_freshness_status,
    _map_dbt_test_status,
    classify_contract_model_run,
)
from datahub.metadata.schema_classes import (
    AssertionResultSeverityClass,
    AssertionResultTypeClass,
)


def _run_metadata() -> DBTRunMetadata:
    return DBTRunMetadata.model_validate(
        {
            "dbt_schema_version": "https://schemas.getdbt.com/dbt/run-results/v6.json",
            "dbt_version": "2.0.12",
            "generated_at": "2026-12-03T09:00:00.000000Z",
            "invocation_id": "inv-1",
        }
    )


class TestRunResultStatus:
    def test_capitalized_status_is_normalized(self):
        result = DBTRunResult.model_validate(
            {
                "unique_id": "test.pkg.my_test",
                "status": "Pass",
                "timing": [
                    {
                        "name": "execute",
                        "started_at": "2026-12-03T09:00:01Z",
                        "completed_at": "2026-12-03T09:00:02Z",
                    }
                ],
            }
        )
        assert result.status == "pass"
        assert result.has_success_status()

    def test_skipped_status_is_normalized(self):
        result = DBTRunResult.model_validate(
            {"unique_id": "test.pkg.my_test", "status": " Skipped ", "timing": []}
        )
        assert result.status == "skipped"

    def test_lowercase_status_is_unchanged(self):
        result = DBTRunResult.model_validate(
            {"unique_id": "test.pkg.my_test", "status": "success", "timing": []}
        )
        assert result.status == "success"
        assert result.has_success_status()


class TestParseModelRun:
    def test_capitalized_success_produces_model_performance(self):
        result = DBTRunResult.model_validate(
            {
                "unique_id": "model.pkg.my_model",
                "status": "Success",
                "timing": [
                    {
                        "name": "execute",
                        "started_at": "2026-12-03T09:00:01.000000Z",
                        "completed_at": "2026-12-03T09:00:05.000000Z",
                    }
                ],
            }
        )
        performance = _parse_model_run(
            _run_metadata(), result, allow_missing_timing=True
        )
        assert performance is not None
        assert performance.is_success()

    def test_non_terminal_status_is_ignored(self):
        result = DBTRunResult.model_validate(
            {"unique_id": "model.pkg.my_model", "status": "Warn", "timing": []}
        )
        assert _parse_model_run(_run_metadata(), result) is None


class TestParseTestResult:
    def test_passing_v2_test_is_not_a_failure(self):
        result = DBTRunResult.model_validate(
            {
                "unique_id": "test.pkg.my_test",
                "status": "Pass",
                "timing": [],
                "failures": 0,
                "message": "OK",
            }
        )
        parsed = _parse_test_result(_run_metadata(), result)
        assert parsed is not None
        assert parsed.status == "pass"
        assert parsed.has_success_status()
        assert parsed.native_results == {}

    def test_skipped_v2_test_produces_no_result(self):
        result = DBTRunResult.model_validate(
            {"unique_id": "test.pkg.my_test", "status": "Skipped", "timing": []}
        )
        assert _parse_test_result(_run_metadata(), result) is None


class TestStatusMapping:
    def test_capitalized_test_statuses_map_like_lowercase(self):
        for status in ("Pass", "PASS", "pass"):
            assert _map_dbt_test_status(status, False) == (
                AssertionResultTypeClass.SUCCESS,
                None,
            )
        for status in ("Warn", "WARN"):
            assert (
                _map_dbt_test_status(status, False)[0]
                == AssertionResultTypeClass.SUCCESS
            )
            assert (
                _map_dbt_test_status(status, True)[0]
                == AssertionResultTypeClass.FAILURE
            )
        for status in ("Fail", "FAIL"):
            assert _map_dbt_test_status(status, False) == (
                AssertionResultTypeClass.FAILURE,
                AssertionResultSeverityClass.HIGH,
            )
        for status in ("Error", "Runtime Error"):
            assert _map_dbt_test_status(status, False) == (
                AssertionResultTypeClass.ERROR,
                None,
            )

    def test_capitalized_freshness_statuses_map_like_lowercase(self):
        assert (
            _map_dbt_freshness_status("Pass", False)[0]
            == AssertionResultTypeClass.SUCCESS
        )
        assert (
            _map_dbt_freshness_status("Warn", False)[0]
            == AssertionResultTypeClass.SUCCESS
        )
        assert (
            _map_dbt_freshness_status("Error", False)[0]
            == AssertionResultTypeClass.FAILURE
        )
        assert (
            _map_dbt_freshness_status("Runtime Error", False)[0]
            == AssertionResultTypeClass.ERROR
        )

    def test_capitalized_contract_run_status_is_classified(self):
        assert (
            classify_contract_model_run("Success", None)
            == ContractRunClassification.SUCCESS
        )

    def test_test_result_dataclass_normalizes_capitalized_status(self):
        # dbt Cloud's Discovery API feeds DBTTestResult directly, bypassing DBTRunResult.
        parsed = DBTTestResult(
            invocation_id="inv-1",
            status="Pass",
            execution_time=None,  # type: ignore[arg-type]
            native_results={},
        )
        assert parsed.status == "pass"
        assert parsed.has_success_status()


class TestColumnParsing:
    def test_missing_data_type_key_does_not_drop_the_node(self):
        """dbt v2 omits ``data_type``; dbt Core writes it as null."""
        manifest_node = {
            "columns": {
                "id": {"name": "id", "description": "Primary key."},
                "amount": {"name": "amount", "description": "", "data_type": None},
            }
        }
        columns = get_columns("model.pkg.my_model", None, manifest_node, "")
        assert [column.name for column in columns] == ["id", "amount"]
        # An unknown type stays empty rather than raising.
        assert all(column.data_type == "" for column in columns)

    def test_missing_column_name_falls_back_to_the_mapping_key(self):
        """Both column readers take the name from the key when the value omits it."""
        manifest_node = {
            "columns": {
                "id": {"description": "Primary key."},
                "amount": {"data_type": "int"},
            }
        }
        columns = get_columns("model.pkg.my_model", None, manifest_node, "")
        assert [column.name for column in columns] == ["id", "amount"]

        contract_columns = extract_contract_columns(manifest_node, "")
        assert [column.name for column in contract_columns] == ["id", "amount"]
        assert contract_columns[1].data_type == "int"

    def test_catalog_data_type_is_kept(self):
        manifest_node = {"columns": {"id": {"name": "id", "description": ""}}}
        catalog_node = {
            "columns": {"id": {"name": "id", "type": "INTEGER", "index": 0}}
        }
        columns = get_columns("model.pkg.my_model", catalog_node, manifest_node, "")
        assert columns[0].data_type == "INTEGER"
