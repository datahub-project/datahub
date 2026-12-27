from typing import Any, Dict, List
from unittest.mock import MagicMock

import pytest
from google.api_core.exceptions import BadRequest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.registry import PluginRegistry
from datahub.ingestion.glossary import classification_mixin
from datahub.ingestion.glossary.classification_mixin import (
    ClassificationHandler,
    ClassificationSourceConfigMixin,
    classification_workunit_processor,
)
from datahub.ingestion.glossary.classification_types import (
    ColumnInfo,
    DebugInfo,
    InfotypeProposal,
)
from datahub.ingestion.glossary.classifier import (
    ClassificationConfig,
    Classifier,
    DynamicTypedClassifierConfig,
)
from datahub.ingestion.source.bigquery_v2.bigquery_data_reader import (
    BigQueryDataReader,
)
from datahub.ingestion.source.bigquery_v2.bigquery_report import BigQueryV2Report
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    OtherSchema,
    SchemaField,
    SchemaFieldDataType,
    SchemaMetadata,
    StringType,
)


def test_no_sample_percentage_means_no_query_is_issued() -> None:
    client = MagicMock()
    reader = BigQueryDataReader.create(client)

    assert reader.get_sample_data_for_table(["p", "d", "t"], 100) == {}
    client.query_and_wait.assert_not_called()


def test_sample_uses_tablesample_with_percentage_and_returns_column_lists() -> None:
    client = MagicMock()
    df = client.query_and_wait.return_value.to_dataframe.return_value
    df.to_dict.return_value = {"id": [1, 2], "name": ["a", "b"]}
    reader = BigQueryDataReader(client)

    sample = reader.get_sample_data_for_table(
        ["my-project", "my_dataset", "my_table"], 100, sample_size_percent=0.005
    )

    assert sample == {"id": [1, 2], "name": ["a", "b"]}
    sql = client.query_and_wait.call_args.args[0]
    assert "`my-project.my_dataset.my_table`" in sql
    assert "TABLESAMPLE SYSTEM (0.50000000 percent)" in sql
    df.to_dict.assert_called_once_with(orient="list")


def test_classification_does_not_send_a_sample_percentage_above_100() -> None:
    client = MagicMock()
    valid = MagicMock()
    valid.to_dataframe.return_value.to_dict.return_value = {"column": [1]}

    def query(sql: str) -> MagicMock:
        if "TABLESAMPLE SYSTEM (" in sql:
            percent = float(sql.split("TABLESAMPLE SYSTEM (")[1].split()[0])
            if percent > 100:
                raise BadRequest("TABLESAMPLE percentage exceeds 100")
        return valid

    client.query_and_wait.side_effect = query
    sample = BigQueryDataReader(client).get_sample_data_for_table(
        ["my-project", "my_dataset", "events"], sample_size=120, sample_size_percent=1.2
    )
    assert sample == {"column": [1]}
    client.query_and_wait.assert_called_once_with(
        "SELECT * FROM `my-project.my_dataset.events` LIMIT 120"
    )


def test_full_sample_percentage_uses_limit() -> None:
    client = MagicMock()
    BigQueryDataReader(client).get_sample_data_for_table(
        ["p", "d", "t"], sample_size=100, sample_size_percent=1.0
    )

    client.query_and_wait.assert_called_once_with("SELECT * FROM `p.d.t` LIMIT 100")


class EmailValueClassifier(Classifier):
    @classmethod
    def create(cls, config_dict: Dict[str, Any]) -> "EmailValueClassifier":
        return cls()

    def classify(self, columns: List[ColumnInfo]) -> List[ColumnInfo]:
        for column in columns:
            if "person@example.com" in column.values:
                column.infotype_proposals = [
                    InfotypeProposal("Email", 1.0, DebugInfo())
                ]
        return columns


def test_small_table_classification_emits_value_based_glossary_term(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registry = PluginRegistry[Classifier]()
    registry.register("email_value_test", EmailValueClassifier)
    monkeypatch.setattr(classification_mixin, "classifier_registry", registry)
    config = ClassificationSourceConfigMixin(
        classification=ClassificationConfig(
            enabled=True,
            max_workers=1,
            sample_size=100,
            classifiers=[DynamicTypedClassifierConfig(type="email_value_test")],
        )
    )
    report = BigQueryV2Report()
    handler = ClassificationHandler(config, report)
    client = MagicMock()
    valid = MagicMock()
    valid.to_dataframe.return_value.to_dict.return_value = {
        "col_a": ["person@example.com"]
    }

    def query(sql: str) -> MagicMock:
        if "TABLESAMPLE SYSTEM (120.00000000 percent)" in sql:
            raise BadRequest("TABLESAMPLE percentage exceeds 100")
        return valid

    client.query_and_wait.side_effect = query
    schema = SchemaMetadata(
        schemaName="events",
        platform="urn:li:dataPlatform:bigquery",
        version=0,
        hash="",
        platformSchema=OtherSchema(rawSchema=""),
        fields=[
            SchemaField(
                fieldPath="col_a",
                type=SchemaFieldDataType(type=StringType()),
                nativeDataType="STRING",
            )
        ],
    )
    workunit = MetadataChangeProposalWrapper(
        entityUrn="urn:li:dataset:(urn:li:dataPlatform:bigquery,p.d.events,PROD)",
        aspect=schema,
    ).as_workunit()

    [emitted] = classification_workunit_processor(
        [workunit],
        handler,
        BigQueryDataReader(client),
        ["p", "d", "events"],
        data_reader_kwargs={"sample_size_percent": 1.2},
    )
    emitted_schema = emitted.get_aspect_of_type(SchemaMetadata)
    assert emitted_schema is not None
    glossary_terms = emitted_schema.fields[0].glossaryTerms
    term_urns = [term.urn for term in glossary_terms.terms] if glossary_terms else []
    assert (report.num_tables_fetch_sample_values_failed, term_urns) == (
        0,
        ["urn:li:glossaryTerm:Email"],
    )


def test_close_releases_client() -> None:
    client = MagicMock()
    BigQueryDataReader(client).close()
    client.close.assert_called_once()
