import json
from typing import List, Union
from unittest.mock import Mock

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.source.dremio.dremio_aspects import (
    DremioAspects,
    SchemaFieldTypeMapper,
)
from datahub.ingestion.source.dremio.dremio_entities import DremioGlossaryTerm
from datahub.ingestion.source.dremio.dremio_models import (
    DremioDatasetColumn,
    DremioDatasetType,
)
from datahub.metadata.schema_classes import (
    ArrayTypeClass,
    BooleanTypeClass,
    BytesTypeClass,
    ChangeTypeClass,
    DateTypeClass,
    MetadataChangeProposalClass,
    NullTypeClass,
    NumberTypeClass,
    RecordTypeClass,
    StringTypeClass,
    TimeTypeClass,
)


def _make_aspects() -> DremioAspects:
    return DremioAspects(
        platform="dremio",
        ui_url="https://dremio.example.com",
        env="PROD",
        ingest_owner=False,
    )


def _make_dataset(**kwargs):
    d = Mock()
    d.path = kwargs.get("path", ["src"])
    d.resource_name = kwargs.get("resource_name", "tbl")
    d.dataset_type = kwargs.get("dataset_type", DremioDatasetType.TABLE)
    d.description = kwargs.get("description")
    d.format_type = kwargs.get("format_type")
    d.created = kwargs.get("created", "")
    d.owner = kwargs.get("owner")
    d.owner_type = kwargs.get("owner_type")
    return d


class TestSchemaFieldTypeMapper:
    @pytest.mark.parametrize(
        "data_type, expected_class",
        [
            ("boolean", BooleanTypeClass),
            ("binary varying", BytesTypeClass),
            ("decimal", NumberTypeClass),
            ("integer", NumberTypeClass),
            ("bigint", NumberTypeClass),
            ("float", NumberTypeClass),
            ("double", NumberTypeClass),
            ("timestamp", DateTypeClass),
            ("date", DateTypeClass),
            ("time", TimeTypeClass),
            ("char", StringTypeClass),
            ("character", StringTypeClass),
            ("character varying", StringTypeClass),
            ("row", RecordTypeClass),
            ("struct", RecordTypeClass),
            ("list", RecordTypeClass),
            ("map", RecordTypeClass),
            ("array", ArrayTypeClass),
        ],
    )
    def test_known_type_mapping(self, data_type, expected_class):
        field_type = SchemaFieldTypeMapper.get_field_type(data_type)
        assert isinstance(field_type.schema_field_type.type, expected_class)
        assert field_type.native_data_type == data_type

    def test_unknown_type_falls_back_to_null(self):
        field_type = SchemaFieldTypeMapper.get_field_type("jsonb")
        assert isinstance(field_type.schema_field_type.type, NullTypeClass)
        assert field_type.native_data_type == "jsonb"

    def test_empty_type_falls_back_to_null(self):
        field_type = SchemaFieldTypeMapper.get_field_type("")
        assert isinstance(field_type.schema_field_type.type, NullTypeClass)
        assert field_type.native_data_type == "NULL"

    def test_data_size_appended_to_native_type(self):
        field_type = SchemaFieldTypeMapper.get_field_type(
            "character varying", data_size=255
        )
        assert field_type.native_data_type == "character varying(255)"

    def test_data_size_none_omitted(self):
        field_type = SchemaFieldTypeMapper.get_field_type("integer", data_size=None)
        assert field_type.native_data_type == "integer"

    def test_type_lookup_is_case_insensitive(self):
        """The mapper lowercases input before lookup, so uppercase types resolve correctly."""
        field_type = SchemaFieldTypeMapper.get_field_type("INTEGER")
        assert isinstance(field_type.schema_field_type.type, NumberTypeClass)


class TestDremioAspectsExternalUrl:
    @pytest.fixture
    def aspects(self):
        return DremioAspects(
            platform="dremio",
            ui_url="https://dremio.example.com",
            env="PROD",
            ingest_owner=False,
        )

    def _make_dataset(self, path, resource_name, dataset_type=DremioDatasetType.TABLE):
        d = Mock()
        d.path = path
        d.resource_name = resource_name
        d.dataset_type = dataset_type
        return d

    def test_physical_table_uses_source_prefix(self, aspects):
        dataset = self._make_dataset(["mysource", "myschema"], "mytable")
        url = aspects._create_external_url(dataset)
        assert url.startswith("https://dremio.example.com/source/")
        assert '"mytable"' in url

    def test_view_uses_space_prefix(self, aspects):
        dataset = self._make_dataset(
            ["myspace", "folder"], "myview", DremioDatasetType.VIEW
        )
        url = aspects._create_external_url(dataset)
        assert url.startswith("https://dremio.example.com/space/")

    def test_home_path_uses_home_prefix(self, aspects):
        dataset = self._make_dataset(["@john.doe", "analysis"], "report")
        url = aspects._create_external_url(dataset)
        assert url.startswith("https://dremio.example.com/home/")

    def test_single_level_path(self, aspects):
        dataset = self._make_dataset(["mysource"], "mytable")
        url = aspects._create_external_url(dataset)
        assert url == 'https://dremio.example.com/source/"mysource"/"mytable"'

    def test_multi_level_path_correctly_quoted(self, aspects):
        dataset = self._make_dataset(["source", "folder1", "folder2"], "table")
        url = aspects._create_external_url(dataset)
        assert (
            url
            == 'https://dremio.example.com/source/"source"/"folder1"."folder2"."table"'
        )


class TestDremioAspectsDatasetProperties:
    """Tests for _create_dataset_properties() — custom_properties and timestamp handling."""

    def test_format_type_emitted_in_custom_properties(self):
        aspects = _make_aspects()
        dataset = _make_dataset(
            path=["src", "schema"],
            resource_name="tbl",
            format_type="PARQUET",
        )
        props = aspects._create_dataset_properties(dataset)
        assert props.customProperties is not None
        assert props.customProperties.get("format_type") == "PARQUET"

    def test_no_format_type_omits_custom_properties(self):
        aspects = _make_aspects()
        dataset = _make_dataset(format_type=None)
        props = aspects._create_dataset_properties(dataset)
        assert not props.customProperties

    def test_valid_created_timestamp_parsed(self):
        aspects = _make_aspects()
        dataset = _make_dataset(created="2024-06-15 12:30:45.000")
        props = aspects._create_dataset_properties(dataset)
        assert props.created is not None
        assert props.created.time > 0

    def test_empty_created_produces_no_timestamp(self):
        aspects = _make_aspects()
        dataset = _make_dataset(created="")
        props = aspects._create_dataset_properties(dataset)
        assert props.created is None

    def test_malformed_created_produces_no_timestamp(self):
        aspects = _make_aspects()
        dataset = _make_dataset(created="not-a-date")
        props = aspects._create_dataset_properties(dataset)
        assert props.created is None

    def test_qualified_name_includes_full_path(self):
        aspects = _make_aspects()
        dataset = _make_dataset(path=["db", "schema"], resource_name="orders")
        props = aspects._create_dataset_properties(dataset)
        assert props.qualifiedName == "db.schema.orders"


class TestDremioAspectsViewProperties:
    """_create_view_properties is Optional[...]; the caller in
    populate_dataset_mcp must not wrap a None into an MCP."""

    def test_view_with_sql_definition_returns_view_properties(self):
        aspects = _make_aspects()
        dataset = _make_dataset(dataset_type=DremioDatasetType.VIEW)
        dataset.sql_definition = "SELECT 1"
        view_props = aspects._create_view_properties(dataset)
        assert view_props is not None
        assert view_props.viewLogic == "SELECT 1"
        assert view_props.viewLanguage == "SQL"
        assert view_props.materialized is False

    def test_view_without_sql_definition_returns_none(self):
        aspects = _make_aspects()
        dataset = _make_dataset(dataset_type=DremioDatasetType.VIEW)
        dataset.sql_definition = ""
        assert aspects._create_view_properties(dataset) is None


def test_schema_field_keeps_native_type_and_nullability():
    field = _make_aspects()._create_schema_field(
        DremioDatasetColumn(
            name="col_a",
            ordinal_position=1,
            is_nullable="YES",
            data_type="character varying",
            column_size=255,
        )
    )
    assert isinstance(field.type.type, StringTypeClass)
    assert field.nativeDataType == "character varying(255)"
    assert field.nullable is True


class TestDremioAspectsGlossaryTerms:
    """Dremio tags become entity-level glossary terms. They must be patched in
    scoped to Dremio, so terms from the UI or other sources survive a run."""

    DATASET_URN = "urn:li:dataset:(urn:li:dataPlatform:dremio,space.tbl,PROD)"

    def _glossary_mcps(
        self, glossary_terms: List[DremioGlossaryTerm]
    ) -> List[Union[MetadataChangeProposalClass, MetadataChangeProposalWrapper]]:
        dataset = _make_dataset()
        dataset.glossary_terms = glossary_terms
        dataset.columns = []
        dataset.sql_definition = None
        return [
            wu.metadata
            for wu in _make_aspects().populate_dataset_mcp(self.DATASET_URN, dataset)
            if isinstance(
                wu.metadata,
                (MetadataChangeProposalClass, MetadataChangeProposalWrapper),
            )
            and wu.metadata.aspectName == "glossaryTerms"
        ]

    def test_terms_are_patched_scoped_to_dremio(self) -> None:
        terms = [DremioGlossaryTerm("finance"), DremioGlossaryTerm("pii")]
        mcps = self._glossary_mcps(terms)

        assert len(mcps) == 1
        mcp = mcps[0]
        assert isinstance(mcp, MetadataChangeProposalClass)
        assert mcp.changeType == ChangeTypeClass.PATCH
        assert mcp.aspect is not None
        *remove_ops, add_op = json.loads(mcp.aspect.value)["patch"]
        assert add_op["path"] == "/terms/urn:li:dataPlatform:dremio"
        assert set(add_op["value"]) == {term.urn for term in terms}
        # Copies left unattributed by earlier full-aspect writes are removed.
        assert {op["path"] for op in remove_ops} == {
            f"/terms//{term.urn}" for term in terms
        }

    def test_no_terms_emits_nothing(self) -> None:
        assert self._glossary_mcps([]) == []
