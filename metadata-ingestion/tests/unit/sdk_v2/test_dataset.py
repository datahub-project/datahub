import pathlib
from datetime import datetime, timezone
from typing import List, Optional, Tuple

import pytest

import datahub.metadata.schema_classes as models
from datahub.emitter.mcp_builder import SchemaKey
from datahub.errors import SchemaFieldKeyError
from datahub.ingestion.source.common.subtypes import DatasetSubTypes
from datahub.metadata.urns import (
    CorpGroupUrn,
    CorpUserUrn,
    DatasetUrn,
    DomainUrn,
    GlossaryTermUrn,
    OwnershipTypeUrn,
    TagUrn,
    Urn,
)
from datahub.sdk._attribution import KnownAttribution, change_default_attribution
from datahub.sdk._shared import UrnOrStr
from datahub.sdk.dataset import Dataset
from datahub.testing.sdk_v2_helpers import assert_entity_golden

_GOLDEN_DIR = pathlib.Path(__file__).parent / "dataset_golden"


def test_dataset_basic(pytestconfig: pytest.Config) -> None:
    d = Dataset(
        platform="bigquery",
        name="proj.dataset.table",
        subtype=DatasetSubTypes.TABLE,
        schema=[
            ("field1", "string", "field1 description"),
            ("field2", "int64", "field2 description"),
        ],
    )

    # Check urn setup.
    assert Dataset.get_urn_type() == DatasetUrn
    assert isinstance(d.urn, DatasetUrn)
    assert (
        str(d.urn)
        == "urn:li:dataset:(urn:li:dataPlatform:bigquery,proj.dataset.table,PROD)"
    )
    assert str(d.urn) in repr(d)

    # Check most attributes.
    assert d.platform is not None
    assert d.platform.platform_name == "bigquery"
    assert d.platform_instance is None
    assert d.browse_path is None
    assert d.tags is None
    assert d.terms is None
    assert d.created is None
    assert d.last_modified is None
    assert d.description is None
    assert d.custom_properties == {}
    assert d.domain is None
    assert d.view_definition is None

    # TODO: The column descriptions should go in the editable fields, since we're not in ingestion mode.
    assert len(d.schema) == 2
    assert d["field1"].description == "field1 description"

    with pytest.raises(SchemaFieldKeyError, match=r"Field .* not found"):
        d["should_be_missing"]

    with pytest.raises(AttributeError):
        assert d.extra_attribute  # type: ignore
    with pytest.raises(AttributeError):
        d.extra_attribute = "slots should reject extra fields"  # type: ignore
    with pytest.raises(AttributeError):
        # This should fail. Eventually we should make it suggest calling set_owners instead.
        d.owners = []  # type: ignore

    assert_entity_golden(d, _GOLDEN_DIR / "test_dataset_basic_golden.json")


def _build_complex_dataset() -> Dataset:
    schema = SchemaKey(
        platform="snowflake",
        instance="my_instance",
        database="MY_DB",
        schema="MY_SCHEMA",
    )
    db = schema.parent_key()
    assert db is not None

    created = datetime(2025, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    updated = datetime(2025, 1, 9, 3, 4, 6, tzinfo=timezone.utc)

    d = Dataset(
        platform=schema.platform,
        platform_instance=schema.instance,
        name="my_db.my_schema.my_table",
        parent_container=schema,
        subtype=DatasetSubTypes.TABLE,
        schema=[
            ("field1", "string"),
            ("field2", "int64", "field2 description"),
        ],
        display_name="MY_TABLE",
        qualified_name="MY_DB.MY_SCHEMA.MY_TABLE",
        created=created,
        last_modified=updated,
        custom_properties={
            "key1": "value1",
            "key2": "value2",
        },
        description="test",
        external_url="https://example.com",
        owners=[
            CorpUserUrn("admin@datahubproject.io"),
        ],
        links=[
            "https://example.com/doc1",
            ("https://example.com/doc2", "Documentation 2"),
        ],
        tags=[
            TagUrn("tag1"),
            TagUrn("tag2"),
        ],
        terms=[
            GlossaryTermUrn("AccountBalance"),
        ],
        domain=DomainUrn("Marketing"),
        view_definition="SELECT * FROM my_db.my_schema.my_other_table",
    )

    assert d.platform is not None
    assert d.platform.platform_name == "snowflake"
    assert d.platform_instance is not None
    assert (
        str(d.platform_instance)
        == "urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,my_instance)"
    )
    assert schema.parent_key() is not None
    assert d.browse_path == [
        d.platform_instance,
        db.as_urn_typed(),
        schema.as_urn_typed(),
    ]

    # Properties.
    assert d.description == "test"
    assert d.display_name == "MY_TABLE"
    assert d.qualified_name == "MY_DB.MY_SCHEMA.MY_TABLE"
    assert d.external_url == "https://example.com"
    assert d.created == created
    assert d.last_modified == updated
    assert d.custom_properties == {"key1": "value1", "key2": "value2"}
    assert d.view_definition is not None
    assert d.view_definition.viewLogic == "SELECT * FROM my_db.my_schema.my_other_table"

    # Check standard aspects.
    assert d.subtype == "Table"
    assert d.owners is not None and len(d.owners) == 1
    assert d.links is not None and len(d.links) == 2
    assert d.tags is not None and len(d.tags) == 2
    assert d.terms is not None and len(d.terms) == 1
    assert d.domain == DomainUrn("Marketing")

    assert len(d.schema) == 2

    # Schema field description.
    assert d["field1"].description is None
    assert d["field2"].description == "field2 description"
    d["field1"].set_description("field1 description")
    assert d["field1"].description == "field1 description"

    # Schema field tags.
    assert d["field1"].tags is None
    d["field1"].set_tags([TagUrn("field1_tag1"), TagUrn("field1_tag2")])
    assert d["field1"].tags is not None
    assert len(d["field1"].tags) == 2

    # Schema field terms.
    assert d["field2"].terms is None
    d["field2"].set_terms(
        [GlossaryTermUrn("field2_term1"), GlossaryTermUrn("field2_term2")]
    )
    assert d["field2"].terms is not None
    assert len(d["field2"].terms) == 2

    # Add assertions for links
    assert d.links is not None
    assert len(d.links) == 2
    assert d.links[0].url == "https://example.com/doc1"
    assert d.links[1].url == "https://example.com/doc2"

    return d


def test_dataset_complex() -> None:
    d = _build_complex_dataset()
    assert_entity_golden(d, _GOLDEN_DIR / "test_dataset_complex_golden.json")


def test_dataset_ingestion() -> None:
    with change_default_attribution(KnownAttribution.INGESTION):
        d = _build_complex_dataset()
        assert_entity_golden(d, _GOLDEN_DIR / "test_dataset_ingestion_golden.json")


def _tag_names(tags: Optional[List[models.TagAssociationClass]]) -> List[str]:
    if tags is None:
        return []
    return [TagUrn(t.tag).name for t in tags]


def test_tags_add_remove() -> None:
    d = Dataset(
        platform="bigquery",
        name="proj.dataset.table",
        schema=[
            ("field1", "string"),
            ("field2", "int64", "field2 description"),
        ],
        tags=[TagUrn("tag1"), TagUrn("tag2")],
    )
    d["field1"].set_tags([TagUrn("field1_tag1"), TagUrn("field1_tag2")])

    # For each loop - the second iteration should be a no-op.

    # Test tag add/remove flows.
    assert _tag_names(d.tags) == ["tag1", "tag2"]
    for _ in range(2):
        d.add_tag(TagUrn("tag3"))
        assert _tag_names(d.tags) == ["tag1", "tag2", "tag3"]
    for _ in range(2):
        d.remove_tag(TagUrn("tag1"))
        assert _tag_names(d.tags) == ["tag2", "tag3"]

    # Test field tag add/remove flows.
    field = d["field1"]
    assert _tag_names(field.tags) == ["field1_tag1", "field1_tag2"]
    for _ in range(2):
        field.add_tag(TagUrn("field1_tag3"))
        assert _tag_names(field.tags) == ["field1_tag1", "field1_tag2", "field1_tag3"]
    for _ in range(2):
        field.remove_tag(TagUrn("field1_tag1"))
        assert _tag_names(field.tags) == ["field1_tag2", "field1_tag3"]

    assert_entity_golden(d, _GOLDEN_DIR / "test_tags_add_remove_golden.json")


# TODO: We should have add/remove/set tests where there's tags/terms
# in both base and editable entries for a schema field.


def _term_names(
    terms: Optional[List[models.GlossaryTermAssociationClass]],
) -> List[str]:
    if terms is None:
        return []
    return [GlossaryTermUrn(t.urn).name for t in terms]


def test_terms_add_remove() -> None:
    d = Dataset(
        platform="bigquery",
        name="proj.dataset.table",
        schema=[
            ("field1", "string"),
            ("field2", "int64", "field2 description"),
        ],
        terms=[GlossaryTermUrn("AccountBalance")],
    )
    d["field2"].set_terms(
        [GlossaryTermUrn("field2_term1"), GlossaryTermUrn("field2_term2")]
    )

    # Test term add/remove flows.
    assert _term_names(d.terms) == ["AccountBalance"]
    for _ in range(2):
        d.add_term(GlossaryTermUrn("Sensitive"))
        assert _term_names(d.terms) == ["AccountBalance", "Sensitive"]
    for _ in range(2):
        d.remove_term(GlossaryTermUrn("AccountBalance"))
        assert _term_names(d.terms) == ["Sensitive"]

    # Test field term add/remove flows.
    field = d["field2"]
    assert _term_names(field.terms) == ["field2_term1", "field2_term2"]
    for _ in range(2):
        field.add_term(GlossaryTermUrn("PII"))
        assert _term_names(field.terms) == ["field2_term1", "field2_term2", "PII"]
    for _ in range(2):
        field.remove_term(GlossaryTermUrn("field2_term1"))
        assert _term_names(field.terms) == ["field2_term2", "PII"]

    assert_entity_golden(d, _GOLDEN_DIR / "test_terms_add_remove_golden.json")


def _owner_names(owners: Optional[List[models.OwnerClass]]) -> List[Tuple[Urn, str]]:
    if owners is None:
        return []
    return [(Urn.from_string(o.owner), o.typeUrn or str(o.type)) for o in owners]


def test_owners_add_remove() -> None:
    admin = CorpUserUrn("admin@datahubproject.io")
    group = CorpGroupUrn("group@datahubproject.io")

    business = models.OwnershipTypeClass.BUSINESS_OWNER
    technical = models.OwnershipTypeClass.TECHNICAL_OWNER
    custom = OwnershipTypeUrn("urn:li:ownershipType:custom_1")

    d = Dataset(
        platform="redshift",
        name="db.schema.table",
        owners=[
            (admin, business),
            (group, technical),
        ],
    )
    assert _owner_names(d.owners) == [
        (admin, business),
        (group, technical),
    ]

    # Add the admin as a technical owner.
    for _ in range(2):
        d.add_owner(admin)
        assert _owner_names(d.owners) == [
            (admin, business),
            (group, technical),
            (admin, technical),
        ]

    # Add the admin as a custom owner.
    for _ in range(2):
        d.add_owner((admin, custom))
        assert _owner_names(d.owners) == [
            (admin, business),
            (group, technical),
            (admin, technical),
            (admin, str(custom)),
        ]

    # Type-specific removal.
    for _ in range(2):
        d.remove_owner((admin, technical))
        assert _owner_names(d.owners) == [
            (admin, business),
            (group, technical),
            (admin, str(custom)),
        ]

    # This should remove both admin owner types.
    for _ in range(2):
        d.remove_owner(admin)
        assert _owner_names(d.owners) == [(group, technical)]

    assert_entity_golden(d, _GOLDEN_DIR / "test_owners_add_remove_golden.json")


def test_browse_path() -> None:
    schema = SchemaKey(
        platform="snowflake",
        database="MY_DB",
        schema="MY_SCHEMA",
    )
    db = schema.parent_key()
    assert db is not None

    path: List[UrnOrStr] = [
        "Folders",
        db.as_urn_typed(),
        "Subfolder",
        schema.as_urn_typed(),
    ]
    d = Dataset(
        platform="snowflake",
        name="MY_DB.MY_SCHEMA.MY_TABLE",
        parent_container=path,
    )
    assert d.parent_container == schema.as_urn_typed()
    assert d.browse_path == path

    assert_entity_golden(d, _GOLDEN_DIR / "test_browse_path_golden.json")


def test_links_add_remove() -> None:
    d = Dataset(
        platform="bigquery",
        name="proj.dataset.table",
        schema=[
            ("field1", "string"),
            ("field2", "int64", "field2 description"),
        ],
        links=[
            "https://example.com/doc1",
            ("https://example.com/doc2", "Documentation 2"),
        ],
    )

    # Test initial state
    assert d.links is not None
    assert len(d.links) == 2
    assert d.links[0].url == "https://example.com/doc1"
    assert d.links[0].description == "https://example.com/doc1"
    assert d.links[1].url == "https://example.com/doc2"
    assert d.links[1].description == "Documentation 2"

    # Test link add/remove flows
    for _ in range(2):  # Second iteration should be a no-op
        d.add_link(("https://example.com/doc3", "Documentation 3"))
        assert len(d.links) == 3
        assert d.links[2].url == "https://example.com/doc3"
        assert d.links[2].description == "Documentation 3"

    for _ in range(2):  # Second iteration should be a no-op
        d.remove_link("https://example.com/doc1")
        assert len(d.links) == 2
        assert d.links[0].url == "https://example.com/doc2"
        assert d.links[1].url == "https://example.com/doc3"

    assert_entity_golden(d, _GOLDEN_DIR / "test_links_add_remove_golden.json")


def test_structured_properties() -> None:
    """
    Test structured properties initialization and manipulation
    """
    # Test initialization with structured properties
    d1 = Dataset(
        platform="bigquery",
        name="proj.dataset.table",
        structured_properties={
            "urn:li:structuredProperty:sp1": ["value1"],
            "urn:li:structuredProperty:sp2": ["value2"],
        },
    )

    # Verify initialization
    assert d1.structured_properties is not None
    assert len(d1.structured_properties) == 2

    # Test adding/updating via set_structured_property
    d2 = Dataset(platform="bigquery", name="proj.dataset.table2")

    # Add first property
    d2.set_structured_property("urn:li:structuredProperty:sp1", ["value1"])

    # Add second property
    d2.set_structured_property("urn:li:structuredProperty:sp2", ["value2"])

    # Update first property
    d2.set_structured_property("urn:li:structuredProperty:sp1", ["updated_value"])

    # Verify properties
    assert d2.structured_properties is not None
    assert len(d2.structured_properties) == 2

    # Check final state
    sp_dict = {prop.propertyUrn: prop.values for prop in d2.structured_properties}

    assert sp_dict == {
        "urn:li:structuredProperty:sp1": ["updated_value"],
        "urn:li:structuredProperty:sp2": ["value2"],
    }

    assert_entity_golden(
        d2, _GOLDEN_DIR / "test_structured_properties_golden.json", ["time"]
    )


def test_set_structured_property_drops_previous_writers_attribution() -> None:
    d = Dataset(platform="bigquery", name="proj.dataset.table")
    d.set_structured_property("urn:li:structuredProperty:sp1", ["value1"])
    assert d.structured_properties
    d.structured_properties[0].attribution = models.MetadataAttributionClass(
        source="urn:li:dataHubAction:other", actor="urn:li:corpuser:other", time=1
    )

    d.set_structured_property("urn:li:structuredProperty:sp1", ["value2"])

    assert d.structured_properties[0].values == ["value2"]
    assert d.structured_properties[0].attribution is None


def test_view_definition_auto_parses_lineage() -> None:
    """
    When view_definition is set, lineage should be auto-parsed by default.
    """
    view = Dataset(
        platform="snowflake",
        name="db.schema.my_view",
        view_definition="SELECT id, name FROM db.schema.source_table WHERE active = true",
        schema=[
            ("id", "int64"),
            ("name", "string"),
        ],
    )

    # Auto-parsing should happen by default
    assert view.view_definition is not None
    assert "source_table" in view.view_definition.viewLogic
    assert view.upstreams is not None
    assert len(view.upstreams.upstreams) == 1
    # Check the full URN contains the fully-qualified table name
    assert (
        view.upstreams.upstreams[0].dataset
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.source_table,PROD)"
    )


def test_view_definition_auto_parses_lineage_cross_database() -> None:
    """
    When view_definition is set, lineage should handle cross-database references properly.
    """
    view = Dataset(
        platform="snowflake",
        name="db.schema.my_view",
        view_definition="SELECT id, name FROM another_db.another_schema.source_table WHERE active = true",
        schema=[
            ("id", "int64"),
            ("name", "string"),
        ],
    )

    # Auto-parsing should happen by default
    assert view.view_definition is not None
    assert "source_table" in view.view_definition.viewLogic
    assert view.upstreams is not None
    assert len(view.upstreams.upstreams) == 1
    # Verify cross-database reference is preserved with full path
    assert (
        view.upstreams.upstreams[0].dataset
        == "urn:li:dataset:(urn:li:dataPlatform:snowflake,another_db.another_schema.source_table,PROD)"
    )


def test_view_definition_with_multiple_sources() -> None:
    """Multiple upstream tables should be extracted from JOINs."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.joined_view",
        view_definition="""
            SELECT u.id, u.name, o.order_id
            FROM db.schema.users u
            JOIN db.schema.orders o ON u.id = o.user_id
        """,
    )

    assert view.upstreams is not None
    assert len(view.upstreams.upstreams) == 2
    upstream_urns = [u.dataset for u in view.upstreams.upstreams]
    # Check full URNs
    assert (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.users,PROD)"
        in upstream_urns
    )
    assert (
        "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.orders,PROD)"
        in upstream_urns
    )


def test_view_definition_explicit_upstreams_not_overwritten() -> None:
    """Auto-parsing should NOT overwrite explicitly set upstreams."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.my_view",
    )
    # Set upstreams explicitly before view_definition
    view.set_upstreams(
        ["urn:li:dataset:(urn:li:dataPlatform:snowflake,custom.upstream,PROD)"]
    )
    # Now set view_definition - auto-parsing should be skipped since upstreams already set
    view.set_view_definition("SELECT id, name FROM db.schema.source_table")

    # Explicit upstreams should be preserved (not overwritten by auto-parsing)
    assert view.upstreams is not None
    assert len(view.upstreams.upstreams) == 1
    assert "custom.upstream" in view.upstreams.upstreams[0].dataset


def test_view_definition_parse_false_skips_parsing() -> None:
    """parse=False should skip automatic lineage extraction."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.my_view",
        view_definition="SELECT id FROM db.schema.source_table",
        parse_view_lineage=False,
    )

    assert view.view_definition is not None
    assert view.upstreams is None  # Parsing explicitly disabled


def test_view_definition_different_platforms() -> None:
    """Lineage extraction should work for different SQL dialects."""
    # BigQuery
    bq_view = Dataset(
        platform="bigquery",
        name="project.dataset.my_view",
        view_definition="SELECT * FROM project.dataset.source_table",
    )
    assert bq_view.upstreams is not None
    assert "project.dataset.source_table" in bq_view.upstreams.upstreams[0].dataset

    # MSSQL (tests dialect mapping to tsql)
    mssql_view = Dataset(
        platform="mssql",
        name="db.schema.my_view",
        view_definition="SELECT id FROM db.schema.source_table",
    )
    assert mssql_view.upstreams is not None
    assert "source_table" in mssql_view.upstreams.upstreams[0].dataset


def test_view_definition_view_properties_class_input() -> None:
    """ViewPropertiesClass input should also trigger auto-parsing."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.my_view",
        view_definition=models.ViewPropertiesClass(
            materialized=False,
            viewLogic="SELECT * FROM db.schema.source_table",
            viewLanguage="SQL",
        ),
    )
    assert view.upstreams is not None
    assert "source_table" in view.upstreams.upstreams[0].dataset


def test_view_definition_non_sql_language_skipped() -> None:
    """Non-SQL view definitions should not be auto-parsed."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.my_view",
        view_definition=models.ViewPropertiesClass(
            materialized=False,
            viewLogic="some_python_function()",
            viewLanguage="Python",
        ),
    )
    assert view.upstreams is None  # Non-SQL, skipped


def test_view_definition_invalid_sql_graceful() -> None:
    """Invalid SQL should not crash, just skip lineage extraction."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.my_view",
        view_definition="THIS IS NOT VALID SQL !!@#$%",
    )
    assert view.view_definition is not None
    assert view.view_definition.viewLogic == "THIS IS NOT VALID SQL !!@#$%"
    # Invalid SQL should result in no upstreams (graceful failure)
    assert view.upstreams is None


def test_view_definition_no_tables_in_sql() -> None:
    """SQL without table references should not create upstreams."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.computed_view",
        view_definition="SELECT 1 + 1 AS result, CURRENT_TIMESTAMP() AS ts",
    )
    assert view.view_definition is not None
    # No tables in SQL, so no upstreams should be extracted
    assert view.upstreams is None


def test_view_definition_duplicate_table_refs() -> None:
    """Duplicate table references should be deduplicated."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.union_view",
        view_definition="""
            SELECT id, name FROM db.schema.users
            UNION ALL
            SELECT id, name FROM db.schema.users
            UNION ALL
            SELECT id, name FROM db.schema.users
        """,
    )
    assert view.upstreams is not None
    # Should only have 1 upstream despite 3 references to the same table
    assert len(view.upstreams.upstreams) == 1
    assert "users" in view.upstreams.upstreams[0].dataset


def test_view_definition_cte_handling() -> None:
    """CTEs should be filtered out, only real table references extracted."""
    view = Dataset(
        platform="snowflake",
        name="db.schema.cte_view",
        view_definition="""
            WITH cte AS (
                SELECT id, name FROM db.schema.source_table
            )
            SELECT * FROM cte
        """,
    )
    assert view.upstreams is not None
    # Should contain the actual source_table, not the CTE alias
    upstream_names = [u.dataset for u in view.upstreams.upstreams]
    assert any("source_table" in name for name in upstream_names)
    # CTE should NOT be in upstreams (it's not a real table)
    assert not any(
        "cte" in name.lower() and "source" not in name.lower()
        for name in upstream_names
    )


def test_view_definition_sqlglot_not_installed(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """When sqlglot is not installed, a warning should be logged and no upstreams set."""
    import builtins

    original_import = builtins.__import__

    def mock_import(name: str, *args, **kwargs):  # type: ignore
        if name == "sqlglot" or name.startswith("sqlglot."):
            raise ImportError("No module named 'sqlglot'")
        return original_import(name, *args, **kwargs)

    # Mock the import BEFORE creating the dataset
    monkeypatch.setattr(builtins, "__import__", mock_import)

    with caplog.at_level("WARNING"):
        view = Dataset(
            platform="snowflake",
            name="db.schema.my_view",
            view_definition="SELECT * FROM source_table",
        )

    # Should gracefully handle missing sqlglot during auto-parsing
    assert view.view_definition is not None
    assert view.upstreams is None
    # Verify warning was logged
    assert "sqlglot is not installed" in caplog.text


def test_view_definition_sqlglot_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """SqlglotError should be logged at warning level."""
    import sqlglot
    import sqlglot.errors

    # Mock Dialect.get_or_raise BEFORE creating dataset
    def mock_get_or_raise(dialect_str: str) -> None:
        raise sqlglot.errors.SqlglotError("Mock sqlglot error")

    monkeypatch.setattr(sqlglot.Dialect, "get_or_raise", mock_get_or_raise)

    with caplog.at_level("WARNING"):
        view = Dataset(
            platform="snowflake",
            name="db.schema.my_view",
            view_definition="SELECT * FROM source_table",
        )

    # Should gracefully handle SqlglotError during auto-parsing
    assert view.view_definition is not None
    assert view.upstreams is None
    # Verify warning was logged with exception info
    assert "Unexpected sqlglot error" in caplog.text
    assert "Mock sqlglot error" in caplog.text


def test_view_definition_unexpected_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Unexpected exceptions should be logged at error level."""
    import sqlglot

    # Mock Dialect.get_or_raise BEFORE creating dataset
    def mock_get_or_raise(dialect_str: str) -> None:
        raise RuntimeError("Unexpected error")

    monkeypatch.setattr(sqlglot.Dialect, "get_or_raise", mock_get_or_raise)

    with caplog.at_level("ERROR"):
        view = Dataset(
            platform="snowflake",
            name="db.schema.my_view",
            view_definition="SELECT * FROM source_table",
        )

    # Should gracefully handle unexpected error during auto-parsing
    assert view.view_definition is not None
    assert view.upstreams is None
    # Verify error was logged with exception info and bug report suggestion
    assert "Failed to parse view definition" in caplog.text
    assert "Unexpected error" in caplog.text
    assert "bug" in caplog.text.lower()


def test_view_definition_skipped_in_ingestion_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Auto-parsing (parse=None) should be disabled in ingestion framework."""
    from unittest.mock import MagicMock

    from datahub.sdk._attribution import (
        KnownAttribution,
        change_default_attribution,
    )

    # Create a spy to track if _parse_and_set_view_lineage is called
    parse_mock = MagicMock()
    original_parse = Dataset._parse_and_set_view_lineage

    def spy_parse(self: Dataset, sql: str) -> None:
        parse_mock(sql)
        return original_parse(self, sql)

    monkeypatch.setattr(Dataset, "_parse_and_set_view_lineage", spy_parse)

    # Simulate ingestion framework context
    with change_default_attribution(KnownAttribution.INGESTION):
        view = Dataset(
            platform="snowflake",
            name="db.schema.my_view",
            view_definition="SELECT * FROM db.schema.source_table",
            # parse_view_lineage=None (default) - auto-skips in ingestion mode
        )

        # View definition should be set, but lineage should NOT be auto-parsed
        assert view.view_definition is not None
        assert view.view_definition.viewLogic == "SELECT * FROM db.schema.source_table"
        assert view.upstreams is None  # Not auto-parsed in ingestion mode

        # Verify that _parse_and_set_view_lineage was NOT called
        parse_mock.assert_not_called()


def test_view_definition_force_parse_in_ingestion_mode() -> None:
    """parse=True should force parsing even in ingestion framework."""
    from datahub.sdk._attribution import (
        KnownAttribution,
        change_default_attribution,
    )

    # Simulate ingestion framework context
    with change_default_attribution(KnownAttribution.INGESTION):
        view = Dataset(
            platform="snowflake",
            name="db.schema.my_view",
            view_definition="SELECT * FROM db.schema.source_table",
            parse_view_lineage=True,  # Force parsing even in ingestion mode
        )

        # Lineage should be parsed because we explicitly forced it
        assert view.upstreams is not None
        assert "source_table" in view.upstreams.upstreams[0].dataset


def test_dataset_upstream_metrics_golden() -> None:
    d = Dataset(
        platform="snowflake",
        name="analytics.revenue_report",
        upstreams=models.UpstreamLineageClass(
            upstreams=[
                models.UpstreamClass(
                    dataset="urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.orders,PROD)",
                    type=models.DatasetLineageTypeClass.TRANSFORMED,
                )
            ]
        ),
        upstream_metrics=[
            "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,total_revenue)"
        ],
    )
    d.add_upstream_metric(
        "urn:li:metric:(urn:li:dataPlatform:snowflake,analytics,order_count)"
    )

    assert_entity_golden(d, _GOLDEN_DIR / "test_dataset_upstream_metrics_golden.json")
