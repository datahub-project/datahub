"""Table lineage from stored procedure bodies on two-tier sources (MySQL, MariaDB).

Two-tier sources pass ``default_schema=None`` with the procedure's own database as
``default_db``. Dataset URNs on these platforms are ``<database>.<table>``, so a
database-qualified reference in the body must resolve to that 2-part name and never
gain the procedure's own database as an extra leading part.
"""

import pytest

from datahub.emitter.mcp_builder import DatabaseKey
from datahub.ingestion.source.sql.stored_procedures.base import (
    generate_procedure_workunits,
)
from datahub.ingestion.source.sql.stored_procedures.lineage import parse_procedure_code
from datahub.ingestion.source.sql.stored_procedures.models import BaseProcedure
from datahub.metadata.schema_classes import DataJobInputOutputClass
from datahub.sql_parsing.schema_resolver import SchemaResolver

CROSS_DB_PROCEDURE = """
BEGIN
  INSERT INTO db_b.tgt (id, amt)
  SELECT s.id, s.amt FROM db_a.src s JOIN other t ON s.id = t.id;
END
"""


def _dataset_urn(platform: str, name: str) -> str:
    return f"urn:li:dataset:(urn:li:dataPlatform:{platform},{name},PROD)"


@pytest.mark.parametrize("platform", ["mysql", "mariadb"])
def test_database_qualified_tables_resolve_to_two_part_urns(platform: str) -> None:
    result = parse_procedure_code(
        schema_resolver=SchemaResolver(platform=platform, env="PROD"),
        default_db="db_a",
        default_schema=None,
        code=CROSS_DB_PROCEDURE,
        is_temp_table=lambda _: False,
    )

    assert result is not None
    # `db_a.src` is qualified with the procedure's own database, `other` is not.
    assert sorted(result.inputDatasets) == [
        _dataset_urn(platform, "db_a.other"),
        _dataset_urn(platform, "db_a.src"),
    ]
    assert result.outputDatasets == [_dataset_urn(platform, "db_b.tgt")]


def test_call_edge_is_unchanged_alongside_table_lineage() -> None:
    result = parse_procedure_code(
        schema_resolver=SchemaResolver(platform="mariadb", env="PROD"),
        default_db="db_a",
        default_schema=None,
        code="""
        BEGIN
          INSERT INTO db_b.tgt (id) SELECT id FROM db_a.src;
          CALL db_b.helper();
        END
        """,
        is_temp_table=lambda _: False,
    )

    assert result is not None
    assert result.inputDatajobs == [
        "urn:li:dataJob:(urn:li:dataFlow:(mariadb,db_b.stored_procedures,PROD),helper)"
    ]
    assert result.outputDatasets == [_dataset_urn("mariadb", "db_b.tgt")]


def test_two_tier_source_emits_two_part_urns_end_to_end() -> None:
    """A two-tier source has no schema key, which is what makes `default_schema` None."""
    procedure = BaseProcedure(
        name="load_tgt",
        procedure_definition=CROSS_DB_PROCEDURE,
        created=None,
        last_altered=None,
        comment=None,
        argument_signature=None,
        return_type=None,
        language="SQL",
        extra_properties=None,
    )

    workunits = list(
        generate_procedure_workunits(
            procedure=procedure,
            database_key=DatabaseKey(platform="mariadb", database="db_a", env="PROD"),
            schema_key=None,
            schema_resolver=SchemaResolver(platform="mariadb", env="PROD"),
        )
    )

    input_outputs = [
        aspect
        for aspect in (
            wu.get_aspect_of_type(DataJobInputOutputClass) for wu in workunits
        )
        if aspect is not None
    ]
    assert len(input_outputs) == 1
    assert input_outputs[0].outputDatasets == [_dataset_urn("mariadb", "db_b.tgt")]
    assert _dataset_urn("mariadb", "db_a.src") in input_outputs[0].inputDatasets


def test_column_lineage_resolves_against_known_two_part_tables() -> None:
    schema_resolver = SchemaResolver(platform="mariadb", env="PROD")
    schema_resolver.add_raw_schema_info(
        urn=_dataset_urn("mariadb", "db_a.src"),
        schema_info={"id": "int", "amt": "decimal"},
    )
    schema_resolver.add_raw_schema_info(
        urn=_dataset_urn("mariadb", "db_b.tgt"),
        schema_info={"id": "int", "amt": "decimal"},
    )

    result = parse_procedure_code(
        schema_resolver=schema_resolver,
        default_db="db_a",
        default_schema=None,
        code="BEGIN INSERT INTO db_b.tgt (id, amt) SELECT id, amt FROM db_a.src; END",
        is_temp_table=lambda _: False,
    )

    assert result is not None
    assert result.inputDatasets == [_dataset_urn("mariadb", "db_a.src")]
    assert result.outputDatasets == [_dataset_urn("mariadb", "db_b.tgt")]
    assert result.fineGrainedLineages
    assert {
        (
            tuple(lineage.upstreams or []),
            tuple(lineage.downstreams or []),
        )
        for lineage in result.fineGrainedLineages
    } == {
        (
            (f"urn:li:schemaField:({_dataset_urn('mariadb', 'db_a.src')},{column})",),
            (f"urn:li:schemaField:({_dataset_urn('mariadb', 'db_b.tgt')},{column})",),
        )
        for column in ("id", "amt")
    }


def test_three_tier_defaults_are_left_alone() -> None:
    result = parse_procedure_code(
        schema_resolver=SchemaResolver(platform="mssql", env="PROD"),
        default_db="db",
        default_schema="dbo",
        code="INSERT INTO other_schema.tgt SELECT * FROM src;",
        is_temp_table=lambda _: False,
    )

    assert result is not None
    assert result.inputDatasets == [_dataset_urn("mssql", "db.dbo.src")]
    assert result.outputDatasets == [_dataset_urn("mssql", "db.other_schema.tgt")]
