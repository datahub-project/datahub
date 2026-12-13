"""Table lineage from stored procedure bodies on two-tier sources (MySQL, MariaDB).

Two-tier sources pass ``default_schema=None`` with the procedure's own database as
``default_db``. Dataset URNs on these platforms are ``<database>.<table>``, so a
database-qualified reference in the body must resolve to that 2-part name and never
gain the procedure's own database as an extra leading part.
"""

from typing import Type

import pytest

from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.sql.mariadb import MariaDBSource
from datahub.ingestion.source.sql.mysql import MySQLConfig, MySQLSource
from datahub.ingestion.source.sql.stored_procedures.lineage import parse_procedure_code
from datahub.metadata.schema_classes import DataJobInputOutputClass
from datahub.sql_parsing.schema_resolver import SchemaResolver
from tests.unit.conftest import single_aspect
from tests.unit.sql_test_helpers import make_procedure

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


@pytest.mark.parametrize("source_class", [MySQLSource, MariaDBSource])
def test_source_resolves_database_qualified_tables(
    source_class: Type[MySQLSource],
) -> None:
    """Goes through the source, which is what decides to pass ``default_schema=None``."""
    source = source_class(
        MySQLConfig(host_port="localhost:3306"), PipelineContext(run_id="test")
    )
    procedure = make_procedure("load_tgt", CROSS_DB_PROCEDURE)

    workunits = list(
        source._process_procedures([procedure], db_name="db_a", schema="db_a")
    )

    platform = source.platform
    io = single_aspect(workunits, DataJobInputOutputClass)
    assert sorted(io.inputDatasets) == [
        _dataset_urn(platform, "db_a.other"),
        _dataset_urn(platform, "db_a.src"),
    ]
    assert io.outputDatasets == [_dataset_urn(platform, "db_b.tgt")]


def test_unqualified_names_stay_in_the_procedures_own_database() -> None:
    result = parse_procedure_code(
        schema_resolver=SchemaResolver(platform="mariadb", env="PROD"),
        default_db="db_a",
        default_schema=None,
        code="""
        BEGIN
          INSERT INTO local_tgt (id) SELECT id FROM src;
          INSERT INTO db_b.tgt (id) SELECT id FROM db_c.src2;
          CALL helper();
          CALL db_b.helper2();
        END
        """,
        is_temp_table=lambda _: False,
    )

    assert result is not None
    assert sorted(result.inputDatasets) == [
        _dataset_urn("mariadb", "db_a.src"),
        _dataset_urn("mariadb", "db_c.src2"),
    ]
    assert sorted(result.outputDatasets) == [
        _dataset_urn("mariadb", "db_a.local_tgt"),
        _dataset_urn("mariadb", "db_b.tgt"),
    ]
    assert result.inputDatajobs == [
        "urn:li:dataJob:(urn:li:dataFlow:(mariadb,db_a.stored_procedures,PROD),helper)",
        "urn:li:dataJob:(urn:li:dataFlow:(mariadb,db_b.stored_procedures,PROD),helper2)",
    ]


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
