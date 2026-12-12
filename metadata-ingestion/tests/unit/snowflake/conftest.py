"""Shared fixtures and builders for the Snowflake unit tests.

Two things live here:

* the ``DATAHUB_TEST_PRESERVE_COLUMN_CASE`` sweep (an autouse session fixture);
* plain builders for the connector's collaborators and dataclasses, imported by
  the test modules (``from tests.unit.snowflake.conftest import ...``) so that no
  test module doubles as a fixture library for another.

Mocks of DataHub-internal collaborators (``SnowflakeConnection``,
``SnowflakeDataDictionary``, ``SqlParsingAggregator``, the skip handlers, ...)
are built with ``create_autospec`` so a renamed method fails loudly instead of
being auto-created. The snowflake-connector cursor/connection are external and
stay plain ``MagicMock``s.
"""

import base64
import json
import os
import pathlib
from datetime import datetime, timedelta, timezone
from typing import (
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
)
from unittest.mock import MagicMock, NonCallableMock, create_autospec, patch

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from datahub.configuration.time_window_config import BaseTimeWindowConfig
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.source import SourceReport, StructuredLogEntry
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.filters import RawSearchFilter
from datahub.ingestion.graph.openapi import ScrollResult
from datahub.ingestion.source.snowflake.constants import SnowflakeEdition
from datahub.ingestion.source.snowflake.snowflake_config import (
    SnowflakeConfig,
    SnowflakeFilterConfig,
    SnowflakeIdentifierConfig,
    SnowflakeV2Config,
)
from datahub.ingestion.source.snowflake.snowflake_connection import (
    SnowflakeConnection,
)
from datahub.ingestion.source.snowflake.snowflake_lineage_v2 import (
    SnowflakeLineageExtractor,
)
from datahub.ingestion.source.snowflake.snowflake_queries import (
    SnowflakeQueriesExtractor,
    SnowflakeQueriesExtractorConfig,
    SnowflakeQueriesSourceConfig,
)
from datahub.ingestion.source.snowflake.snowflake_query import SnowflakeQuery
from datahub.ingestion.source.snowflake.snowflake_report import SnowflakeV2Report
from datahub.ingestion.source.snowflake.snowflake_schema import (
    SnowflakeColumn,
    SnowflakeDatabase,
    SnowflakeDataDictionary,
    SnowflakeDynamicTable,
    SnowflakeDynamicTableInput,
    SnowflakeSchema,
    SnowflakeSemanticView,
    SnowflakeStream,
    SnowflakeStreamlitApp,
    SnowflakeTable,
    SnowflakeTag,
    SnowflakeView,
)
from datahub.ingestion.source.snowflake.snowflake_schema_gen import (
    SnowflakeSchemaGenerator,
)
from datahub.ingestion.source.snowflake.snowflake_tag_entities import (
    SnowflakeTagPlatformResource,
    SnowflakeTagPlatformResourceId,
    SnowflakeTagPlatformResourceRepository,
)
from datahub.ingestion.source.snowflake.snowflake_tag_resolver import (
    SnowflakeTagResolver,
)
from datahub.ingestion.source.snowflake.snowflake_utils import (
    SnowflakeFilter,
    SnowflakeIdentifierBuilder,
)
from datahub.ingestion.source.snowflake.snowflake_v2 import SnowflakeV2Source
from datahub.ingestion.source.sql.stored_procedures.models import BaseProcedure
from datahub.metadata.schema_classes import (
    PlatformResourceInfoClass,
    SerializedValueClass,
    _Aspect,
)
from datahub.metadata.urns import PlatformResourceUrn
from datahub.sql_parsing.sql_parsing_aggregator import SqlParsingAggregator

# --- preserve_column_case sweep -----------------------------------------------

# An opt-in flag gets the whole existing suite as a regression net for its OFF
# path and nothing for its ON path. Setting DATAHUB_TEST_PRESERVE_COLUMN_CASE=1
# flips the default so every Snowflake test runs with the flag enabled, which is
# what surfaces aspects that disagree with each other on a column's field path.
#
#   DATAHUB_TEST_PRESERVE_COLUMN_CASE=1 pytest tests/unit/snowflake/
#
# Tests that set preserve_column_case explicitly are unaffected.
PRESERVE_COLUMN_CASE_SWEEP = "DATAHUB_TEST_PRESERVE_COLUMN_CASE"


# Every class the suite builds that carries the flag. Pydantic compiles each
# model's defaults at class definition, so each needs its own rebuild — flipping
# only the base is a silent no-op.
#
# SnowflakeQueriesExtractorConfig is deliberately absent: it derives from
# ConfigModel, not SnowflakeIdentifierConfig, and carries no identifier fields.
# Only SnowflakeQueriesSourceConfig mixes the two in.
_CONFIG_MODELS = (
    SnowflakeIdentifierConfig,
    SnowflakeConfig,
    SnowflakeV2Config,
    SnowflakeQueriesSourceConfig,
)


# Package-scoped so the flip is undone as soon as this directory's tests finish,
# even when the env var is set for a wider selection.
@pytest.fixture(autouse=True, scope="package")
def _preserve_column_case_sweep() -> Iterator[None]:
    if os.environ.get(PRESERVE_COLUMN_CASE_SWEEP) != "1":
        yield
        return

    for model in _CONFIG_MODELS:
        field = model.model_fields.get("preserve_column_case")
        # Catches a rename or removal, which would otherwise make the sweep a
        # no-op for that class without anyone noticing.
        assert field is not None, f"{model.__name__} no longer carries the flag"
        field.default = True
        model.model_rebuild(force=True)

    yield

    # These are class-level defaults, so without this the flip would leak into
    # every Snowflake config built by tests outside this directory.
    for model in _CONFIG_MODELS:
        model.model_fields["preserve_column_case"].default = False
        model.model_rebuild(force=True)


# --- Constants ----------------------------------------------------------------

DB = "TEST_DB"
SCHEMA = "PUBLIC"
CREATED = datetime(2023, 1, 15, 10, 30, tzinfo=timezone.utc)
START = datetime(2022, 6, 6, tzinfo=timezone.utc)
END = datetime(2022, 6, 8, tzinfo=timezone.utc)

# The common preamble of every SnowflakeV2Config built by the suite.
BASE_CONFIG: Dict[str, object] = {
    "account_id": "test_account",
    "username": "user",
    "password": "pass",
}

QueryResult = Union[Sequence[dict], Exception]
QueryHandler = Callable[[str], QueryResult]

A = TypeVar("A", bound=_Aspect)


# --- Generic helpers ----------------------------------------------------------


def as_mock(obj: object) -> NonCallableMock:
    """Narrow a collaborator the production type annotates as real to its mock.

    Autospecced instances are ``NonCallableMagicMock``s, so the check is on the
    common base; their methods are ordinary ``MagicMock``s.
    """
    assert isinstance(obj, NonCallableMock)
    return obj


def log_keys(entries: Iterable[StructuredLogEntry]) -> Set[str]:
    """The stable identity of each report entry.

    Structured logs are keyed by title when one was given and by message
    otherwise (``report.warning("Failed to ...", context)`` sets no title), so
    tests assert membership on that key rather than on counts or ordering.
    """
    return {entry.title or entry.message for entry in entries}


def aspects(
    workunits: Iterable[MetadataWorkUnit], aspect_type: Type[A]
) -> Dict[str, A]:
    found: Dict[str, A] = {}
    for wu in workunits:
        aspect = wu.get_aspect_of_type(aspect_type)
        if aspect is not None:
            found[wu.get_urn()] = aspect
    return found


# --- Tag platform resources ---------------------------------------------------


def tag_record(
    tag: SnowflakeTag,
    *urns: str,
    with_value: bool = True,
    managed: bool = True,
    platform_instance: Optional[str] = None,
) -> SnowflakeTagPlatformResource:
    """A stored record for ``tag``; managed means sync-back wrote it."""
    entity = SnowflakeTagPlatformResource.create_default(
        SnowflakeTagPlatformResourceId.from_snowflake_tag(
            tag, platform_instance, with_value=with_value
        ),
        managed_by_datahub=managed,
    )
    for urn in urns:
        entity.datahub_linked_resources().add(urn)
    return entity


def fake_tag_repository(
    records: Sequence[SnowflakeTagPlatformResource],
    in_datahub: Optional[Mapping[str, Sequence[_Aspect]]] = None,
    load_error: Optional[Exception] = None,
    read_error: Optional[Exception] = None,
    malformed: int = 0,
) -> SnowflakeTagPlatformResourceRepository:
    """A repository over a fake graph storing ``records``.

    The graph's scroll honours the platform-instance filter, as GMS does.
    ``in_datahub`` are the aspects entities hold now, by URN; ``read_error``
    makes reading them fail. ``write_meanwhile`` stores a record as another
    writer does after the run started. ``malformed`` adds
    records whose value is not a valid record.
    """
    stored: Dict[str, Tuple[PlatformResourceInfoClass, Optional[str]]] = {}
    for record in records:
        resource = record.as_platform_resource()
        assert resource.resource_info is not None
        stored[str(PlatformResourceUrn(resource.id))] = (
            resource.resource_info.to_resource_info(),
            resource.data_platform_instance.platform_instance
            if resource.data_platform_instance
            else None,
        )
    for i in range(malformed):
        stored[str(PlatformResourceUrn(f"malformed{i}"))] = (
            PlatformResourceInfoClass(
                resourceType="SnowflakeTagPlatformResource",
                primaryKey=f"malformed{i}",
                value=SerializedValueClass(
                    blob=b"{not json", contentType="JSON", schemaType="JSON"
                ),
            ),
            None,
        )
    readable = {urn: info for urn, (info, _instance) in stored.items()}

    def scroll_entities(
        *,
        filter: RawSearchFilter,
        scroll_id: Optional[str] = None,
        count: int = 10,
        **_: object,
    ) -> ScrollResult:
        if load_error is not None:
            raise load_error
        instances = [
            str(value)
            for clause in filter
            for rule in clause["and"]
            if rule["field"] == "platformInstance"
            for value in cast(List[str], rule["values"])
        ]
        matching = [
            urn
            for urn, (_info, instance) in stored.items()
            if not instances or instance in instances
        ]
        start = int(scroll_id or 0)
        page = matching[start : start + count]
        return ScrollResult(
            scroll_id=str(start + count) if start + count < len(matching) else None,
            entities={
                urn: {PlatformResourceInfoClass.ASPECT_NAME: (stored[urn][0], None)}
                for urn in page
            },
            total_count=len(matching),
        )

    def get_entities(
        entity_name: str, urns: List[str], aspects: Optional[List[str]] = None
    ) -> Dict[str, Dict[str, Tuple[_Aspect, None]]]:
        return {
            urn: {PlatformResourceInfoClass.ASPECT_NAME: (readable[urn], None)}
            for urn in urns
            if urn in readable
        }

    graph = create_autospec(DataHubGraph, instance=True)
    graph.readable_records = readable
    graph.scroll_entities.side_effect = scroll_entities
    graph.get_entities.side_effect = get_entities

    def get_aspect(entity_urn: str, aspect_type: Type[A]) -> Optional[A]:
        if read_error is not None:
            raise read_error
        for aspect in (in_datahub or {}).get(entity_urn, []):
            if isinstance(aspect, aspect_type):
                return aspect
        return None

    graph.get_aspect.side_effect = get_aspect
    return SnowflakeTagPlatformResourceRepository(graph)


def write_meanwhile(
    repository: SnowflakeTagPlatformResourceRepository,
    record: SnowflakeTagPlatformResource,
) -> None:
    """Stores ``record`` as another writer (sync-back) does during a run: direct
    reads see it, the run-start scroll did not."""
    resource = record.as_platform_resource()
    assert resource.resource_info is not None
    readable = cast(
        Dict[str, PlatformResourceInfoClass],
        repository.graph.readable_records,  # type: ignore[attr-defined]
    )
    readable[str(PlatformResourceUrn(resource.id))] = (
        resource.resource_info.to_resource_info()
    )


def make_v2_config(**overrides: object) -> SnowflakeV2Config:
    return SnowflakeV2Config.model_validate({**BASE_CONFIG, **overrides})


# --- Connections --------------------------------------------------------------


class FakeCursor(list):
    """A result set with the cursor attributes the extractors read."""

    rownumber: Optional[int] = None

    @property
    def rowcount(self) -> int:
        return len(self)


def fake_connection(handler: QueryHandler) -> NonCallableMock:
    """A ``SnowflakeConnection`` whose ``query`` is answered by ``handler``.

    Returning an exception from the handler raises it from ``query``.
    """
    connection = create_autospec(SnowflakeConnection, instance=True)

    def query(sql: str) -> FakeCursor:
        result = handler(sql)
        if isinstance(result, Exception):
            raise result
        return FakeCursor(result)

    connection.query.side_effect = query
    return connection


def fake_native_connection(execute: Callable[[str], object]) -> MagicMock:
    """The snowflake-connector connection: ``cursor().execute(sql)`` runs ``execute``."""
    native = MagicMock()
    native.cursor.return_value.execute.side_effect = execute
    return native


def make_aggregator() -> NonCallableMock:
    return create_autospec(SqlParsingAggregator, instance=True)


# --- Queries extractor --------------------------------------------------------


def audit_row(
    query_id: str, query_type: str, query_text: str, **overrides: object
) -> dict:
    """One row of the enriched query log, as fetch_query_log reads it."""
    row = {
        "QUERY_ID": query_id,
        "QUERY_TEXT": query_text,
        "QUERY_START_TIME": START,
        "QUERY_TYPE": query_type,
        "ROWS_INSERTED": 0,
        "ROWS_UPDATED": 0,
        "ROWS_DELETED": 0,
        "USER_NAME": "ANALYST",
        "ROLE_NAME": "ROLE",
        "SESSION_ID": "1",
        "WAREHOUSE_NAME": "WH",
        "DATABASE_NAME": "DB",
        "SCHEMA_NAME": "S",
        "DEFAULT_DB": "DB",
        "DEFAULT_SCHEMA": "S",
        "ROOT_QUERY_ID": None,
        "QUERY_COUNT": 1,
        "QUERY_SECONDARY_FINGERPRINT": None,
        "QUERY_DURATION": 10,
        "OBJECTS_MODIFIED": json.dumps([]),
        "DIRECT_OBJECTS_ACCESSED": json.dumps([]),
        "OBJECT_MODIFIED_BY_DDL": None,
    }
    row.update(overrides)
    return row


def dispatch_for(rows: Mapping[str, QueryResult]) -> QueryHandler:
    """Answer a query from the first marker found in its upper-cased text."""

    def dispatch(sql: str) -> QueryResult:
        upper = sql.upper()
        for marker, result in rows.items():
            if marker in upper:
                return result
        raise AssertionError(f"Unexpected query: {sql[:80]}")

    return dispatch


def make_queries_extractor(
    dispatch: QueryHandler,
    local_temp_path: Optional[pathlib.Path] = None,
    discovered_tables: Sequence[str] = ("db.s.target", "db.s.src"),
    **config_overrides: object,
) -> SnowflakeQueriesExtractor:
    report = SourceReport()
    config = SnowflakeQueriesExtractorConfig(
        window=BaseTimeWindowConfig(start_time=START, end_time=END),
        local_temp_path=local_temp_path,
        **config_overrides,  # type: ignore[arg-type]
    )
    return SnowflakeQueriesExtractor(
        connection=fake_connection(dispatch),
        config=config,
        structured_report=report,
        filters=SnowflakeFilter(
            filter_config=SnowflakeFilterConfig(), structured_reporter=report
        ),
        identifiers=SnowflakeIdentifierBuilder(
            identifier_config=SnowflakeIdentifierConfig(), structured_reporter=report
        ),
        discovered_tables=list(discovered_tables),
    )


# --- Dataclass builders -------------------------------------------------------


def column(name: str, position: int = 1) -> SnowflakeColumn:
    return SnowflakeColumn(
        name=name,
        ordinal_position=position,
        is_nullable=True,
        data_type="VARCHAR",
        comment=None,
        character_maximum_length=None,
        numeric_precision=None,
        numeric_scale=None,
    )


def table(name: str, **overrides: object) -> SnowflakeTable:
    fields: Dict[str, object] = {
        "comment": None,
        "created": CREATED,
        "last_altered": None,
        "size_in_bytes": None,
        "rows_count": None,
        **overrides,
    }
    return SnowflakeTable(name=name, **fields)  # type: ignore[arg-type]


def dynamic_table(
    name: str, definition: str, inputs: Sequence[str] = ()
) -> SnowflakeDynamicTable:
    return SnowflakeDynamicTable(
        name=name,
        comment=None,
        created=CREATED,
        last_altered=None,
        size_in_bytes=None,
        rows_count=None,
        definition=definition,
        upstream_tables=[
            SnowflakeDynamicTableInput(name=i, kind="TABLE") for i in inputs
        ],
    )


def view(name: str, **overrides: object) -> SnowflakeView:
    fields: Dict[str, object] = {
        "comment": None,
        "created": CREATED,
        "last_altered": None,
        "view_definition": "select 1",
        **overrides,
    }
    return SnowflakeView(name=name, **fields)  # type: ignore[arg-type]


def semantic_view(name: str, **overrides: object) -> SnowflakeSemanticView:
    fields: Dict[str, object] = {
        "comment": None,
        "created": CREATED,
        "last_altered": None,
        "view_definition": "create semantic view ...",
        **overrides,
    }
    return SnowflakeSemanticView(name=name, **fields)  # type: ignore[arg-type]


def schema(name: str = SCHEMA) -> SnowflakeSchema:
    return SnowflakeSchema(name=name, created=CREATED, last_altered=None, comment=None)


def database(name: str = DB) -> SnowflakeDatabase:
    return SnowflakeDatabase(name=name, created=CREATED, comment=None)


def stream(name: str, source: str) -> SnowflakeStream:
    return SnowflakeStream(
        name=name,
        created=CREATED,
        owner="OWNER",
        source_type="Table",
        type="DELTA",
        stale="false",
        mode="DEFAULT",
        invalid_reason="",
        owner_role_type="ROLE",
        database_name=DB,
        schema_name=SCHEMA,
        table_name=f"{DB}.{SCHEMA}.{source}",
        comment=None,
        stale_after=CREATED,
    )


def streamlit_app(name: str) -> SnowflakeStreamlitApp:
    return SnowflakeStreamlitApp(
        name=name,
        created=CREATED,
        owner="OWNER",
        database_name=DB,
        schema_name=SCHEMA,
        title=None,
        comment="an app",
        url_id="abc123",
        owner_role_type="ROLE",
    )


def procedure(name: str) -> BaseProcedure:
    return BaseProcedure(
        name=name,
        procedure_definition="begin return 1; end",
        created=None,
        last_altered=None,
        comment=None,
        argument_signature="()",
        return_type="NUMBER",
        language="SQL",
        extra_properties=None,
    )


def tag(name: str = "PII", value: str = "yes") -> SnowflakeTag:
    return SnowflakeTag(database=DB, schema=SCHEMA, name=name, value=value)


# --- Collaborator builders ----------------------------------------------------


def make_gen(
    aggregator: Optional[NonCallableMock] = None,
    tag_repository: Optional[SnowflakeTagPlatformResourceRepository] = None,
    **config_overrides: object,
) -> SnowflakeSchemaGenerator:
    """A ``SnowflakeSchemaGenerator`` over an autospecced data dictionary.

    The data dictionary is the query layer; its row parsing is covered by
    test_snowflake_data_dictionary.py, so here it answers with canned objects
    (empty by default). ``preserve_column_case`` is pinned off because the
    tests built on this assert lowercased field paths; see the sweep above.
    """
    config = make_v2_config(
        **{
            "include_streams": False,
            "include_procedures": False,
            "include_streamlits": False,
            "preserve_column_case": False,
            **config_overrides,
        }
    )
    report = SnowflakeV2Report()
    identifiers = SnowflakeIdentifierBuilder(
        identifier_config=config, structured_reporter=report
    )
    gen = SnowflakeSchemaGenerator(
        config=config,
        report=report,
        connection=fake_connection(lambda _sql: []),
        filters=SnowflakeFilter(filter_config=config, structured_reporter=report),
        identifiers=identifiers,
        domain_registry=None,
        profiler=None,
        aggregator=aggregator,
        snowsight_url_builder=None,
        tag_resolver=SnowflakeTagResolver(
            repository=tag_repository,
            config=config,
            report=report,
            identifiers=identifiers,
            platform_instance=None,
        ),
    )
    data_dictionary = create_autospec(SnowflakeDataDictionary, instance=True)
    data_dictionary.get_pk_constraints_for_schema.return_value = {}
    data_dictionary.get_fk_constraints_for_schema.return_value = {}
    data_dictionary.get_columns_for_schema.return_value = {}
    gen.data_dictionary = data_dictionary
    gen.tag_extractor.data_dictionary = data_dictionary
    return gen


def dataset_urn(
    owner: Union[SnowflakeSchemaGenerator, SnowflakeLineageExtractor], name: str
) -> str:
    """The URN ``owner`` would emit for ``DB.SCHEMA.<name>``."""
    return owner.identifiers.gen_dataset_urn(f"{DB}.{SCHEMA}.{name}".lower())


def make_lineage_extractor(
    handler: QueryHandler,
    *,
    edition: SnowflakeEdition = SnowflakeEdition.ENTERPRISE,
    **config_overrides: object,
) -> SnowflakeLineageExtractor:
    config = make_v2_config(
        **{
            "start_time": START,
            "end_time": END,
            # Pinned: the lineage tests assert lowercased column names.
            "preserve_column_case": False,
            **config_overrides,
        }
    )
    report = SnowflakeV2Report()
    report.edition = edition
    return SnowflakeLineageExtractor(
        config=config,
        report=report,
        connection=fake_connection(handler),
        filters=SnowflakeFilter(filter_config=config, structured_reporter=report),
        identifiers=SnowflakeIdentifierBuilder(
            identifier_config=config, structured_reporter=report
        ),
        redundant_run_skip_handler=None,
        sql_aggregator=make_aggregator(),
    )


SESSION_ROWS: Dict[str, List[dict]] = {
    SnowflakeQuery.current_version(): [{"CURRENT_VERSION()": "8.1.0"}],
    SnowflakeQuery.current_role(): [{"CURRENT_ROLE()": "TEST_ROLE"}],
    SnowflakeQuery.current_warehouse(): [{"CURRENT_WAREHOUSE()": "TEST_WH"}],
    SnowflakeQuery.show_tags(): [],
    SnowflakeQuery.current_account(): [{"CURRENT_ACCOUNT()": "ABC123"}],
    SnowflakeQuery.current_region(): [{"CURRENT_REGION()": "PUBLIC.AWS_US_WEST_2"}],
}


def make_source(
    overrides: Optional[Dict[str, QueryResult]] = None, **config_overrides: object
) -> SnowflakeV2Source:
    """A ``SnowflakeV2Source`` whose native connection answers exact query strings.

    ``SESSION_ROWS`` covers the session probes; ``overrides`` adds or replaces
    entries. Anything else raises so an unexpected query fails the test.
    """
    rows: Dict[str, QueryResult] = {**SESSION_ROWS, **(overrides or {})}

    def execute(query: str) -> FakeCursor:
        if query not in rows:
            raise AssertionError(f"Unexpected query: {query}")
        result = rows[query]
        if isinstance(result, Exception):
            raise result
        return FakeCursor(result)

    config = SnowflakeV2Config.model_validate(
        {
            "account_id": "test_account",
            "username": "user",
            # Password auth adds a deprecation warning to the report, which the
            # tests built on this would otherwise have to filter out.
            "authentication_type": "EXTERNAL_BROWSER_AUTHENTICATOR",
            "use_queries_v2": False,
            "include_table_lineage": False,
            "include_usage_stats": False,
            "include_operational_stats": False,
            "include_assertion_results": False,
            **config_overrides,
        }
    )
    with patch(
        "snowflake.connector.connect", return_value=fake_native_connection(execute)
    ):
        return SnowflakeV2Source(ctx=PipelineContext(run_id="test"), config=config)


# --- Key material -------------------------------------------------------------


def rsa_private_key_pem(password: Optional[bytes] = None) -> bytes:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    encryption: serialization.KeySerializationEncryption = (
        serialization.BestAvailableEncryption(password)
        if password
        else serialization.NoEncryption()
    )
    return key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=encryption,
    )


def self_signed_certificate() -> Tuple[bytes, bytes, bytes]:
    """(private key PEM, certificate PEM, certificate DER) for a throwaway cert."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "datahub-test")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(now)
        .not_valid_after(now + timedelta(hours=1))
        .sign(key, hashes.SHA256())
    )
    private_pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    return (
        private_pem,
        cert.public_bytes(serialization.Encoding.PEM),
        cert.public_bytes(serialization.Encoding.DER),
    )


def b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode()
