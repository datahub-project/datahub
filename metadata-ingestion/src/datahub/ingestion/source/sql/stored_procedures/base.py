import logging
from typing import Callable, Iterable, List, Optional, Set

from datahub.emitter.mce_builder import (
    DEFAULT_ENV,
    make_data_flow_urn,
    make_data_platform_urn,
    make_dataplatform_instance_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import DatabaseKey, SchemaKey
from datahub.ingestion.api.source_helpers import auto_workunit
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.sql.stored_procedures.lineage import parse_procedure_code
from datahub.ingestion.source.sql.stored_procedures.models import (
    BaseProcedure,
    get_procedure_flow_name,
)
from datahub.metadata.schema_classes import (
    ContainerClass,
    DataFlowInfoClass,
    DataJobInfoClass,
    DataPlatformInstanceClass,
    DataTransformClass,
    DataTransformLogicClass,
    QueryLanguageClass,
    QueryStatementClass,
    SubTypesClass,
)
from datahub.sql_parsing.schema_resolver import SchemaResolver

logger = logging.getLogger(__name__)


def _generate_flow_workunits(
    database_key: DatabaseKey, schema_key: Optional[SchemaKey], subtype: str
) -> Iterable[MetadataWorkUnit]:
    """
    Create DataFlow container that groups procedures/functions by schema.

    The flow acts as a logical parent for all stored procedures and functions
    in a schema, enabling consistent organization in DataHub's browse UI.
    """

    procedure_flow_name = get_procedure_flow_name(database_key, schema_key)

    flow_urn = make_data_flow_urn(
        orchestrator=database_key.platform,
        flow_id=procedure_flow_name,
        cluster=database_key.env or DEFAULT_ENV,
        platform_instance=database_key.instance,
    )

    yield MetadataChangeProposalWrapper(
        entityUrn=flow_urn,
        aspect=DataFlowInfoClass(
            name=procedure_flow_name,
        ),
    ).as_workunit()

    yield MetadataChangeProposalWrapper(
        entityUrn=flow_urn,
        aspect=SubTypesClass(
            typeNames=[subtype],
        ),
    ).as_workunit()

    if database_key.instance:
        yield MetadataChangeProposalWrapper(
            entityUrn=flow_urn,
            aspect=DataPlatformInstanceClass(
                platform=make_data_platform_urn(database_key.platform),
                instance=make_dataplatform_instance_urn(
                    platform=database_key.platform,
                    instance=database_key.instance,
                ),
            ),
        ).as_workunit()

    # Only set parent container if database name exists
    # For two-tier sources without database names, flow is top-level
    if database_key.database:
        yield MetadataChangeProposalWrapper(
            entityUrn=flow_urn,
            aspect=ContainerClass(container=database_key.as_urn()),
        ).as_workunit()


def _generate_job_workunits(
    database_key: DatabaseKey,
    schema_key: Optional[SchemaKey],
    procedure: BaseProcedure,
) -> Iterable[MetadataWorkUnit]:
    """Generate job workunits for database, schema and procedure"""

    job_urn = procedure.to_urn(database_key, schema_key)

    yield MetadataChangeProposalWrapper(
        entityUrn=job_urn,
        aspect=DataJobInfoClass(
            name=procedure.name,
            type=procedure.subtype,
            description=procedure.comment,
            customProperties=procedure.extra_properties,
        ),
    ).as_workunit()

    yield MetadataChangeProposalWrapper(
        entityUrn=job_urn,
        aspect=SubTypesClass(
            typeNames=[procedure.subtype],
        ),
    ).as_workunit()

    if database_key.instance:
        yield MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=DataPlatformInstanceClass(
                platform=make_data_platform_urn(database_key.platform),
                instance=make_dataplatform_instance_urn(
                    platform=database_key.platform,
                    instance=database_key.instance,
                ),
            ),
        ).as_workunit()

    container_key = schema_key or database_key  # database_key for 2-tier
    yield MetadataChangeProposalWrapper(
        entityUrn=job_urn,
        aspect=ContainerClass(container=container_key.as_urn()),
    ).as_workunit()

    # TODO: Config whether to ingest procedure code
    if procedure.procedure_definition:
        yield MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=DataTransformLogicClass(
                transforms=[
                    DataTransformClass(
                        queryStatement=QueryStatementClass(
                            value=procedure.procedure_definition,
                            language=(
                                QueryLanguageClass.SQL
                                if procedure.language == QueryLanguageClass.SQL
                                # The language field uses a pretty limited enum.
                                # The "UNKNOWN" enum value is pretty new, so we don't want to
                                # emit it until it has broader server-side support. As a
                                # short-term solution, we map all languages to "SQL".
                                # TODO: Once we've released server 1.1.0, we should change
                                # this to be "UNKNOWN" for all languages except "SQL".
                                else QueryLanguageClass.SQL
                            ),
                        ),
                    )
                ]
            ),
        ).as_workunit()


def generate_procedure_lineage(
    *,
    schema_resolver: SchemaResolver,
    procedure: BaseProcedure,
    procedure_job_urn: str,
    default_db: Optional[str] = None,
    default_schema: Optional[str] = None,
    is_temp_table: Callable[[str], bool] = lambda _: False,
    raise_: bool = False,
    report_failure: Optional[Callable[[str], None]] = None,
    additional_input_jobs: Optional[List[str]] = None,
) -> Iterable[MetadataChangeProposalWrapper]:
    """Emit a procedure's lineage on its DataJob, parsed from its SQL definition.

    Why the DataJob and not table-to-table `upstreamLineage`: "this procedure read X
    and wrote Y" is always a fact, while "X feeds Y" is sometimes a guess. A single
    statement that reads X and writes Y proves the edge. Once a procedure reads rows
    into its own code (variables, cursors, pandas) and writes them back in another
    statement, nothing links the two: `SELECT ... INTO :v FROM x; INSERT INTO y
    VALUES (:v)` looks the same whether `v` came from x or x was only a watermark.
    `x -> procedure -> y` is right in both cases; linking every table read to every
    table written invents edges and self-loops.

    TODO: This covers only what the definition parser understands, and only SQL
    procedures. Sources that see executions (e.g. Snowflake and BigQuery query logs)
    should also record the tables read and written at run time on the DataJob, merged
    with the parsed lineage. That needs one model agreed across connectors, so do not
    add it to a single source.
    """
    if procedure.procedure_definition and procedure.language == QueryLanguageClass.SQL:
        datajob_input_output = parse_procedure_code(
            schema_resolver=schema_resolver,
            default_db=default_db,
            default_schema=default_schema,
            code=procedure.procedure_definition,
            is_temp_table=is_temp_table,
            raise_=raise_,
            procedure_name=procedure.name,
        )

        if datajob_input_output and additional_input_jobs:
            # ``additional_input_jobs`` comes from sources that read procedure
            # dependencies from a system catalogue (e.g. Oracle's
            # ALL_DEPENDENCIES). ``parse_procedure_code`` may have already
            # populated ``inputDatajobs`` by parsing CALL/EXEC out of the
            # procedure body. Both paths are authoritative, so we merge them
            # but deduplicate to keep ``inputDatajobs`` a true set.
            existing = list(datajob_input_output.inputDatajobs or [])
            seen: Set[str] = set(existing)
            for urn in additional_input_jobs:
                if urn not in seen:
                    existing.append(urn)
                    seen.add(urn)
            datajob_input_output.inputDatajobs = existing

        if datajob_input_output:
            yield MetadataChangeProposalWrapper(
                entityUrn=procedure_job_urn,
                aspect=datajob_input_output,
            )
        else:
            logger.warning(
                f"Failed to extract lineage for stored procedure: {procedure.name}. "
                f"URN: {procedure_job_urn}."
            )
            if report_failure:
                report_failure(procedure.name)


def generate_procedure_container_workunits(
    database_key: DatabaseKey,
    schema_key: Optional[SchemaKey],
    subtype: str,
) -> Iterable[MetadataWorkUnit]:
    yield from _generate_flow_workunits(database_key, schema_key, subtype)


def generate_procedure_workunits(
    procedure: BaseProcedure,
    database_key: DatabaseKey,
    schema_key: Optional[SchemaKey],
    schema_resolver: Optional[SchemaResolver],
    additional_input_jobs: Optional[List[str]] = None,
) -> Iterable[MetadataWorkUnit]:
    yield from _generate_job_workunits(database_key, schema_key, procedure)

    if schema_resolver:
        job_urn = procedure.to_urn(database_key, schema_key)

        yield from auto_workunit(
            generate_procedure_lineage(
                schema_resolver=schema_resolver,
                procedure=procedure,
                procedure_job_urn=job_urn,
                default_db=procedure.default_db
                if procedure.default_db is not None
                else database_key.database,
                default_schema=procedure.default_schema
                if procedure.default_schema is not None
                else (schema_key.db_schema if schema_key else None),
                additional_input_jobs=additional_input_jobs,
            )
        )
