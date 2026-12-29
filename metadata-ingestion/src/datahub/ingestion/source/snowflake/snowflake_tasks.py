from dataclasses import dataclass
from typing import Dict, Iterable, List, Tuple

import sqlglot
import sqlglot.expressions as sqlglot_exp
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from datahub.emitter.mce_builder import (
    make_data_flow_urn,
    make_data_job_urn_with_flow,
    make_group_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.common.subtypes import (
    DataJobSubTypes,
    FlowContainerSubTypes,
)
from datahub.ingestion.source.snowflake.snowflake_config import SnowflakeV2Config
from datahub.ingestion.source.snowflake.snowflake_report import SnowflakeV2Report
from datahub.ingestion.source.snowflake.snowflake_schema import (
    SnowflakeDataDictionary,
    SnowflakeTask,
)
from datahub.ingestion.source.snowflake.snowflake_utils import (
    SnowflakeIdentifierBuilder,
)
from datahub.metadata.schema_classes import (
    DataFlowInfoClass,
    DataJobInfoClass,
    DataJobInputOutputClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    StatusClass,
    SubTypesClass,
)

# Truncate the task definition stored in customProperties to stay well within
# DataHub's aspect size limits.
_MAX_DEFINITION_LENGTH = 4000


@dataclass
class SnowflakeTasksExtractor:
    config: SnowflakeV2Config
    report: SnowflakeV2Report
    data_dictionary: SnowflakeDataDictionary
    identifiers: SnowflakeIdentifierBuilder

    def get_workunits(
        self,
        db_name: str,
        schema_name: str,
    ) -> Iterable[MetadataWorkUnit]:
        tasks = self.data_dictionary.get_tasks_for_schema(db_name, schema_name)
        if not tasks:
            return

        allowed_tasks = [
            task
            for task in tasks
            if self.config.task_pattern.allowed(
                f"{db_name}.{schema_name}.{task.name}".upper()
            )
        ]
        if not allowed_tasks:
            return

        flow_id = self.identifiers.snowflake_identifier(
            f"{db_name}.{schema_name}.tasks"
        )
        flow_urn = make_data_flow_urn(
            orchestrator="snowflake",
            flow_id=flow_id,
            cluster=self.config.env,
            platform_instance=self.config.platform_instance,
        )

        yield from self._gen_data_flow(flow_urn, db_name, schema_name)

        task_name_map = {
            (task.database_name, task.schema_name, task.name): task for task in tasks
        }
        task_name_map_upper = {
            (
                task.database_name.upper(),
                task.schema_name.upper(),
                task.name.upper(),
            ): task
            for task in tasks
        }

        for task in allowed_tasks:
            self.report.tasks_scanned += 1

            yield from self._gen_data_job(
                task=task,
                flow_urn=flow_urn,
                db_name=db_name,
                schema_name=schema_name,
                task_name_map=task_name_map,
                task_name_map_upper=task_name_map_upper,
            )

    def _gen_data_flow(
        self,
        flow_urn: str,
        db_name: str,
        schema_name: str,
    ) -> Iterable[MetadataWorkUnit]:
        yield MetadataChangeProposalWrapper(
            entityUrn=flow_urn,
            aspect=DataFlowInfoClass(
                name=f"{db_name}.{schema_name} Tasks",
                description=f"Snowflake Tasks in {db_name}.{schema_name}",
                customProperties={
                    "database": db_name,
                    "schema": schema_name,
                    "object_type": "SNOWFLAKE_TASKS",
                },
            ),
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=flow_urn,
            aspect=SubTypesClass(
                typeNames=[FlowContainerSubTypes.SNOWFLAKE_TASK_GROUP],
            ),
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=flow_urn,
            aspect=StatusClass(removed=False),
        ).as_workunit()

    def _gen_data_job(
        self,
        task: SnowflakeTask,
        flow_urn: str,
        db_name: str,
        schema_name: str,
        task_name_map: Dict[Tuple[str, str, str], SnowflakeTask],
        task_name_map_upper: Dict[Tuple[str, str, str], SnowflakeTask],
    ) -> Iterable[MetadataWorkUnit]:
        job_id = self.identifiers.snowflake_identifier(task.name)
        job_urn = make_data_job_urn_with_flow(flow_urn, job_id)

        custom_properties: Dict[str, str] = {
            "state": task.state.value,
        }
        if task.warehouse:
            custom_properties["warehouse"] = task.warehouse
        if task.schedule:
            custom_properties["schedule"] = task.schedule
        if task.condition:
            custom_properties["condition"] = task.condition
        if task.allow_overlapping_execution:
            custom_properties["allow_overlapping_execution"] = "true"
        if task.definition:
            custom_properties["definition"] = task.definition[:_MAX_DEFINITION_LENGTH]

        yield MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=DataJobInfoClass(
                name=task.name,
                description=task.comment,
                type="COMMAND",
                customProperties=custom_properties,
            ),
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=SubTypesClass(
                typeNames=[DataJobSubTypes.SNOWFLAKE_TASK],
            ),
        ).as_workunit()

        yield MetadataChangeProposalWrapper(
            entityUrn=job_urn,
            aspect=StatusClass(removed=False),
        ).as_workunit()

        input_datajobs: List[str] = []
        for predecessor_name in task.predecessors:
            if not predecessor_name:
                continue
            try:
                reference = sqlglot.parse_one(
                    predecessor_name, dialect="snowflake", into=sqlglot_exp.Table
                )
            except (sqlglot.errors.ParseError, sqlglot.errors.TokenError):
                self.report.warning(
                    title="Unparseable Snowflake task predecessor",
                    message="Could not parse task predecessor; lineage may be incomplete",
                    context=f"{db_name}.{schema_name}.{task.name} -> {predecessor_name!r}",
                )
                continue
            normalize_identifiers(reference, dialect="snowflake")
            predecessor_db = reference.catalog or db_name
            predecessor_schema = reference.db or schema_name
            predecessor = task_name_map.get(
                (predecessor_db, predecessor_schema, reference.name)
            )
            if predecessor is None:
                predecessor = task_name_map_upper.get(
                    (
                        predecessor_db.upper(),
                        predecessor_schema.upper(),
                        reference.name.upper(),
                    )
                )
            if predecessor is not None:
                pred_job_id = self.identifiers.snowflake_identifier(predecessor.name)
                pred_job_urn = make_data_job_urn_with_flow(flow_urn, pred_job_id)
                input_datajobs.append(pred_job_urn)

        if input_datajobs:
            yield MetadataChangeProposalWrapper(
                entityUrn=job_urn,
                aspect=DataJobInputOutputClass(
                    inputDatasets=[],
                    outputDatasets=[],
                    inputDatajobs=input_datajobs,
                ),
            ).as_workunit()

        if task.owner:
            yield MetadataChangeProposalWrapper(
                entityUrn=job_urn,
                aspect=OwnershipClass(
                    owners=[
                        OwnerClass(
                            owner=make_group_urn(task.owner),
                            type=OwnershipTypeClass.TECHNICAL_OWNER,
                        )
                    ]
                ),
            ).as_workunit()
