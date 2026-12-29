import logging
from typing import Dict, Iterable, List, Optional, Union

from datahub.configuration.pattern_utils import is_schema_allowed
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.redshift.config import RedshiftConfig
from datahub.ingestion.source.redshift.redshift_schema import (
    RedshiftTable,
    RedshiftView,
)
from datahub.ingestion.source.redshift.report import RedshiftReport
from datahub.ingestion.source.sql.sql_generic_profiler import GenericProfiler
from datahub.ingestion.source.sql.sql_utils import (
    add_table_to_schema_container,
    gen_schema_key,
    get_dataplatform_instance_aspect,
)
from datahub.ingestion.source.state.profiling_state_handler import ProfilingHandler

logger = logging.getLogger(__name__)


class RedshiftProfiler(GenericProfiler):
    config: RedshiftConfig
    report: RedshiftReport

    def __init__(
        self,
        config: RedshiftConfig,
        report: RedshiftReport,
        state_handler: Optional[ProfilingHandler],
    ) -> None:
        super().__init__(config, report, "redshift", state_handler)
        self.config = config
        self.report = report

    def get_workunits(
        self,
        tables: Union[
            Dict[str, Dict[str, List[RedshiftTable]]],
            Dict[str, Dict[str, List[RedshiftView]]],
        ],
    ) -> Iterable[MetadataWorkUnit]:
        # Extra default SQLAlchemy option for better connection pooling and threading.
        # https://docs.sqlalchemy.org/en/20/core/pooling.html#sqlalchemy.pool.QueuePool.params.max_overflow
        if self.config.is_profiling_enabled():
            self.config.options.setdefault(
                "max_overflow", self.config.profiling.max_workers
            )

        for db in tables:
            profile_requests = []
            for schema in tables.get(db, {}):
                if not is_schema_allowed(
                    self.config.schema_pattern,
                    schema,
                    db,
                    self.config.match_fully_qualified_names,
                ):
                    continue
                schema_container_key = gen_schema_key(
                    db_name=db,
                    schema=schema,
                    platform=self.platform,
                    platform_instance=self.config.platform_instance,
                    env=self.config.env,
                )
                for table in tables[db].get(schema, {}):
                    if table.is_external_table() or self.report.is_shared_database:
                        if not self.config.profiling.profile_external_tables:
                            # Case 1: If user did not tell us to profile external tables, simply log this.
                            self.report.profiling_skipped_other[schema] += 1
                            logger.info(
                                f"Skipping profiling of external table {db}.{schema}.{table.name}"
                            )
                            # Continue, since we should not profile this table.
                            continue
                        elif self.config.profiling.profile_table_level_only:
                            # Case 2: User DID tell us to profile external tables, but only at the table level.
                            # Currently, we do not support this combination. The user needs to also set
                            # profile_table_level_only to False in order to profile.
                            self.report.warning(
                                title="Skipped profiling for external tables",
                                message="External tables are not supported for profiling when 'profile_table_level_only' config is set to 'True'. Please set 'profile_table_level_only' to 'False' in order to profile external Redshift tables.",
                                context=f"External Table: {db}.{schema}.{table.name}",
                                log=False,
                            )
                            # Continue, since we were unable to retrieve cheap profiling stats from svv_table_info.
                            continue

                    profile_request = self.get_profile_request(table, schema, db)
                    if profile_request is not None:
                        # include_tables=False skips gen_dataset_workunits, which
                        # normally emits container + dataPlatformInstance. Emit
                        # them here, gated on a non-None profile_request so we
                        # don't create ghost entities for tables filtered out
                        # by patterns, size limits, or recent profiling.
                        if not self.config.include_tables:
                            dataset_urn = self.dataset_urn_builder(
                                profile_request.pretty_name
                            )
                            yield from add_table_to_schema_container(
                                dataset_urn,
                                parent_container_key=schema_container_key,
                            )
                            dpi_aspect = get_dataplatform_instance_aspect(
                                dataset_urn=dataset_urn,
                                platform=self.platform,
                                platform_instance=self.config.platform_instance,
                            )
                            if dpi_aspect:
                                yield dpi_aspect

                        self.report.report_entity_profiled(profile_request.pretty_name)
                        profile_requests.append(profile_request)

            if len(profile_requests) == 0:
                continue

            yield from self.generate_profile_workunits(
                profile_requests,
                max_workers=self.config.profiling.max_workers,
                db_name=db,
                platform=self.platform,
                profiler_args=self.get_profile_args(),
            )

    def get_dataset_name(self, table_name: str, schema_name: str, db_name: str) -> str:
        return f"{db_name}.{schema_name}.{table_name}".lower()
