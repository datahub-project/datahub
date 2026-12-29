import logging
import re
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from json import JSONDecodeError
from typing import Dict, Iterator, List, Literal, Optional, Set, Tuple, cast
from urllib.parse import urlparse

import requests
from pydantic import Field, model_validator

from datahub.configuration.common import (
    AllowDenyPattern,
    ConfigModel,
    TransparentSecretStr,
)
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    CapabilityReport,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.source.dbt.dbt_cloud_models import (
    DBTCloudDeploymentType,
    DBTCloudEnvironment,
    DBTCloudJob,
)
from datahub.ingestion.source.dbt.dbt_common import (
    DBT_EXPOSURE_MATURITY,
    DBT_EXPOSURE_TYPES,
    METRIC_TYPE_SIMPLE,
    DBTColumn,
    DBTCommonConfig,
    DBTConstraint,
    DBTContract,
    DBTExposure,
    DBTMetricsParse,
    DBTModelPerformance,
    DBTNode,
    DBTProject,
    DBTSemanticModelDefinition,
    DBTSourceBase,
    DBTSourceReport,
    convert_semantic_model_fields_to_columns,
    extract_dbt_metrics,
    parse_dbt_constraint,
    parse_dbt_metric_filter,
    parse_dbt_timestamp,
    parse_semantic_model,
)
from datahub.ingestion.source.dbt.dbt_tests import (
    DBTFreshnessInfo,
    DBTTest,
    DBTTestResult,
    parse_freshness_criteria,
)

logger = logging.getLogger(__name__)


class AutoDiscoveryConfig(ConfigModel):
    """
    Configuration for auto-discovery mode that automatically discovers jobs for a project.
    Ref: DBT Jobs: http://docs.getdbt.com/docs/deploy/jobs
    TODO: The configuration is oraganised this way to allow for future expansion to project discovery at account level.
    """

    enabled: bool = Field(
        default=False,
        description="Enable/disable auto-discovery mode. When enabled, discovers production jobs for the specified project.",
    )

    require_generate_docs: bool = Field(
        default=False,
        description="If True, only ingest jobs that have 'Generate docs on run' enabled in dbt Cloud. "
        "If False (default), ingest all production jobs regardless of the generate_docs setting.",
    )

    job_id_pattern: AllowDenyPattern = Field(
        default_factory=AllowDenyPattern.allow_all,
        description="Regex patterns to filter jobs by job_id when auto-discovering.",
    )

    job_type_pattern: AllowDenyPattern = Field(
        default_factory=AllowDenyPattern.allow_all,
        description="Regex patterns to filter jobs by their dbt Cloud job type when "
        "auto-discovering, for example `scheduled`, `merge`, `ci` or `other`. A job "
        "whose type dbt Cloud does not report is matched as an empty string.",
    )

    node_merge_strategy: Literal["latest_build", "last_job_wins"] = Field(
        default="latest_build",
        description=(
            "How a node returned by several discovered jobs is reconciled. "
            "`latest_build` (default): the copy from the most recent run that "
            "actually built the node wins; a node no discovered job built keeps "
            "the copy from the most recently started run. Test results from every "
            "job are kept and each exposure is ingested once. "
            "`last_job_wins`: the previous behaviour, where the copy from whichever "
            "job the dbt Cloud API listed last silently replaced the others. Only "
            "for rolling back. Only applies when auto-discovery is enabled."
        ),
    )


class DBTCloudConfig(DBTCommonConfig):
    access_url: str = Field(
        description="The base URL of the dbt Cloud instance to use. This should be the URL you use to access the dbt Cloud UI. It should include the scheme (http/https) and not include a trailing slash. See the access url for your dbt Cloud region here: https://docs.getdbt.com/docs/cloud/about-cloud/regions-ip-addresses",
        default="https://cloud.getdbt.com",
    )

    metadata_endpoint: str = Field(
        default="https://metadata.cloud.getdbt.com/graphql",
        description="The dbt Cloud metadata API endpoint. If not provided, we will try to infer it from the access_url.",
    )

    token: TransparentSecretStr = Field(
        description="The API token to use to authenticate with DBT Cloud.",
    )

    account_id: int = Field(
        description="The DBT Cloud account ID to use.",
    )
    project_id: int = Field(
        description="The dbt Cloud project ID to use.",
    )

    job_id: Optional[int] = Field(
        None,
        description="The ID of the job to ingest metadata from. Required in explicit mode (when auto_discovery is disabled).",
    )
    run_id: Optional[int] = Field(
        None,
        description="The ID of the run to ingest metadata from. If not specified, defaults to the latest run. In auto-discovery mode, always uses the latest run for each job.",
    )
    environment_id: Optional[int] = Field(
        None,
        description=(
            "The dbt Cloud environment whose applied state supplies contract "
            "data when ``ingest_contracts`` is true. Contract data "
            "(``contractEnforced``, ``constraints``, catalog columns) is only "
            "exposed on the Discovery API's environment-scoped query. "
            "Defaults to the environment of the ingested job's run; if set, "
            "models from a run in a different environment get no contract."
        ),
    )

    auto_discovery: Optional[AutoDiscoveryConfig] = Field(
        None,
        description="Auto-discovery configuration. When enabled, automatically discovers jobs for the specified project.",
    )

    external_url_mode: Literal["explore", "ide"] = Field(
        default="explore",
        description='Where should the "View in dbt" link point to - either the "Explore" UI or the dbt Cloud IDE',
    )

    @model_validator(mode="before")
    @classmethod
    def set_metadata_endpoint(cls, values: dict) -> dict:
        # In-place update of the input dict would cause state contamination.
        # So a deepcopy is performed first.
        values = deepcopy(values)

        if values.get("access_url") and not values.get("metadata_endpoint"):
            metadata_endpoint = infer_metadata_endpoint(values["access_url"])
            if metadata_endpoint is None:
                raise ValueError(
                    "Unable to infer the metadata endpoint from the access URL. Please provide a metadata endpoint."
                )
            logger.info(f"Inferred metadata endpoint: {metadata_endpoint}")
            values["metadata_endpoint"] = metadata_endpoint
        return values

    @model_validator(mode="after")
    def validate_config(self) -> "DBTCloudConfig":
        is_auto_discovery = self.auto_discovery and self.auto_discovery.enabled
        if not is_auto_discovery and self.job_id is None:
            raise ValueError(
                "job_id is required in explicit mode. "
                "Either provide job_id or enable auto_discovery mode."
            )
        return self


def infer_metadata_endpoint(access_url: str) -> Optional[str]:
    """Infer the dbt metadata endpoint from the access URL.

    See https://docs.getdbt.com/docs/cloud/about-cloud/access-regions-ip-addresses#api-access-urls
    and https://docs.getdbt.com/docs/dbt-cloud-apis/discovery-querying#discovery-api-endpoints
    for more information.

    Args:
        access_url: The dbt Cloud access URL. This is the URL of the dbt Cloud UI.

    Returns:
        The metadata endpoint, or None if it couldn't be inferred.

    Examples:
        # Standard multi-tenant deployments.
        >>> infer_metadata_endpoint("https://cloud.getdbt.com")
        'https://metadata.cloud.getdbt.com/graphql'

        >>> infer_metadata_endpoint("https://au.dbt.com")
        'https://metadata.au.dbt.com/graphql'

        >>> infer_metadata_endpoint("https://emea.dbt.com")
        'https://metadata.emea.dbt.com/graphql'

        # Cell-based deployment.
        >>> infer_metadata_endpoint("https://prefix.us1.dbt.com")
        'https://prefix.metadata.us1.dbt.com/graphql'

        # Test with an "internal" URL.
        >>> infer_metadata_endpoint("http://dbt.corp.internal")
        'http://metadata.dbt.corp.internal/graphql'
    """

    try:
        parsed_uri = urlparse(access_url)
        assert parsed_uri.scheme is not None
        assert parsed_uri.hostname is not None
    except Exception as e:
        logger.debug(f"Unable to parse access URL {access_url}: {e}", exc_info=e)
        return None

    if parsed_uri.hostname.endswith(".getdbt.com") or parsed_uri.hostname in {
        # Two special cases of multi-tenant deployments that use the dbt.com domain
        # instead of getdbt.com.
        "au.dbt.com",
        "emea.dbt.com",
    }:
        return f"{parsed_uri.scheme}://metadata.{parsed_uri.netloc}/graphql"
    elif parsed_uri.hostname.endswith(".dbt.com"):
        # For cell-based deployments.
        # prefix.region.dbt.com -> prefix.metadata.region.dbt.com
        hostname_parts = parsed_uri.hostname.split(".", maxsplit=1)
        return f"{parsed_uri.scheme}://{hostname_parts[0]}.metadata.{hostname_parts[1]}/graphql"
    else:
        # The self-hosted variants also have the metadata. prefix.
        return f"{parsed_uri.scheme}://metadata.{parsed_uri.netloc}/graphql"


# Maximum page size of the dbt Cloud Administrative API list endpoints.
_DBT_CLOUD_JOBS_PAGE_SIZE = 100

_DBT_GRAPHQL_COMMON_FIELDS = """
  runId
  accountId
  projectId
  environmentId
  jobId
  resourceType
  uniqueId
  name
  description
  meta
  dbtVersion
  tags
"""

_DBT_GRAPHQL_NODE_COMMON_FIELDS = """
  database
  schema
  type
  owner
  comment

  columns {
    name
    index
    type
    comment
    description
    tags
    meta
  }

  # We don't currently support this field, but should in the future.
  #stats {
  #  id
  #  label
  #  description
  #  include
  #  value
  #}
"""

# Run timings. They rank the copies of a node that several auto-discovered
# jobs return, stamp test results and feed contract run events.
_DBT_GRAPHQL_TIMING_FIELDS = """
    executeStartedAt
    executeCompletedAt
    runGeneratedAt
"""

_DBT_GRAPHQL_MODEL_SEED_SNAPSHOT_FIELDS = f"""
  packageName
  alias
  error
  status
  skip
  rawSql
  rawCode
  compiledSql
  compiledCode
  {_DBT_GRAPHQL_TIMING_FIELDS}
"""

_DBT_FIELDS_BY_TYPE = {
    "models": f"""
    {_DBT_GRAPHQL_COMMON_FIELDS}
    {_DBT_GRAPHQL_NODE_COMMON_FIELDS}
    {_DBT_GRAPHQL_MODEL_SEED_SNAPSHOT_FIELDS}
    dependsOn
    materializedType
""",
    "seeds": f"""
    {_DBT_GRAPHQL_COMMON_FIELDS}
    {_DBT_GRAPHQL_NODE_COMMON_FIELDS}
    {_DBT_GRAPHQL_MODEL_SEED_SNAPSHOT_FIELDS}
""",
    "sources": f"""
    {_DBT_GRAPHQL_COMMON_FIELDS}
    {_DBT_GRAPHQL_NODE_COMMON_FIELDS}
    identifier
    sourceName
    sourceDescription
    maxLoadedAt
    snapshottedAt
    maxLoadedAtTimeAgoInS
    state
    freshnessChecked
    loader
    criteria {{
      warnAfter {{
        count
        period
      }}
      errorAfter {{
        count
        period
      }}
    }}
""",
    "snapshots": f"""
    {_DBT_GRAPHQL_COMMON_FIELDS}
    {_DBT_GRAPHQL_NODE_COMMON_FIELDS}
    {_DBT_GRAPHQL_MODEL_SEED_SNAPSHOT_FIELDS}
    parentsSources {{
      uniqueId
    }}
    parentsModels {{
      uniqueId
    }}
""",
    "tests": f"""
    {_DBT_GRAPHQL_COMMON_FIELDS}
    state
    columnName
    status
    error
    dependsOn
    fail
    warn
    skip
    rawSql
    rawCode
    compiledSql
    compiledCode
    {_DBT_GRAPHQL_TIMING_FIELDS}
""",
    "exposures": f"""
        {_DBT_GRAPHQL_COMMON_FIELDS}
        packageName
        exposureType
        url
        maturity
        ownerName
        ownerEmail
        dependsOn
    """,
    # semanticModels and metrics are not fields on JobNode. They are loaded
    # from environment.definition.semanticModels and .metrics. See
    # _DBT_DISCOVERY_SEMANTIC_MODELS_QUERY and _DBT_DISCOVERY_METRICS_QUERY.
}

_DBT_GRAPHQL_QUERY = """
query DatahubMetadataQuery_{type}($jobId: BigInt!, $runId: BigInt) {{
  job(id: $jobId, runId: $runId) {{
    {type} {{
{fields}
    }}
  }}
}}
"""


# Environment-scoped Discovery API query. ``contractEnforced`` and
# ``constraints`` are not available on the job-scoped query above; they only
# live on ``environment.applied.models``. See
# https://docs.getdbt.com/docs/dbt-cloud-apis/discovery-schema-environment-applied-models
_DBT_DISCOVERY_CONTRACT_PAGE_SIZE = 500
_DBT_DISCOVERY_SEMANTIC_MODEL_PAGE_SIZE = 100
# JobNode has no semanticModels field. Semantic models live on the
# environment's logical definition: environment.definition.semanticModels.
# SemanticModelDefinitionNode has no dependsOn; its upstream models are on
# `parents`. Entities and dimensions have no expr; typeParams is a scalar
# there. Verified against dbt Cloud.
_DBT_DISCOVERY_SEMANTIC_MODELS_QUERY = """
query DatahubDiscoverySemanticModels(
  $environmentId: BigInt!,
  $first: Int!,
  $after: String
) {
  environment(id: $environmentId) {
    definition {
      semanticModels(first: $first, after: $after) {
        edges {
          node {
            uniqueId
            name
            description
            resourceType
            packageName
            meta
            tags
            parents {
              uniqueId
              resourceType
            }
            entities {
              name
              type
              description
            }
            dimensions {
              name
              type
              description
              typeParams
            }
            measures {
              name
              agg
              description
              expr
              createMetric
            }
          }
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
  }
}
"""
# Documented definition.metrics fields. create_metric measures stay on the
# semantic model query; this is the metrics: block the job query does not have.
# https://docs.getdbt.com/docs/dbt-apis/discovery-use-cases-and-examples
# A plain identifier, such as a measure name.
_BARE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

_DBT_DISCOVERY_METRICS_QUERY = """
query DatahubDiscoveryMetrics(
  $environmentId: BigInt!,
  $first: Int!,
  $after: String
) {
  environment(id: $environmentId) {
    definition {
      metrics(first: $first, after: $after) {
        edges {
          node {
            uniqueId
            name
            packageName
            label
            description
            type
            typeParams
            formula
            filter
            meta
            tags
            parents {
              name
              resourceType
            }
          }
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
  }
}
"""
_DBT_DISCOVERY_CONTRACT_QUERY = """
query DatahubDiscoveryContractQuery(
  $environmentId: BigInt!,
  $first: Int!,
  $after: String
) {
  environment(id: $environmentId) {
    applied {
      models(first: $first, after: $after) {
        edges {
          node {
            uniqueId
            contractEnforced
            constraints {
              name
              type
              expression
              columns
            }
            catalog {
              columns {
                name
                description
                type
              }
            }
          }
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
  }
}
"""


_BUILT_RESOURCE_TYPES = frozenset({"model", "seed", "snapshot"})

# Sort keys for ranking copies of one node returned by several jobs.
# (0, epoch) sorts below any real timestamp, so a missing value never wins.
_NO_TIMESTAMP = (0, datetime.min)


def _timestamp_key(node: Dict, *fields: str) -> Tuple[int, datetime]:
    """The first present timestamp among ``fields``, as a comparable UTC key."""
    for field_name in fields:
        value = node.get(field_name)
        if value:
            parsed = parse_dbt_timestamp(value)
            # dbt Cloud reports year-1 dates (0001-01-01) for sources that were
            # never freshness-checked; see max_loaded_at in _parse_into_dbt_node.
            if parsed.year > 1:
                if parsed.tzinfo is not None:
                    parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
                return (1, parsed)
    return _NO_TIMESTAMP


def _latest(copies: List[Dict], *fields: str) -> Dict:
    """The copy with the latest timestamp among ``fields``, then the newest run."""
    return max(copies, key=lambda c: (_timestamp_key(c, *fields), _run_key(c)))


def _run_key(node: Dict) -> int:
    """Rank copies that carry no build evidence by the run that produced them.

    Built copies rank on their execution time instead; this key only orders
    padding and ephemeral copies, and breaks ties. dbt Cloud run ids form one
    global, monotonically increasing sequence in run *creation* order, and a
    run resolves its commit at creation, so a higher run id means a newer
    manifest. Not valid for completion order.
    """
    run_id = node.get("runId")
    return int(run_id) if run_id is not None else 0


def _is_padding(node: Dict) -> bool:
    """A manifest row the queried run did not execute.

    The job-scoped Discovery query returns the entire manifest for models,
    seeds and snapshots; rows the run did not execute carry ``status: null``
    and no timings. ``skip`` is not a signal: genuinely skipped nodes have
    ``skip: true`` and a status, and padding rows have ``skip: false``.
    Ephemeral models never have a status, so they are not padding either.
    """
    return node.get("status") is None and node.get("materializedType") != "ephemeral"


@dataclass
class _MergedRawNodes:
    """One copy per node after reconciling the batches of every discovered job."""

    nodes: List[Dict]
    # Non-winning copies of tests. Tests are run-scoped, so every copy is a
    # distinct result and is kept.
    extra_test_copies: List[Dict]
    exposures: List[Dict]
    copies_seen: int
    nodes_merged: int
    padding_dropped: int
    not_built_by_any_job: List[str]
    exposures_deduplicated: int


def _merge_raw_nodes(
    *, raw_nodes: List[Dict], raw_exposures: List[Dict]
) -> _MergedRawNodes:
    """Keep one copy of each node across the batches of several jobs.

    Models, seeds and snapshots: the copy from the most recent run that
    actually built the node wins; when no job built it, the copy from the most
    recently created run wins. Sources rank on freshness, then run. Tests keep
    every copy. Everything else, and exposures, keep the most recent run's copy.
    """
    groups: Dict[Tuple[str, str], List[Dict]] = {}
    for node in raw_nodes:
        groups.setdefault((node["resourceType"], node["uniqueId"]), []).append(node)

    nodes: List[Dict] = []
    extra_test_copies: List[Dict] = []
    nodes_merged = 0
    padding_dropped = 0
    not_built_by_any_job: List[str] = []

    for (resource_type, unique_id), copies in groups.items():
        if len(copies) > 1:
            nodes_merged += 1
        if resource_type in _BUILT_RESOURCE_TYPES:
            built = [c for c in copies if c.get("status") is not None]
            if built:
                winner = _latest(built, "executeCompletedAt", "executeStartedAt")
            else:
                # Padding and ephemeral copies carry no build evidence, so the
                # newest run describes the node best (a model may have stopped
                # being ephemeral since an older run).
                winner = max(copies, key=_run_key)
                if _is_padding(winner):
                    not_built_by_any_job.append(unique_id)
            padding_dropped += sum(
                1 for c in copies if c is not winner and _is_padding(c)
            )
        elif resource_type == "source":
            winner = _latest(copies, "snapshottedAt", "maxLoadedAt")
        else:
            winner = max(copies, key=_run_key)
            if resource_type == "test":
                extra_test_copies.extend(c for c in copies if c is not winner)
        nodes.append(winner)

    exposures_by_id: Dict[str, Dict] = {}
    for exposure in raw_exposures:
        current = exposures_by_id.get(exposure["uniqueId"])
        if current is None or _run_key(exposure) > _run_key(current):
            exposures_by_id[exposure["uniqueId"]] = exposure

    return _MergedRawNodes(
        nodes=nodes,
        extra_test_copies=extra_test_copies,
        exposures=list(exposures_by_id.values()),
        copies_seen=len(raw_nodes),
        nodes_merged=nodes_merged,
        padding_dropped=padding_dropped,
        not_built_by_any_job=not_built_by_any_job,
        exposures_deduplicated=len(raw_exposures) - len(exposures_by_id),
    )


@dataclass
class _DiscoveryContractData:
    """Per-model contract data parsed from ``environment.applied.models``.

    ``contract_columns`` here comes from the applied catalog (post-run
    warehouse state), not the manifest declaration — the Discovery API does
    not expose declared types via ``definition.models``. Schema assertions
    emitted via this path are therefore less strict than on the dbt Core path.
    """

    contract_enforced: bool
    model_constraints: List[DBTConstraint]
    contract_columns: List[DBTColumn]


@platform_name("dbt")
@config_class(DBTCloudConfig)
@support_status(SupportStatus.GA)
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
@capability(SourceCapability.PLATFORM_INSTANCE, "Enabled by default")
class DBTCloudSource(DBTSourceBase, TestableSource):
    config: DBTCloudConfig
    report: DBTSourceReport  # nothing cloud-specific in the report

    def __init__(self, config: DBTCloudConfig, ctx: PipelineContext):
        super().__init__(config, ctx)
        # Per environment id; an empty dict means fetched-and-empty or
        # fetched-and-failed (see _get_discovery_contract_data).
        self._discovery_contract_data: Dict[int, Dict[str, _DiscoveryContractData]] = {}
        self._reported_environment_mismatches: Set[int] = set()
        # Production environment from auto-discovery. Explicit mode reads
        # environmentId off the job nodes instead.
        self._auto_discovery_environment_id: Optional[int] = None
        self._cloud_metrics = DBTMetricsParse()

    def _contract_environment_for_node(self, node: Dict) -> Optional[int]:
        """The environment whose applied state holds this node's contract.

        Job-scoped nodes carry their run's ``environmentId``. Contract data from
        any other environment would describe a different deployment, so a
        mismatch with the configured ``environment_id`` yields no contract.
        """
        node_environment = node.get("environmentId")
        configured = self.config.environment_id
        if configured is None:
            return int(node_environment) if node_environment is not None else None
        if node_environment is not None and int(node_environment) != configured:
            if int(node_environment) not in self._reported_environment_mismatches:
                self._reported_environment_mismatches.add(int(node_environment))
                self.report.warning(
                    title="dbt Cloud run is from a different environment",
                    message="The ingested run belongs to a different environment "
                    "than the configured environment_id, so its models get no Data "
                    "Contract. Unset environment_id to use the run's environment.",
                    context=f"environment_id={configured}, "
                    f"run environment={node_environment}",
                )
            return None
        return configured

    def _get_discovery_contract_data(
        self, environment_id: int
    ) -> Dict[str, _DiscoveryContractData]:
        """Return cached Discovery API contract data, fetching on first call."""
        cached = self._discovery_contract_data.get(environment_id)
        if cached is not None:
            return cached

        logger.info(
            f"Fetching dbt Cloud contract data via Discovery API for "
            f"environment {environment_id}"
        )
        try:
            data = self._fetch_discovery_contract_data(
                metadata_endpoint=self.config.metadata_endpoint,
                token=self.config.token.get_secret_value(),
                environment_id=environment_id,
            )
            logger.info(
                f"Discovery API returned contract data for {len(data)} model(s)"
            )
        except Exception as e:
            # Reported as a failure so stale entity removal keeps the
            # contracts and contract assertions from the previous run.
            self.report.failure(
                title="Failed to fetch dbt Cloud contract data",
                message=(
                    "Could not query the Discovery API for contract data. "
                    "Contracts and contract assertions are not updated or "
                    "removed in this run. "
                    "Check the environment_id, token permissions, and "
                    "dbt Cloud Discovery API availability."
                ),
                context=f"environment_id={environment_id}: {e}",
            )
            data = {}

        self._discovery_contract_data[environment_id] = data
        return data

    @classmethod
    def create(cls, config_dict, ctx):
        config = DBTCloudConfig.model_validate(config_dict)
        return cls(config, ctx)

    def _is_auto_discovery_enabled(self) -> bool:
        """Check if auto-discovery mode is enabled."""
        return bool(self.config.auto_discovery and self.config.auto_discovery.enabled)

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        test_report = TestConnectionReport()
        try:
            source_config = DBTCloudConfig.parse_obj_allow_extras(config_dict)
            is_auto_discovery = (
                source_config.auto_discovery and source_config.auto_discovery.enabled
            )

            if is_auto_discovery:
                # Test auto-discovery: verify we can fetch environments
                DBTCloudSource._get_environments_for_project(
                    source_config.access_url,
                    source_config.token.get_secret_value(),
                    source_config.account_id,
                    source_config.project_id,
                )
            else:
                # Test explicit mode: verify we can query the job
                DBTCloudSource._send_graphql_query(
                    source_config.metadata_endpoint,
                    source_config.token.get_secret_value(),
                    _DBT_GRAPHQL_QUERY.format(type="tests", fields="jobId"),
                    {"jobId": source_config.job_id, "runId": source_config.run_id},
                )

            environment_id = source_config.environment_id
            if source_config.ingest_contracts and not is_auto_discovery:
                # The timing fields are requested as in the run, so a rejected
                # field fails here rather than during ingestion. Contracts
                # default to the run's environment, read from the same models.
                job_data = DBTCloudSource._send_graphql_query(
                    source_config.metadata_endpoint,
                    source_config.token.get_secret_value(),
                    _DBT_GRAPHQL_QUERY.format(
                        type="models",
                        fields="environmentId" + _DBT_GRAPHQL_TIMING_FIELDS,
                    ),
                    {"jobId": source_config.job_id, "runId": source_config.run_id},
                )
                if environment_id is None:
                    environment_id = next(
                        (
                            model["environmentId"]
                            for model in (job_data.get("job") or {}).get("models") or []
                            if model.get("environmentId")
                        ),
                        None,
                    )
            if source_config.ingest_contracts and environment_id is not None:
                discovery_data = DBTCloudSource._send_graphql_query(
                    source_config.metadata_endpoint,
                    source_config.token.get_secret_value(),
                    _DBT_DISCOVERY_CONTRACT_QUERY,
                    {
                        "environmentId": environment_id,
                        "first": 1,
                        "after": None,
                    },
                )
                if not discovery_data.get("environment"):
                    raise ValueError(
                        "Discovery API returned no environment for "
                        f"environment_id={environment_id}"
                    )

            test_report.basic_connectivity = CapabilityReport(capable=True)
        except Exception as e:
            test_report.basic_connectivity = CapabilityReport(
                capable=False, failure_reason=str(e)
            )
        return test_report

    @staticmethod
    def _send_graphql_query(
        metadata_endpoint: str, token: str, query: str, variables: Dict
    ) -> Dict:
        logger.debug(f"Sending GraphQL query to dbt Cloud: {query}")
        response = requests.post(
            metadata_endpoint,
            json={
                "query": query,
                "variables": variables,
            },
            headers={
                "Authorization": f"Bearer {token}",
                "X-dbt-partner-source": "acryldatahub",
            },
        )

        try:
            res = response.json()
            if "errors" in res:
                raise ValueError(
                    f"Unable to fetch metadata from dbt Cloud: {res['errors']}"
                )
            data = res["data"]
        except JSONDecodeError as e:
            response.raise_for_status()
            raise e

        return data

    @staticmethod
    def _fetch_discovery_contract_data(
        metadata_endpoint: str,
        token: str,
        environment_id: int,
    ) -> Dict[str, _DiscoveryContractData]:
        """Fetch per-model contract data across all pages of ``applied.models``.

        Models with ``contractEnforced=false`` are included in the result so
        the caller can distinguish "not fetched" (missing key) from "fetched
        and has no contract" (key present, ``contract_enforced=False``).
        """
        results: Dict[str, _DiscoveryContractData] = {}
        cursor: Optional[str] = None
        while True:
            data = DBTCloudSource._send_graphql_query(
                metadata_endpoint=metadata_endpoint,
                token=token,
                query=_DBT_DISCOVERY_CONTRACT_QUERY,
                variables={
                    "environmentId": environment_id,
                    "first": _DBT_DISCOVERY_CONTRACT_PAGE_SIZE,
                    "after": cursor,
                },
            )
            try:
                models_connection = data["environment"]["applied"]["models"]
            except (KeyError, TypeError) as e:
                raise ValueError(
                    f"Unexpected Discovery API response shape: {e}. "
                    f"Expected environment.applied.models in the payload."
                ) from e

            for edge in models_connection.get("edges") or []:
                node = edge.get("node") or {}
                unique_id = node.get("uniqueId")
                if not unique_id:
                    continue

                # The API returns model-level constraints only; column-level
                # constraints are not exposed, so they are not ingested here.
                model_constraints = [
                    parse_dbt_constraint(c) for c in (node.get("constraints") or [])
                ]

                raw_columns = (node.get("catalog") or {}).get("columns") or []
                contract_columns: List[DBTColumn] = [
                    DBTColumn(
                        name=col.get("name", ""),
                        comment="",
                        description=col.get("description") or "",
                        index=index,
                        data_type=col.get("type") or "",
                        constraints=[],
                    )
                    for index, col in enumerate(raw_columns)
                ]

                results[unique_id] = _DiscoveryContractData(
                    contract_enforced=bool(node.get("contractEnforced")),
                    model_constraints=model_constraints,
                    contract_columns=contract_columns,
                )

            page_info = models_connection.get("pageInfo") or {}
            if not page_info.get("hasNextPage"):
                break
            cursor = page_info.get("endCursor")
            if not cursor:
                raise ValueError(
                    "Discovery API returned hasNextPage=true with no endCursor"
                )

        return results

    @staticmethod
    def _fetch_discovery_semantic_models(
        metadata_endpoint: str,
        token: str,
        environment_id: int,
    ) -> List[Dict]:
        """Fetch semantic models from environment.definition.

        dbt Cloud's job query does not expose ``semanticModels`` on
        ``JobNode``. The definition connection is the logical manifest for
        the environment, which is where semantic models are published.
        """
        results: List[Dict] = []
        cursor: Optional[str] = None
        while True:
            data = DBTCloudSource._send_graphql_query(
                metadata_endpoint=metadata_endpoint,
                token=token,
                query=_DBT_DISCOVERY_SEMANTIC_MODELS_QUERY,
                variables={
                    "environmentId": environment_id,
                    "first": _DBT_DISCOVERY_SEMANTIC_MODEL_PAGE_SIZE,
                    "after": cursor,
                },
            )
            try:
                connection = data["environment"]["definition"]["semanticModels"]
            except (KeyError, TypeError) as e:
                raise ValueError(
                    "Unexpected Discovery API response shape: "
                    f"{e}. Expected environment.definition.semanticModels."
                ) from e

            for edge in connection.get("edges") or []:
                node = edge.get("node") or {}
                normalized = DBTCloudSource._normalize_semantic_model_node(node)
                if normalized is not None:
                    results.append(normalized)

            page_info = connection.get("pageInfo") or {}
            if not page_info.get("hasNextPage"):
                break
            cursor = page_info.get("endCursor")
            if not cursor:
                raise ValueError(
                    "Discovery API returned hasNextPage=true with no endCursor"
                )

        return results

    @staticmethod
    def _normalize_semantic_model_node(node: Dict) -> Optional[Dict]:
        """Shape a definition node so the job-node parser can read it."""
        name = node.get("name")
        if not name:
            return None
        depends_on = [
            parent["uniqueId"]
            for parent in node.get("parents") or []
            if isinstance(parent, dict)
            and isinstance(parent.get("uniqueId"), str)
            and parent["uniqueId"]
        ]
        unique_id = node.get("uniqueId")
        if not unique_id:
            package_name = node.get("packageName") or "unknown"
            unique_id = f"semantic_model.{package_name}.{name}"
        return {
            **node,
            "uniqueId": unique_id,
            "name": name,
            "resourceType": "semantic_model",
            "description": node.get("description") or "",
            "meta": node.get("meta") or {},
            "tags": node.get("tags") or [],
            "dependsOn": depends_on,
        }

    def _semantic_model_environment_id(self, raw_nodes: List[Dict]) -> Optional[int]:
        """The one environment whose definition holds the semantic layer.

        One environment, not every environment the jobs ran in: staging and
        production can hold different versions of the same semantic model, and
        the project has a single semanticModel entity, so merging them would
        make its content depend on job order. In order of preference: the
        configured environment_id, the production environment auto-discovery
        found, then the environment most of the ingested job nodes ran in.

        Unlike the contract path (_contract_environment_for_node), no
        run-environment mismatch check is needed: environment.definition is the
        environment's logical state, not a run's applied state, so there is no
        run whose nodes it could disagree with.
        """
        if self.config.environment_id is not None:
            return self.config.environment_id
        if self._auto_discovery_environment_id is not None:
            return self._auto_discovery_environment_id
        node_counts: Dict[int, int] = {}
        for node in raw_nodes:
            environment_id = node.get("environmentId")
            if isinstance(environment_id, str) and environment_id.isdigit():
                environment_id = int(environment_id)
            if isinstance(environment_id, int):
                node_counts[environment_id] = node_counts.get(environment_id, 0) + 1
        if not node_counts:
            return None
        # Most nodes first, then the lowest id, so a tie resolves the same way
        # on every run.
        chosen = min(node_counts, key=lambda env: (-node_counts[env], env))
        if len(node_counts) > 1:
            self.report.warning(
                title="dbt Cloud semantic layer read from one environment",
                message="The ingested jobs ran in several environments. "
                "Semantic models and metrics are read from one of them only. Set "
                "environment_id to choose which.",
                context=f"used environment {chosen} of {sorted(node_counts)}",
            )
        return chosen

    def _fetch_semantic_model_nodes(
        self, raw_nodes: List[Dict]
    ) -> Optional[List[Dict]]:
        """Semantic models from the chosen environment, or None if the fetch failed."""
        environment_id = self._semantic_model_environment_id(raw_nodes)
        if environment_id is None:
            self.report.failure(
                title="dbt Cloud semantic models were not fetched",
                message="Semantic models and metrics are read from the environment "
                "definition, which needs an environment id. Set "
                "environment_id, or set entities_enabled.semantic_models: NO "
                "if the semantic layer isn't used.",
            )
            return None

        logger.info(
            f"Fetching dbt Cloud semantic models for environment {environment_id}"
        )
        try:
            return self._fetch_discovery_semantic_models(
                metadata_endpoint=self.config.metadata_endpoint,
                token=self.config.token.get_secret_value(),
                environment_id=environment_id,
            )
        except Exception as e:
            # A failure, not a warning: a run that emits no semantic models
            # would have stateful ingestion soft-delete every one emitted
            # before. Same reasoning as _get_discovery_contract_data.
            self.report.failure(
                title="Failed to fetch dbt Cloud semantic models",
                message="No semantic models were ingested. Other node types were "
                "still ingested.",
                context=f"environment_id={environment_id}",
                exc=e,
            )
            return None

    def _fetch_metric_definitions(self, raw_nodes: List[Dict]) -> DBTMetricsParse:
        """Read the metrics: block from environment.definition.metrics."""
        environment_id = self._semantic_model_environment_id(raw_nodes)
        if environment_id is None:
            self.report.failure(
                title="dbt Cloud metrics were not fetched",
                message="Semantic models and metrics are read from the environment "
                "definition, which needs an environment id. Set "
                "environment_id, or set entities_enabled.semantic_models: NO "
                "if the semantic layer isn't used.",
            )
            return DBTMetricsParse()

        semantic_models = [
            node
            for node in raw_nodes
            if node.get("resourceType") == "semantic_model"
            and node.get("name")
            and node.get("uniqueId")
        ]
        semantic_model_ids = {
            node["name"].casefold(): node["uniqueId"] for node in semantic_models
        }
        create_metric_measures = {
            node["name"].casefold(): {
                measure["name"].casefold()
                for measure in node.get("measures") or []
                if isinstance(measure, dict)
                and measure.get("createMetric")
                and isinstance(measure.get("name"), str)
            }
            for node in semantic_models
        }
        logger.info(f"Fetching dbt Cloud metrics for environment {environment_id}")
        try:
            nodes = self._fetch_discovery_metrics(
                metadata_endpoint=self.config.metadata_endpoint,
                token=self.config.token.get_secret_value(),
                environment_id=environment_id,
            )
        except Exception as e:
            # A failure for the same reason as the semantic models fetch.
            self.report.failure(
                title="Failed to fetch dbt Cloud metrics",
                message="No metrics from the metrics: block were ingested. "
                "Measures with create_metric are still ingested from the "
                "semantic models.",
                context=f"environment_id={environment_id}",
                exc=e,
            )
            return DBTMetricsParse()
        metric_ids = {
            node["name"].casefold(): self._metric_unique_id(node)
            for node in nodes
            if isinstance(node.get("name"), str)
        }
        manifest_metrics: Dict[str, Dict] = {}
        for node in nodes:
            manifest_node = self._manifest_metric_node(
                node, semantic_model_ids, metric_ids, create_metric_measures
            )
            if manifest_node is not None:
                manifest_metrics.setdefault(self._metric_unique_id(node), manifest_node)
        return extract_dbt_metrics(
            manifest_metrics=manifest_metrics, tag_prefix=self.config.tag_prefix
        )

    @staticmethod
    def _fetch_discovery_metrics(
        metadata_endpoint: str,
        token: str,
        environment_id: int,
    ) -> List[Dict]:
        results: List[Dict] = []
        cursor: Optional[str] = None
        while True:
            data = DBTCloudSource._send_graphql_query(
                metadata_endpoint=metadata_endpoint,
                token=token,
                query=_DBT_DISCOVERY_METRICS_QUERY,
                variables={
                    "environmentId": environment_id,
                    "first": _DBT_DISCOVERY_SEMANTIC_MODEL_PAGE_SIZE,
                    "after": cursor,
                },
            )
            try:
                connection = data["environment"]["definition"]["metrics"]
            except (KeyError, TypeError) as e:
                raise ValueError(
                    "Unexpected Discovery API response shape: "
                    f"{e}. Expected environment.definition.metrics."
                ) from e

            for edge in connection.get("edges") or []:
                node = edge.get("node") or {}
                if node.get("name"):
                    results.append(node)

            page_info = connection.get("pageInfo") or {}
            if not page_info.get("hasNextPage"):
                break
            cursor = page_info.get("endCursor")
            if not cursor:
                raise ValueError(
                    "Discovery API returned hasNextPage=true with no endCursor"
                )
        return results

    @staticmethod
    def _metric_unique_id(node: Dict) -> str:
        unique_id = node.get("uniqueId")
        if isinstance(unique_id, str) and unique_id:
            return unique_id
        package_name = node.get("packageName")
        prefix = f"metric.{package_name}." if package_name else "metric."
        return f"{prefix}{node.get('name')}"

    def _manifest_metric_node(
        self,
        node: Dict,
        semantic_model_ids: Dict[str, str],
        metric_ids: Dict[str, str],
        create_metric_measures: Optional[Dict[str, Set[str]]] = None,
    ) -> Optional[Dict]:
        """Shape a Discovery metric as a manifest `metrics` entry.

        `typeParams` is the manifest's own `type_params` object, so the dbt Core
        parser reads measures, ratio inputs, `expr`, windows and the rest of it
        directly.

        `create_metric_measures` maps a semantic model name to the names of its
        measures with `create_metric: true`, all casefolded.
        """
        name = node.get("name")
        if not isinstance(name, str) or not name:
            return None
        raw_filter = node.get("filter")
        has_no_filters = (
            isinstance(raw_filter, dict) and raw_filter.get("where_filters") == []
        )
        if (
            raw_filter
            and not has_no_filters
            and parse_dbt_metric_filter(raw_filter) is None
        ):
            self.report.warning(
                title="Could not read a dbt Cloud metric filter",
                message="The metric's filter is in a shape this connector does not "
                "read, so the metric is emitted without it and its expression "
                "covers more rows than dbt's definition.",
                context=f"{name}: {raw_filter!r}",
            )
        raw_type = node.get("type")
        metric_type = raw_type.lower() if isinstance(raw_type, str) else None
        is_simple = metric_type in (None, METRIC_TYPE_SIMPLE)
        type_params = node.get("typeParams")
        formula = node.get("formula")
        if type_params is None and isinstance(formula, str):
            # An environment that does not return typeParams still has the
            # rendered formula. A simple metric's formula is normally its
            # measure's name, so a bare name is pointed at the measure to run
            # the aggregation path. Anything else is already an expression.
            type_params = (
                {"measure": {"name": formula}}
                if is_simple and _BARE_NAME.fullmatch(formula)
                else {"expr": formula}
            )
            self.report.warning(
                title="dbt Cloud metric has no typeParams",
                message="The metric's definition was rebuilt from its rendered "
                "formula, so its expression may be less precise than dbt's "
                "definition.",
                context=f"{name}: {formula!r}",
            )
        depends_on: List[str] = []
        semantic_model_parents: List[str] = []
        for parent in node.get("parents") or []:
            if not isinstance(parent, dict):
                continue
            parent_name = parent.get("name")
            if not isinstance(parent_name, str) or not parent_name:
                continue
            resource_type = str(parent.get("resourceType") or "").lower()
            if resource_type in {"semantic_model", "semanticmodel"}:
                semantic_model_parents.append(parent_name.casefold())
                parent_id = semantic_model_ids.get(parent_name.casefold())
            elif resource_type == "metric":
                parent_id = metric_ids.get(parent_name.casefold())
            else:
                self.report.warning(
                    title="dbt Cloud metric parent has an unexpected type",
                    message="Only semantic model and metric parents are linked, so "
                    "this metric has no lineage edge to this parent.",
                    context=f"{name} -> {parent_name} ({resource_type or 'no type'})",
                )
                continue
            if parent_id:
                depends_on.append(parent_id)
            else:
                self.report.warning(
                    title="dbt Cloud metric parent not found",
                    message="The metric names a parent that was not among the "
                    "ingested semantic models or metrics, so it has no lineage "
                    "edge to it. Either the parent failed to load, or its name "
                    "does not match.",
                    context=f"{name} -> {parent_name} ({resource_type})",
                )
        if (
            is_simple
            and isinstance(type_params, dict)
            and not type_params.get("measure")
            and any(
                name.casefold() in (create_metric_measures or {}).get(parent, set())
                for parent in semantic_model_parents
            )
        ):
            # dbt's own copy of a `create_metric: true` measure. Current dbt
            # versions return it with `measure: null` and the aggregation in
            # `metric_aggregation_params`, so point it at the same-named measure:
            # that renders the measure's aggregation rather than its bare
            # column, and marks it as dbt's echo rather than a shadowing metric.
            # The measure carries the expression, so any copy here is dropped.
            type_params = {
                key: value
                for key, value in type_params.items()
                if key not in ("expr", "metric_aggregation_params")
            }
            type_params["measure"] = {"name": name}
        return {
            "name": name,
            "label": node.get("label"),
            "description": node.get("description"),
            "type": metric_type,
            "type_params": type_params,
            "filter": raw_filter,
            "tags": [tag for tag in node.get("tags") or [] if isinstance(tag, str)]
            if isinstance(node.get("tags"), list)
            else [],
            "meta": node.get("meta") or {},
            "package_name": node.get("packageName"),
            "depends_on": {"nodes": depends_on},
        }

    @staticmethod
    def _get_jobs_for_project(
        access_url: str,
        token: str,
        account_id: int,
        project_id: int,
        environment_id: int,
    ) -> List[DBTCloudJob]:
        """Fetch all jobs for a specific project from the dbt Cloud REST API.

        Args:
            access_url: The dbt Cloud access URL.
            token: The API token for authentication.
            account_id: The dbt Cloud account ID.
            project_id: The dbt Cloud project ID.
            environment_id: The dbt Cloud environment ID.

        Returns:
            List of job dictionaries

        Raises:
            ValueError: If unable to fetch jobs from the API.
        """
        url = f"{access_url.rstrip('/')}/api/v2/accounts/{account_id}/jobs/"

        logger.debug(f"Fetching jobs for account {account_id} from dbt Cloud: {url}")
        # The endpoint pages at 100 jobs; without paging, a project with more
        # jobs silently ingested a truncated set.
        jobs: List[DBTCloudJob] = []
        offset = 0
        while True:
            response = requests.get(
                url,
                headers={
                    "Authorization": f"Token {token}",
                    "Content-Type": "application/json",
                },
                params={
                    "project_id": project_id,
                    "environment_id": environment_id,
                    "limit": _DBT_CLOUD_JOBS_PAGE_SIZE,
                    "offset": offset,
                },
            )

            try:
                response.raise_for_status()
                data = response.json()
            except requests.exceptions.RequestException as e:
                logger.debug(
                    f"Unable to fetch jobs from dbt Cloud API: {e}", exc_info=True
                )
                raise ValueError(
                    f"Failed to fetch jobs from dbt Cloud API. Status code: {response.status_code}"
                ) from e
            except JSONDecodeError as e:
                logger.debug(
                    f"Invalid JSON response from dbt Cloud API: {e}", exc_info=True
                )
                raise ValueError(
                    "Received invalid JSON response from dbt Cloud API"
                ) from e

            page = data.get("data") or []
            jobs.extend(
                DBTCloudJob(
                    id=job["id"],
                    generate_docs=job["generate_docs"],
                    job_type=job.get("job_type"),
                )
                for job in page
            )
            offset += len(page)
            total_count = ((data.get("extra") or {}).get("pagination") or {}).get(
                "total_count"
            )
            if total_count is not None and offset >= total_count:
                break
            if not page:
                if total_count is not None:
                    # A partial job list would drop the tests only the missing
                    # jobs ran and let stale-entity removal soft-delete them,
                    # so fail the run like any other listing error.
                    raise ValueError(
                        f"dbt Cloud returned no jobs at offset {offset} although "
                        f"it reports {total_count} jobs for the project."
                    )
                break
            if total_count is None and len(page) < _DBT_CLOUD_JOBS_PAGE_SIZE:
                break

        logger.info(f"Found {len(jobs)} jobs in dbt Cloud account {account_id}")
        return jobs

    @staticmethod
    def _get_environments_for_project(
        access_url: str, token: str, account_id: int, project_id: int
    ) -> List[DBTCloudEnvironment]:
        """Fetch environments for a specific project from the dbt Cloud REST API.

        Args:
            access_url: The dbt Cloud access URL.
            token: The API token for authentication.
            account_id: The dbt Cloud account ID.
            project_id: The dbt Cloud project ID.

        Returns:
            List of environment dictionaries.

        Raises:
            ValueError: If unable to fetch environments from the API.
        """
        url = f"{access_url.rstrip('/')}/api/v2/accounts/{account_id}/environments/"

        logger.debug(
            f"Fetching environments for project {project_id} from dbt Cloud: {url}"
        )
        response = requests.get(
            url,
            headers={
                "Authorization": f"Token {token}",
                "Content-Type": "application/json",
            },
            params={"project_id": project_id},
        )

        try:
            response.raise_for_status()
            data = response.json()
            environments = []
            logger.debug(
                f"Found {len(data.get('data', []))} environments for project {project_id}"
            )
            for environment in data.get("data", []):
                deployment_type = environment.get("deployment_type")
                if deployment_type is None:
                    logger.debug(
                        f"Skipping environment {environment['id']} with null deployment_type"
                    )
                    continue
                environments.append(
                    DBTCloudEnvironment(
                        id=environment["id"],
                        deployment_type=DBTCloudDeploymentType(deployment_type),
                    )
                )

            logger.debug(
                f"Processed {len(environments)} environments out of {len(data.get('data', []))} for project {project_id}"
            )
            return environments
        except requests.exceptions.RequestException as e:
            logger.debug(
                f"Unable to fetch environments from dbt Cloud API: {e}", exc_info=True
            )
            raise ValueError(
                f"Failed to fetch environments from dbt Cloud API. Status code: {response.status_code}: {str(e)}"
            ) from e
        except JSONDecodeError as e:
            logger.debug(
                f"Invalid JSON response from dbt Cloud API: {e}", exc_info=True
            )
            raise ValueError("Received invalid JSON response from dbt Cloud API") from e

    def _auto_discover_projects_and_jobs(self) -> List[int]:
        """Auto-discover jobs for the configured project.

        Returns:
            List of job IDs to ingest.
        """
        if not self._is_auto_discovery_enabled():
            return []
        assert self.config.auto_discovery is not None
        logger.info(
            f"Starting auto-discovery for project {self.config.project_id} in account {self.config.account_id}"
        )

        # Fetch and find production environment
        try:
            environments: List[DBTCloudEnvironment] = (
                self._get_environments_for_project(
                    self.config.access_url,
                    self.config.token.get_secret_value(),
                    self.config.account_id,
                    self.config.project_id,
                )
            )
        except Exception as e:
            logger.error(
                f"Failed to fetch environments for project {self.config.project_id}: {e}"
            )
            raise

        production_env = next(
            (
                env
                for env in environments
                if env.deployment_type == DBTCloudDeploymentType.PRODUCTION
            ),
            None,
        )
        if not production_env:
            raise ValueError(
                f"Could not find production environment for project {self.config.project_id}"
            )

        logger.info(
            f"Found production environment {production_env.id} for project {self.config.project_id}"
        )
        self._auto_discovery_environment_id = production_env.id

        # Fetch and filter jobs
        try:
            all_jobs: List[DBTCloudJob] = self._get_jobs_for_project(
                self.config.access_url,
                self.config.token.get_secret_value(),
                self.config.account_id,
                self.config.project_id,
                production_env.id,
            )
            self.report.total_jobs_retreived_from_api = len(all_jobs)
        except Exception as e:
            logger.error(
                f"Failed to fetch jobs for project {self.config.project_id}: {e}"
            )
            raise

        # Filter jobs by job_id_pattern, job_type_pattern and optionally by
        # generate_docs
        filtered_job_ids: List[int] = []
        pattern_matched_jobs = 0
        for job in all_jobs:
            passes_docs_check = (
                not self.config.auto_discovery.require_generate_docs
                or job.generate_docs
            )
            passes_id_check = self.config.auto_discovery.job_id_pattern.allowed(
                str(job.id)
            )
            passes_type_check = self.config.auto_discovery.job_type_pattern.allowed(
                job.job_type or ""
            )
            passes_pattern_check = passes_id_check and passes_type_check

            if passes_pattern_check:
                pattern_matched_jobs += 1
            if passes_docs_check and passes_pattern_check:
                filtered_job_ids.append(job.id)
            else:
                self.report.total_jobs_processed_skipped += 1
                skip_reasons = []
                if not passes_id_check:
                    skip_reasons.append("did not match job_id_pattern")
                if not passes_type_check:
                    skip_reasons.append(
                        f"did not match job_type_pattern (job_type={job.job_type})"
                    )
                if not passes_docs_check:
                    skip_reasons.append("generate_docs is not enabled")
                reason_str = " and ".join(skip_reasons)
                # generate_docs is only relevant when require_generate_docs filters on it
                req_docs = self.config.auto_discovery.require_generate_docs
                logger.debug(
                    "Skipping job %s: reason=%s, matches_pattern=%s%s",
                    job.id,
                    reason_str,
                    passes_pattern_check,
                    f", generate_docs={job.generate_docs}" if req_docs else "",
                )
                self.report.warning(
                    title="DBT Cloud Jobs Skipped Processing",
                    message="Job was skipped during auto-discovery",
                    context=f"job_id={job.id}, account_id={self.config.account_id}, project_id={self.config.project_id}, environment_id={production_env.id}, reason={reason_str}",
                )

        if not filtered_job_ids:
            # Empty here means one of: no jobs at all, none match the pattern,
            # or every pattern-matched job lacks "Generate docs on run".
            if not all_jobs:
                message = (
                    f"No jobs found in production environment {production_env.id}. "
                    "Check that the environment has jobs and that the token can see them."
                )
            elif not pattern_matched_jobs:
                message = (
                    "No job in the production environment matches both "
                    "auto_discovery.job_id_pattern and auto_discovery.job_type_pattern."
                )
            else:
                message = (
                    "Every job matching auto_discovery.job_id_pattern and "
                    'auto_discovery.job_type_pattern has "Generate docs on run" turned '
                    "off, and auto_discovery.require_generate_docs is enabled."
                )
            self.report.failure(
                title="No dbt Cloud jobs discovered",
                message=f"{message} Nothing was ingested.",
                context=f"account_id={self.config.account_id}, "
                f"project_id={self.config.project_id}, "
                f"environment_id={production_env.id}, "
                f"jobs_retrieved={len(all_jobs)}",
            )

        logger.info(
            f"Auto-discovery completed: found {len(filtered_job_ids)} jobs to ingest for project {self.config.project_id}"
        )
        return filtered_job_ids

    def _fetch_nodes_and_exposures(self) -> Tuple[List[DBTNode], List[DBTExposure]]:
        # In dbt Cloud, commands are scheduled as part of jobs, where each job
        # can have multiple runs. Explicit mode reads one job and warns when
        # data is missing; auto-discovery reads every discovered job and
        # reconciles their batches in _merge_job_batches.
        # TODO: model dbt Cloud jobs/runs in DataHub as DataProcesses or DataJobs.

        job_ids_to_ingest: List[int] = []
        run_id: Optional[int] = self.config.run_id
        if self._is_auto_discovery_enabled():
            logger.info("Auto-discovery mode: discovering jobs for configured project")
            job_ids_to_ingest = self._auto_discover_projects_and_jobs()
            if not job_ids_to_ingest:
                return [], []
            run_id = None  # Always use latest run in auto-discovery
        else:
            assert self.config.job_id is not None
            logger.info(f"Explicit mode: ingesting single job {self.config.job_id}")
            job_ids_to_ingest = [self.config.job_id]

        # Fetch nodes from all jobs
        raw_nodes = []
        raw_exposures = []
        for job_id in job_ids_to_ingest:
            self.report.processed_jobs_list.append(job_id)
            self.report.total_jobs_processed += 1
            for node_type, fields in _DBT_FIELDS_BY_TYPE.items():
                try:
                    logger.info(
                        f"Fetching {node_type} from dbt Cloud for job_id: {job_id}"
                    )
                    data = self._send_graphql_query(
                        metadata_endpoint=self.config.metadata_endpoint,
                        token=self.config.token.get_secret_value(),
                        query=_DBT_GRAPHQL_QUERY.format(type=node_type, fields=fields),
                        variables={
                            "jobId": job_id,
                            "runId": run_id,
                        },
                    )

                    if node_type == "exposures":
                        raw_exposures.extend(data["job"][node_type])
                    else:
                        raw_nodes.extend(data["job"][node_type])
                except Exception as e:
                    # An unread node type is not evidence that its entities were deleted.
                    self.report.failure(
                        title="Failed to fetch dbt Cloud nodes",
                        message="No metadata was ingested for this node type "
                        "from this job. Ingestion continued with the other "
                        "node types and jobs.",
                        context=f"{node_type} from job {job_id}",
                        exc=e,
                    )
                    continue

        if self.config.entities_enabled.can_emit_semantic_models:
            semantic_model_nodes = self._fetch_semantic_model_nodes(raw_nodes)
            # Metrics link to the semantic models, so without them every metric
            # would be emitted with no lineage, replacing the lineage an earlier
            # run wrote. The failure is already reported; emit no metrics.
            if semantic_model_nodes is not None:
                raw_nodes.extend(semantic_model_nodes)
                self._cloud_metrics = self._fetch_metric_definitions(raw_nodes)

        if (
            self._is_auto_discovery_enabled()
            and self.config.auto_discovery is not None
            and self.config.auto_discovery.node_merge_strategy == "latest_build"
        ):
            nodes, exposures = self._merge_job_batches(
                raw_nodes=raw_nodes, raw_exposures=raw_exposures
            )
        else:
            nodes = [self._parse_into_dbt_node(node) for node in raw_nodes]
            exposures = [self._parse_into_dbt_exposure(exp) for exp in raw_exposures]

        # Resolve database/schema for semantic models from their upstream nodes
        semantic_models_needing_resolution = [
            n
            for n in nodes
            if n.node_type == "semantic_model" and (not n.database or not n.schema)
        ]
        if semantic_models_needing_resolution:
            nodes_by_name = {node.dbt_name: node for node in nodes}
            for node in semantic_models_needing_resolution:
                for upstream_name in node.upstream_nodes:
                    if upstream_name in nodes_by_name:
                        ref_node = nodes_by_name[upstream_name]
                        if not node.database and ref_node.database:
                            object.__setattr__(node, "database", ref_node.database)
                        if not node.schema and ref_node.schema:
                            object.__setattr__(node, "schema", ref_node.schema)
                        break

        # Track semantic model count
        semantic_model_count = sum(
            1 for node in nodes if node.node_type == "semantic_model"
        )
        if semantic_model_count > 0:
            self.report.num_semantic_models_emitted = semantic_model_count
            logger.info(
                f"Fetched {semantic_model_count} semantic models from dbt Cloud"
            )

        return nodes, exposures

    def _merge_job_batches(
        self, *, raw_nodes: List[Dict], raw_exposures: List[Dict]
    ) -> Tuple[List[DBTNode], List[DBTExposure]]:
        """Reconcile the per-job Discovery batches into one copy per node."""
        merged = _merge_raw_nodes(raw_nodes=raw_nodes, raw_exposures=raw_exposures)
        self.report.auto_discovery_node_copies_seen = merged.copies_seen
        self.report.auto_discovery_nodes_merged = merged.nodes_merged
        self.report.auto_discovery_padding_rows_dropped = merged.padding_dropped
        self.report.auto_discovery_exposures_deduplicated = (
            merged.exposures_deduplicated
        )

        nodes = [self._parse_into_dbt_node(node) for node in merged.nodes]
        nodes_by_name = {node.dbt_name: node for node in nodes}
        for raw_copy in merged.extra_test_copies:
            extra_results = self._parse_into_dbt_node(raw_copy).test_results
            nodes_by_name[raw_copy["uniqueId"]].test_results.extend(extra_results)
            self.report.auto_discovery_test_results_merged += len(extra_results)

        winners_by_id = {node["uniqueId"]: node for node in merged.nodes}
        for unique_id in merged.not_built_by_any_job:
            self.report.auto_discovery_nodes_not_built_by_any_job += 1
            self.report.auto_discovery_nodes_not_built_by_any_job_list.append(unique_id)
            winner = winners_by_id[unique_id]
            # Seeds and snapshots are routinely built by no job's latest run,
            # so only a model warrants a warning; the list above has them all.
            if winner["resourceType"] != "model":
                continue
            self.report.warning(
                title="dbt Cloud node not built by any discovered job",
                message="No discovered job's latest run built this node, so its "
                "metadata comes from the most recently started run that saw it "
                "and may be stale until a job builds it.",
                context=f"{unique_id} (kept copy from job {winner.get('jobId')}, "
                f"run {winner.get('runId')})",
            )

        return nodes, [self._parse_into_dbt_exposure(exp) for exp in merged.exposures]

    def load_projects(self) -> Iterator[DBTProject]:
        nodes, exposures = self._fetch_nodes_and_exposures()
        yield DBTProject(
            nodes=nodes,
            exposures=exposures,
            metrics=self._cloud_metrics,
            platform_instance=self.config.platform_instance,
            # No manifest metadata; the semantic-model path infers the project
            # name from the nodes' packageName.
            project_name=None,
            manifest_path=None,
            artifact_props={"account_id": str(self.config.account_id)},
            catalog_generated_at=None,
            manifest_generated_at=None,
        )

    def _extract_code_fields(
        self, node: Dict, materialization: Optional[str]
    ) -> Tuple[Optional[str], Optional[str]]:
        """Extract raw_code and compiled_code from a node."""
        key = node["uniqueId"]
        resource_type = node["resourceType"]

        if resource_type in {"model", "seed", "snapshot"}:
            status = node["status"]
            if status is None and materialization != "ephemeral":
                self.report.warning(
                    title="Schema information may be incomplete",
                    message="Some nodes are missing the `status` field, which dbt uses to track the status of the node in the target database.",
                    context=key,
                )

            raw_code = node["rawCode"] or node["rawSql"]
            compiled_code = node["compiledCode"] or node["compiledSql"]

            if not compiled_code:
                self.report.warning(
                    title="Missing compiled_code",
                    message="compiled_code is missing, column-level lineage will not be available for this model",
                    context=f"{key}: materialization={materialization}",
                )
            return raw_code, compiled_code

        return None, None

    def _extract_test_info(
        self, node: Dict
    ) -> Tuple[Optional[DBTTest], Optional[DBTTestResult]]:
        """Extract test info and result from a test node."""
        # A generic test depends on its `test_<name>` macro. A singular test has no such
        # macro (it may still call other macros), so like dbt Core it gets no test type.
        qualified_test_name = ""

        for dependency in node["dependsOn"]:
            if dependency.startswith("macro."):
                _, macro = dependency.split(".", 1)
                namespace, _, macro_name = macro.rpartition(".")
                if not macro_name.startswith("test_"):
                    continue
                if namespace == "dbt":
                    macro = macro_name[len("test_") :]

                qualified_test_name = macro
                break

        test_info = DBTTest(
            qualified_test_name=qualified_test_name,
            column_name=node["columnName"],
            kw_args={},  # TODO: dbt Cloud doesn't expose the args.
        )

        if node["skip"]:
            return test_info, None

        # Like dbt Core, stamp the result with the test's execute start time, or
        # the run step's generation time. A run event's timestamp is part of its
        # timeseries document id, so a wall-clock fallback would add a new result
        # every time the same dbt run is ingested; skip the result instead.
        timestamp = node.get("executeStartedAt") or node.get("runGeneratedAt")
        if not timestamp:
            self.report.num_test_results_missing_execution_time += 1
            self.report.warning(
                title="dbt Cloud test results without an execution time not emitted",
                message="The dbt Cloud Discovery API returned no execution time for "
                "these tests, so their results were not emitted.",
                context=node["uniqueId"],
            )
            return test_info, None

        test_result = DBTTestResult(
            invocation_id=f"job{node['jobId']}-run{node['runId']}",
            execution_time=parse_dbt_timestamp(timestamp),
            status=node["status"],
            native_results={
                key: str(node[key])
                for key in {
                    "columnName",
                    "error",
                    "fail",
                    "warn",
                    "skip",
                    "state",
                    "status",
                }
            },
        )
        return test_info, test_result

    def _extract_model_performance(self, node: Dict) -> List[DBTModelPerformance]:
        """Map job-scoped model status/error onto DBTModelPerformance.

        Only feeds contract run events. Uses the model's execute timings so
        re-ingesting a run does not add new run events. A success without
        timings did not execute the model (as for ``dbt compile``), so it is
        marked as not built; an error without timings (e.g. a contract
        preflight failure) is stamped with the run's ``runGeneratedAt``, and
        with ingestion time only if that is missing too. The record is marked
        inferred, keeping it out of process-run emission.
        """
        if node.get("skip"):
            return []
        status = (node.get("status") or "").lower()
        if status not in {"success", "error"}:
            return []
        started = node.get("executeStartedAt")
        completed = node.get("executeCompletedAt")
        generated = node.get("runGeneratedAt")
        started_at = parse_dbt_timestamp(started) if started else None
        completed_at = parse_dbt_timestamp(completed) if completed else None
        generated_at = parse_dbt_timestamp(generated) if generated else None
        end_time = completed_at or started_at or generated_at or datetime.now()
        start_time = started_at or end_time
        job_id = node.get("jobId")
        run_id = node.get("runId")
        return [
            DBTModelPerformance(
                run_id=f"job{job_id}-run{run_id}",
                status=status,
                start_time=start_time,
                end_time=end_time,
                message=node.get("error"),
                timing_inferred=True,
                built_relation=status == "error" or bool(started_at or completed_at),
            )
        ]

    def _parse_into_dbt_node(self, node: Dict) -> DBTNode:
        key = node["uniqueId"]
        resource_type = node["resourceType"]

        name = node["name"]
        # A dbt source's physical table name is carried in `identifier` (sources have
        # no `alias`), so always resolve to it; otherwise a renamed source builds its
        # URN from the logical name and lineage/siblings never link to the real table.
        # The legacy `use_identifiers` flag additionally applies `identifier` to
        # models. Mirrors dbt_core.extract_dbt_entities.
        if node.get("identifier") and (
            self.config.use_identifiers or resource_type == "source"
        ):
            name = node["identifier"]
        if resource_type != "test" and node.get("alias"):
            name = node["alias"]

        comment = node.get("comment", "")
        # description is table-level (more specific), sourceDescription is schema-level
        table_level_desc = node.get("description")
        schema_level_desc = node.get("sourceDescription")
        description = table_level_desc or schema_level_desc or ""

        if resource_type == "model":
            materialization = node["materializedType"]
        elif resource_type == "snapshot":
            materialization = "snapshot"
        else:
            materialization = None

        if resource_type == "snapshot":
            upstream_nodes = [
                obj["uniqueId"]
                for obj in [
                    *node.get("parentsModels", []),
                    *node.get("parentsSources", []),
                ]
            ]
        else:
            upstream_nodes = node.get("dependsOn", [])

        catalog_type = node.get("type")
        meta = node["meta"]
        # Note: node["owner"] contains the database user, not the meta property.
        # We use meta.owner to match dbt_core.py behavior.
        owner = meta.get("owner")
        tags = [self.config.tag_prefix + tag for tag in node["tags"]]

        raw_code, compiled_code = self._extract_code_fields(node, materialization)

        max_loaded_at = None
        freshness_info = None
        if resource_type == "source":
            max_loaded_at_str = node["maxLoadedAt"]
            if max_loaded_at_str:
                max_loaded_at = parse_dbt_timestamp(max_loaded_at_str)
                if max_loaded_at.year <= 1:
                    max_loaded_at = None

            freshness_state = node.get("state")
            if freshness_state and node.get("freshnessChecked"):
                snapshotted_at_str = node.get("snapshottedAt")
                snapshotted_at = (
                    parse_dbt_timestamp(snapshotted_at_str)
                    if snapshotted_at_str
                    else None
                )
                criteria = node.get("criteria", {})

                if max_loaded_at and snapshotted_at:
                    freshness_info = DBTFreshnessInfo(
                        invocation_id=f"job{node['jobId']}-run{node['runId']}",
                        status=freshness_state.lower(),
                        max_loaded_at=max_loaded_at,
                        snapshotted_at=snapshotted_at,
                        max_loaded_at_time_ago_in_s=node.get(
                            "maxLoadedAtTimeAgoInS", 0.0
                        ),
                        warn_after=parse_freshness_criteria(criteria.get("warnAfter")),
                        error_after=parse_freshness_criteria(
                            criteria.get("errorAfter")
                        ),
                    )

        columns: List[DBTColumn] = []
        semantic_model_def: Optional[DBTSemanticModelDefinition] = None
        if resource_type == "semantic_model":
            parsed = parse_semantic_model(node)
            semantic_model_def = parsed.definition
            if parsed.discarded:
                self.report.warning(
                    title="Could not read part of a dbt semantic model",
                    message="Some entities, dimensions or measures were skipped "
                    "because the Discovery API response did not have the "
                    "expected shape. The emitted schema is incomplete.",
                    context=f"{key}: {'; '.join(parsed.discarded)}",
                )
            columns = convert_semantic_model_fields_to_columns(semantic_model_def)
        elif "columns" in node and node["columns"] is not None:
            # columns will be empty for ephemeral models
            columns = list(
                sorted(
                    [self._parse_into_dbt_column(column) for column in node["columns"]],
                    key=lambda c: c.index,
                )
            )

        # Contract data lives on environment.applied.models in the Discovery
        # API, not on the job-scoped query everything else uses. The contract
        # checksum is not exposed there.
        contract = None
        contract_columns: Optional[List[DBTColumn]] = None
        model_constraints: List[DBTConstraint] = []
        contract_environment = (
            self._contract_environment_for_node(node)
            if resource_type == "model" and self.config.ingest_contracts
            else None
        )
        if contract_environment is not None:
            discovery_data = self._get_discovery_contract_data(
                contract_environment
            ).get(key)
            if discovery_data and discovery_data.contract_enforced:
                contract = DBTContract(enforced=True, checksum=None)
                model_constraints = discovery_data.model_constraints
                contract_columns = discovery_data.contract_columns or None

        test_info = None
        test_result = None
        if resource_type == "test":
            test_info, test_result = self._extract_test_info(node)

        # Determine language - semantic models are YAML, others are SQL
        language = "yaml" if resource_type == "semantic_model" else "sql"

        return DBTNode(
            dbt_name=key,
            # TODO: Get the dbt adapter natively.
            dbt_adapter=self.config.target_platform,
            dbt_package_name=node.get("packageName"),
            database=node.get("database"),
            schema=node.get("schema"),
            name=name,
            alias=node.get("alias"),
            identifier=node.get("identifier"),
            dbt_file_path=None,  # TODO: Get this from the dbt API.
            node_type=resource_type,
            max_loaded_at=max_loaded_at,
            comment=comment,
            description=description,
            upstream_nodes=upstream_nodes,
            materialization=materialization,
            catalog_type=catalog_type,
            missing_from_catalog=False,  # This doesn't really apply to dbt Cloud.
            meta=meta,
            query_tag={},  # TODO: Get this from the dbt API.
            tags=tags,
            owner=owner,
            language=language,
            raw_code=raw_code,
            compiled_code=compiled_code,
            columns=columns,
            test_info=test_info,
            test_results=[test_result] if test_result else [],
            model_performances=(
                self._extract_model_performance(node) if contract is not None else []
            ),
            freshness_info=freshness_info,
            semantic_model_def=semantic_model_def,
            contract=contract,
            model_constraints=model_constraints,
            contract_columns=contract_columns,
        )

    def _parse_into_dbt_column(
        self,
        column: Dict,
    ) -> DBTColumn:
        return DBTColumn(
            name=column["name"],
            comment=column.get("comment", ""),
            description=column["description"],
            # For some reason, the index sometimes comes back as None from the dbt Cloud API.
            # In that case, we just assume that the column is at the end of the table by
            # assigning it a very large index.
            index=column["index"] if column["index"] is not None else 10**6,
            data_type=column["type"],
            meta=column["meta"],
            tags=column["tags"],
            constraints=[],  # dbt Cloud doesn't expose column constraints via API
        )

    def _parse_into_dbt_exposure(self, exposure: Dict) -> DBTExposure:
        """Parse a raw exposure from dbt Cloud API into a DBTExposure object."""
        tags = exposure.get("tags", [])
        tags = [self.config.tag_prefix + tag for tag in tags] if tags else []

        depends_on = exposure.get("dependsOn", [])
        # dependsOn in GraphQL response is a list of unique IDs
        depends_on_nodes = depends_on if isinstance(depends_on, list) else []

        raw_type = exposure.get("exposureType", "dashboard")
        exposure_type: Literal[
            "dashboard", "notebook", "ml", "application", "analysis"
        ] = cast(
            Literal["dashboard", "notebook", "ml", "application", "analysis"],
            raw_type if raw_type in DBT_EXPOSURE_TYPES else "dashboard",
        )
        raw_maturity = exposure.get("maturity")
        maturity = raw_maturity if raw_maturity in DBT_EXPOSURE_MATURITY else None

        return DBTExposure(
            name=exposure["name"],
            unique_id=exposure["uniqueId"],
            type=exposure_type,
            owner_name=exposure.get("ownerName"),
            owner_email=exposure.get("ownerEmail"),
            description=exposure.get("description"),
            url=exposure.get("url"),
            maturity=maturity,
            depends_on=depends_on_nodes,
            tags=tags,
            meta=exposure.get("meta", {}) if exposure.get("meta") else {},
            dbt_package_name=exposure.get("packageName"),
        )

    def get_external_url(self, node: DBTNode) -> Optional[str]:
        if self.config.external_url_mode == "explore":
            return f"{self.config.access_url}/explore/{self.config.account_id}/projects/{self.config.project_id}/environments/production/details/{node.dbt_name}"
        else:
            return f"{self.config.access_url}/develop/{self.config.account_id}/projects/{self.config.project_id}"
