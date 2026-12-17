import re
from typing import (
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
)

from datahub.configuration.common import AllowDenyPattern
from datahub.emitter.mce_builder import (
    make_data_flow_urn,
    make_data_platform_urn,
    make_dataplatform_instance_urn,
    make_dataset_urn_with_platform_instance,
    make_domain_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_builder import (
    ContainerKey,
    DatabaseKey,
    SchemaKey,
    StructuredPropertyValues,
    add_dataset_to_container,
    add_domain_to_entity_wu,
    gen_containers,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.metadata.com.linkedin.pegasus2avro.dataset import UpstreamLineage
from datahub.metadata.com.linkedin.pegasus2avro.schema import SchemaField
from datahub.metadata.schema_classes import DataPlatformInstanceClass
from datahub.metadata.urns import (
    DataFlowUrn,
    DataJobUrn,
    StructuredPropertyUrn,
)
from datahub.utilities.registries.domain_registry import DomainRegistry
from datahub.utilities.urns.dataset_urn import DatasetUrn
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.urn import guess_entity_type

ARRAY_TOKEN = "[type=array]"
UNION_TOKEN = "[type=union]"
KEY_SCHEMA_PREFIX = "[key=True]."
VERSION_PREFIX = "[version=2.0]."


def gen_schema_key(
    db_name: str,
    schema: str,
    platform: str,
    platform_instance: Optional[str],
    env: Optional[str],
) -> SchemaKey:
    return SchemaKey(
        database=db_name,
        schema=schema,
        platform=platform,
        instance=platform_instance,
        env=env,
        backcompat_env_as_instance=True,
    )


def gen_database_key(
    database: str, platform: str, platform_instance: Optional[str], env: Optional[str]
) -> DatabaseKey:
    return DatabaseKey(
        database=database,
        platform=platform,
        instance=platform_instance,
        env=env,
        backcompat_env_as_instance=True,
    )


def gen_schema_container(
    schema: str,
    database: str,
    sub_types: List[str],
    database_container_key: ContainerKey,
    schema_container_key: ContainerKey,
    domain_registry: Optional[DomainRegistry] = None,
    domain_config: Optional[Dict[str, AllowDenyPattern]] = None,
    name: Optional[str] = None,
    description: Optional[str] = None,
    owner_urn: Optional[str] = None,
    ownership_type: Optional[str] = None,
    external_url: Optional[str] = None,
    tags: Optional[List[str]] = None,
    qualified_name: Optional[str] = None,
    created: Optional[int] = None,
    last_modified: Optional[int] = None,
    extra_properties: Optional[Dict[str, str]] = None,
    structured_properties: Optional[
        Mapping[StructuredPropertyUrn, StructuredPropertyValues]
    ] = None,
) -> Iterable[MetadataWorkUnit]:
    domain_urn: Optional[str] = None
    if domain_registry:
        assert domain_config
        domain_urn = gen_domain_urn(
            f"{database}.{schema}",
            domain_config=domain_config,
            domain_registry=domain_registry,
        )

    yield from gen_containers(
        container_key=schema_container_key,
        name=name if name else schema,
        sub_types=sub_types,
        parent_container_key=database_container_key,
        domain_urn=domain_urn,
        external_url=external_url,
        description=description,
        created=created,
        last_modified=last_modified,
        tags=tags,
        owner_urn=owner_urn,
        ownership_type=ownership_type,
        qualified_name=qualified_name,
        extra_properties=extra_properties,
        structured_properties=structured_properties,
    )


def gen_domain_urn(
    dataset_name: str,
    domain_config: Dict[str, AllowDenyPattern],
    domain_registry: DomainRegistry,
) -> Optional[str]:
    domain_urn: Optional[str] = None

    domain: str
    pattern: AllowDenyPattern
    for domain, pattern in domain_config.items():
        if pattern.allowed(dataset_name):
            domain_urn = make_domain_urn(domain_registry.get_domain_urn(domain))

    return domain_urn


def gen_database_container(
    database: str,
    database_container_key: ContainerKey,
    sub_types: List[str],
    domain_config: Optional[Dict[str, AllowDenyPattern]] = None,
    domain_registry: Optional[DomainRegistry] = None,
    name: Optional[str] = None,
    description: Optional[str] = None,
    owner_urn: Optional[str] = None,
    external_url: Optional[str] = None,
    tags: Optional[List[str]] = None,
    qualified_name: Optional[str] = None,
    created: Optional[int] = None,
    last_modified: Optional[int] = None,
    extra_properties: Optional[Dict[str, str]] = None,
    structured_properties: Optional[
        Mapping[StructuredPropertyUrn, StructuredPropertyValues]
    ] = None,
) -> Iterable[MetadataWorkUnit]:
    domain_urn: Optional[str] = None
    if domain_registry:
        assert domain_config
        domain_urn = gen_domain_urn(
            database, domain_config=domain_config, domain_registry=domain_registry
        )

    yield from gen_containers(
        container_key=database_container_key,
        name=name if name else database,
        sub_types=sub_types,
        domain_urn=domain_urn,
        external_url=external_url,
        description=description,
        created=created,
        last_modified=last_modified,
        tags=tags,
        owner_urn=owner_urn,
        qualified_name=qualified_name,
        extra_properties=extra_properties,
        structured_properties=structured_properties,
    )


def add_table_to_schema_container(
    dataset_urn: str,
    parent_container_key: ContainerKey,
) -> Iterable[MetadataWorkUnit]:
    yield from add_dataset_to_container(
        container_key=parent_container_key,
        dataset_urn=dataset_urn,
    )


def get_domain_wu(
    dataset_name: str,
    entity_urn: str,
    domain_config: Dict[str, AllowDenyPattern],
    domain_registry: DomainRegistry,
) -> Iterable[MetadataWorkUnit]:
    domain_urn = gen_domain_urn(dataset_name, domain_config, domain_registry)
    if domain_urn:
        yield from add_domain_to_entity_wu(
            entity_urn=entity_urn,
            domain_urn=domain_urn,
        )


def get_dataplatform_instance_aspect(
    dataset_urn: str, platform: str, platform_instance: Optional[str]
) -> Optional[MetadataWorkUnit]:
    # If we are a platform instance based source, emit the instance aspect
    if platform_instance:
        aspect = DataPlatformInstanceClass(
            platform=make_data_platform_urn(platform),
            instance=make_dataplatform_instance_urn(platform, platform_instance),
        )

        return MetadataChangeProposalWrapper(
            entityUrn=dataset_urn,
            aspect=aspect,
        ).as_workunit()
    else:
        return None


def gen_lineage(
    dataset_urn: str,
    upstream_lineage: Optional[UpstreamLineage],
) -> Iterable[MetadataWorkUnit]:
    if upstream_lineage is not None:
        lineage_workunits = [
            MetadataChangeProposalWrapper(
                entityUrn=dataset_urn, aspect=upstream_lineage
            ).as_workunit()
        ]

        yield from lineage_workunits


# downgrade a schema field
def downgrade_schema_field_from_v2(field: SchemaField) -> SchemaField:
    field.fieldPath = DatasetUrn.get_simple_field_path_from_v2_field_path(
        field.fieldPath
    )
    return field


# downgrade a list of schema fields
def downgrade_schema_from_v2(
    canonical_schema: List[SchemaField],
) -> List[SchemaField]:
    return [downgrade_schema_field_from_v2(field) for field in canonical_schema]


# v2 is only required in case UNION or ARRAY types are present- all other types can be represented in v1 paths
def schema_requires_v2(canonical_schema: List[SchemaField]) -> bool:
    for field in canonical_schema:
        field_name = field.fieldPath
        if ARRAY_TOKEN in field_name or UNION_TOKEN in field_name:
            return True
    return False


CHECK_TABLE_TABLE_PART_SEPARATOR_PATTERN = re.compile("\\\\?\\.")


def check_table_with_profile_pattern(
    profile_pattern: AllowDenyPattern, table_name: str
) -> bool:
    parts = len(table_name.split("."))
    allow_list: List[str] = []

    for pattern in profile_pattern.allow:
        replaced_pattern = pattern.replace(".*", "").replace(".+", "")
        splits = re.split(CHECK_TABLE_TABLE_PART_SEPARATOR_PATTERN, replaced_pattern)
        if parts + 1 == len(splits):
            table_pattern = pattern[: pattern.find(splits[-2]) + len(splits[-2])]
            allow_list.append(table_pattern + "$")
        else:
            allow_list.append(pattern)

    table_allow_deny_pattern = AllowDenyPattern(
        allow=allow_list, deny=profile_pattern.deny
    )
    return table_allow_deny_pattern.allowed(table_name)


class UnreadSqlDatabases:
    """The databases a SQL source could not read this run, as one stale-removal
    matcher.

    A database's datasets, and the stored-procedure flows and jobs under it, are
    matched by name: they are named `<database>.…`, after the platform instance.
    Names are compared exactly, as database names are case-sensitive, unless
    `lowercase_urns` says the source lowercased its dataset URNs.

    A name can start with more than one database's prefix (`my_db.` and
    `my_db.x.`); it belongs to the longest one among the databases this matcher
    was told about, read or not. A read database it was not told about can still
    have its stale entities kept by a shorter unread name.

    Container URNs hash their key and cannot be attributed to a database
    reliably: a schema may be empty, or named in a different case than the
    lowercased dataset URNs show. So while any database is unread, every stale
    container is kept. Keeping a dropped container for a run is harmless;
    deleting a live one is not.
    """

    def __init__(
        self,
        platform: str,
        platform_instance: Optional[str],
        env: str,
        lowercase_urns: bool,
    ) -> None:
        self._platform = platform
        self._platform_instance = platform_instance
        self._env = env
        self._lowercase_urns = lowercase_urns
        # Prefix -> whether that database is unread.
        self._dataset_prefixes: Dict[str, bool] = {}
        self._flow_prefixes: Dict[str, bool] = {}

    def add(self, database: str, known_databases: Iterable[str] = ()) -> None:
        """Mark `database` unread. `known_databases` are other databases of the
        run; naming them stops a shorter unread name from claiming theirs."""
        for known in known_databases:
            if known != database:
                self._note(known, unread=False)
        self._note(database, unread=True)

    def __bool__(self) -> bool:
        return any(self._dataset_prefixes.values())

    def __call__(self, urn: str) -> bool:
        entity_type = guess_entity_type(urn)
        if entity_type == "container":
            return bool(self)
        try:
            if entity_type == "dataset":
                dataset = DatasetUrn.from_string(urn)
                return (
                    dataset.platform == make_data_platform_urn(self._platform)
                    and dataset.env.casefold() == self._env.casefold()
                    and self._is_unread(dataset.name, self._dataset_prefixes)
                )
            if entity_type == "dataJob":
                urn = DataJobUrn.from_string(urn).get_data_flow_urn().urn()
                entity_type = "dataFlow"
            if entity_type == "dataFlow":
                flow = DataFlowUrn.from_string(urn)
                return (
                    flow.orchestrator == self._platform
                    and flow.cluster.casefold() == self._env.casefold()
                    and self._is_unread(flow.flow_id, self._flow_prefixes)
                )
        except InvalidUrnError:
            return False
        return False

    def _note(self, database: str, unread: bool) -> None:
        # Built with the URN builders emission uses, so the platform instance and
        # any global lowercasing are spelled the same way.
        dataset_prefix = DatasetUrn.from_string(
            make_dataset_urn_with_platform_instance(
                self._platform, f"{database}.", self._platform_instance, self._env
            )
        ).name
        flow_prefix = DataFlowUrn.from_string(
            make_data_flow_urn(
                self._platform, f"{database}.", self._env, self._platform_instance
            )
        ).flow_id
        for prefixes, prefix in (
            (self._dataset_prefixes, dataset_prefix),
            (self._flow_prefixes, flow_prefix),
        ):
            key = self._fold(prefix)
            prefixes[key] = unread or prefixes.get(key, False)

    def _fold(self, name: str) -> str:
        return name.lower() if self._lowercase_urns else name

    def _is_unread(self, name: str, prefixes: Dict[str, bool]) -> bool:
        folded = self._fold(name)
        longest = max(
            (prefix for prefix in prefixes if folded.startswith(prefix)),
            key=len,
            default=None,
        )
        return longest is not None and prefixes[longest]
