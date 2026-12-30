import json
import math
import re
import urllib.parse
from dataclasses import dataclass, field
from typing import (
    Dict,
    FrozenSet,
    Iterable,
    List,
    Mapping,
    Optional,
    Set,
    Tuple,
    TypeGuard,
    Union,
)
from urllib.parse import urlparse

from datahub.configuration.source_common import is_env_name
from datahub.emitter.mce_builder import (
    ALL_ENV_TYPES,
    datahub_guid,
    make_assertion_source,
    make_assertion_urn,
    make_data_platform_urn,
    make_data_product_urn,
    make_dataset_urn_with_platform_instance,
    make_domain_urn,
    make_schema_field_urn,
    make_tag_urn,
    make_term_urn,
    make_user_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.source.odcs.odcs_config import (
    LOWERCASE_BY_DEFAULT_PLATFORMS,
    ODCS_PLATFORM,
    SERVER_TYPE_TO_PLATFORM,
    ODCSSourceConfig,
    RetentionGlossaryTerm,
    SchemaAssertionCompatibility,
    ServerMapping,
)
from datahub.ingestion.source.odcs.odcs_constants import (
    ASSERTION_SCHEMA_COMPLIANCE,
    ASSERTION_SLA_LATENCY,
    AUTHDEF_TYPE_BUSINESS_DEFINITION,
    CLASSIFICATION_TERM_PREFIX,
    CONTRACT_LIFECYCLE_STAGES,
    CONTRACT_STATUS_ACTIVE,
    CONTRACT_STATUS_DEPRECATED,
    CONTRACT_STATUS_RETIRED,
    CONTRACT_STATUSES_IN_FORCE,
    LOGICAL_TYPE_MAP,
    METRIC_DUPLICATE_COUNT,
    METRIC_DUPLICATE_VALUES,
    METRIC_INVALID_VALUES,
    METRIC_MISSING_VALUES,
    METRIC_NULL_VALUES,
    METRIC_ROW_COUNT,
    METRIC_VALID_VALUES,
    ODCS_ACTOR,
    OWNER_ROLE_MAP,
    PLATFORM_GLUE,
    PLATFORM_NAME_PARTS,
    PROP_API_VERSION,
    PROP_ASSERTION,
    PROP_DATA_PRODUCT,
    PROP_DOMAIN,
    PROP_ID,
    PROP_PHYSICAL_NAME,
    PROP_QUALITY_RULE_COUNT,
    PROP_RULE,
    PROP_RULE_ARGUMENTS,
    PROP_RULE_BUSINESS_IMPACT,
    PROP_RULE_DIMENSION,
    PROP_RULE_ID,
    PROP_RULE_METRIC,
    PROP_RULE_NAME,
    PROP_RULE_SEVERITY,
    PROP_RULE_THRESHOLDS,
    PROP_RULE_TYPE,
    PROP_RULE_UNIT,
    PROP_SCHEMA_NAME,
    PROP_SCOPE,
    PROP_SLA_DRIVER,
    PROP_SLA_ELEMENT,
    PROP_SOURCE_FILE,
    PROP_STATUS,
    PROP_TENANT,
    PROP_VERSION,
    RETENTION_UNIT_DAYS,
    RULE_TYPE_CUSTOM,
    RULE_TYPE_LIBRARY,
    RULE_TYPE_SQL,
    RULE_TYPE_TEXT,
    SCOPE_PROPERTY,
    SCOPE_SCHEMA,
    SEMANTIC_TYPE_MEASURE,
    SERVER_TYPE_ICEBERG,
    SLA_PROPERTY_LATENCY,
    SLA_PROPERTY_RETENTION,
    SLA_UNIT_TO_CALENDAR_INTERVAL,
    SYNONYM_STATUS_DEPRECATED,
    UNIT_PERCENT,
    UNIT_ROWS,
    VARIABLE_MARKER,
)
from datahub.ingestion.source.odcs.odcs_models import (
    ODCSAuthoritativeDefinition,
    ODCSContext,
    ODCSContract,
    ODCSDescription,
    ODCSEnumValue,
    ODCSProperty,
    ODCSQualityArguments,
    ODCSQualityRule,
    ODCSSchemaObject,
    ODCSServer,
    ODCSSlaProperty,
    ODCSSupportItem,
)
from datahub.metadata.schema_classes import (
    AiContextClass,
    AssertionInfoClass,
    AssertionStdOperatorClass,
    AssertionStdParameterClass,
    AssertionStdParametersClass,
    AssertionStdParameterTypeClass,
    AssertionTypeClass,
    AuditStampClass,
    CustomAssertionInfoClass,
    DataContractPropertiesClass,
    DataContractStateClass,
    DataContractStatusClass,
    DataPlatformInstanceClass,
    DataQualityContractClass,
    DatasetPropertiesClass,
    DeprecationClass,
    EdgeClass,
    FieldAssertionInfoClass,
    FieldAssertionTypeClass,
    FieldMetricAssertionClass,
    FieldMetricTypeClass,
    FieldValuesAssertionClass,
    FieldValuesFailThresholdClass,
    FieldValuesFailThresholdTypeClass,
    FixedIntervalScheduleClass,
    FreshnessAssertionInfoClass,
    FreshnessAssertionScheduleClass,
    FreshnessAssertionScheduleTypeClass,
    FreshnessAssertionTypeClass,
    FreshnessContractClass,
    GlobalTagsClass,
    GlossaryTermAssociationClass,
    GlossaryTermsClass,
    InstitutionalMemoryClass,
    InstitutionalMemoryMetadataClass,
    LogicalParentClass,
    MetadataChangeProposalClass,
    NullTypeClass,
    OtherSchemaClass,
    OwnerClass,
    OwnershipClass,
    OwnershipTypeClass,
    RowCountTotalClass,
    SchemaAssertionInfoClass,
    SchemaContractClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaFieldSpecClass,
    SchemaMetadataClass,
    SqlAssertionInfoClass,
    SqlAssertionTypeClass,
    StatusClass,
    TagAssociationClass,
    VolumeAssertionInfoClass,
    VolumeAssertionTypeClass,
)
from datahub.metadata.urns import (
    DataContractUrn,
    DataProductUrn,
    DatasetUrn,
    DomainUrn,
    GlossaryTermUrn,
)
from datahub.specific.dataproduct import DataProductPatchBuilder
from datahub.utilities.str_enum import StrEnum
from datahub.utilities.urns.error import InvalidUrnError


class RefusalKind(StrEnum):
    UNMAPPABLE = "unmappable"
    UNRESOLVED_VARIABLE = "unresolved_variable"
    EXPLICITLY_UNBOUND = "explicitly_unbound"
    NO_TABLE_NAME = "no_table_name"
    INVALID_OVERRIDE = "invalid_override"


@dataclass(frozen=True)
class BindingRefusal:
    """Why a schema entry was left without a physical binding."""

    kind: RefusalKind
    message: str


@dataclass
class PhysicalBinding:
    """Resolution result for one `schema[]` entry's physical dataset.

    An unbound entry is never skipped — the logical ODCS dataset and its
    assertions are still emitted; only the `logicalParent` link is affected.
    `name_passthrough` marks a physical name taken verbatim from a dotted
    `physicalName` rather than composed from server fields.
    """

    index: int
    schema_entry: ODCSSchemaObject
    logical_urn: str
    physical_urn: Optional[str]
    refusal: Optional[BindingRefusal] = None
    name_passthrough: bool = False
    # The table as SQL names it: the URN's dataset name without a platform
    # instance prefix. None when unbound, or when an override's name may start
    # with an instance that the contract's server does not confirm.
    table_name: Optional[str] = None

    @property
    def unmapped_reason(self) -> Optional[str]:
        return self.refusal.message if self.refusal else None

    @property
    def refusal_kind(self) -> Optional[RefusalKind]:
        return self.refusal.kind if self.refusal else None

    @property
    def unresolved_variable(self) -> bool:
        # Reported as a warning, not as an unmappable server.
        return self.refusal_kind is RefusalKind.UNRESOLVED_VARIABLE


@dataclass
class SchemaBuildResult:
    """Result of building canonical `schemaMetadata` for a schema entry."""

    schema_metadata: Optional[SchemaMetadataClass]
    unmapped_types: List[str] = field(default_factory=list)


def _description_to_str(
    description: Optional[Union[str, ODCSDescription]],
) -> Optional[str]:
    if description is None:
        return None
    if isinstance(description, str):
        return description.strip() or None
    fields: List[Tuple[str, Optional[str]]] = [
        ("purpose", description.purpose),
        ("usage", description.usage),
        ("limitations", description.limitations),
    ]
    # Render non-spec string extras (e.g. summary) so producer prose isn't dropped.
    for key, value in (description.model_extra or {}).items():
        if isinstance(value, str):
            fields.append((key, value))
    parts = [
        f"**{key}**: {value.strip()}"
        for key, value in fields
        if value and value.strip()
    ]
    return "\n\n".join(parts) or None


def odcs_to_logical_dataset_name(
    contract: ODCSContract,
    schema_entry: ODCSSchemaObject,
    config: ODCSSourceConfig,
) -> str:
    """Compose the logical `odcs` dataset name for a `schema[]` entry.

    Derived from `logical_dataset_name_template`; this is the identifier
    `dataset_pattern` matches against and the URN's name segment.
    """
    return config.logical_dataset_name_template.format(
        contract_id=contract.id,
        schema_name=schema_entry.name,
        contract_version=contract.version or "",
    )


def odcs_to_logical_dataset_urn(
    contract: ODCSContract,
    schema_entry: ODCSSchemaObject,
    config: ODCSSourceConfig,
) -> str:
    """Build the logical `odcs` Dataset URN for a `schema[]` entry.

    The name is derived from `logical_dataset_name_template`; the platform is
    always `odcs`. This URN is the platform-of-record identity ODCS owns.
    """
    name = odcs_to_logical_dataset_name(contract, schema_entry, config)
    return make_dataset_urn_with_platform_instance(
        platform=ODCS_PLATFORM,
        name=name,
        platform_instance=None,
        env=config.env,
    )


@dataclass
class ResolvedServer:
    """The contract server chosen for physical binding, plus its platform."""

    server: ODCSServer
    platform: str
    mapping: Optional[ServerMapping]


def _overrides_for_contract(
    contract: ODCSContract, overrides: List[ServerMapping]
) -> List[ServerMapping]:
    """The mappings that apply to the contract: its own, then those for every
    contract, so the first match is the most specific."""
    contract_id = contract.id.strip()
    own = [
        m
        for m in overrides
        if m.contract is not None and m.contract.strip() == contract_id
    ]
    return own + [m for m in overrides if m.contract is None]


def _override_for_server(
    server_name: str, contract: ODCSContract, overrides: List[ServerMapping]
) -> Optional[ServerMapping]:
    """Most specific first: the contract's mapping for the server, its
    catch-all, then the mapping for the server and the catch-all for every
    contract."""
    applicable = _overrides_for_contract(contract, overrides)
    for scoped in (True, False):
        candidates = [m for m in applicable if (m.contract is not None) is scoped]
        named = next(
            (m for m in candidates if not m.match_any and m.server == server_name),
            None,
        )
        if named is not None:
            return named
        catch_all = next((m for m in candidates if m.match_any), None)
        if catch_all is not None:
            return catch_all
    return None


# AWS Glue endpoints, including FIPS and China regions.
_GLUE_ENDPOINT_HOST = re.compile(r"^glue(-fips)?\.[a-z0-9-]+\.amazonaws\.com(\.cn)?$")
# A Glue Iceberg REST `warehouse` naming the account's default catalog.
_AWS_ACCOUNT_ID = re.compile(r"^\d{12}$")


def _unresolved_variable(what: str, value: object) -> BindingRefusal:
    return BindingRefusal(
        RefusalKind.UNRESOLVED_VARIABLE,
        f"{what} '{value}' contains an unresolved ODCS variable; resolve it or "
        "supply a physical_urn_overrides entry",
    )


def _server_type(server: ODCSServer) -> str:
    return (server.type or "").strip().lower()


def _is_iceberg_server(server: ODCSServer) -> bool:
    return _server_type(server) == SERVER_TYPE_ICEBERG


def _url_host(url: str) -> str:
    # A scheme-less `glue.<region>.amazonaws.com/iceberg` has no parsed host.
    try:
        return urlparse(url if "://" in url else f"//{url}").hostname or ""
    except ValueError:
        # Malformed (e.g. a stray bracket): an unknown host, not a fatal error.
        return ""


def _server_platform(server: ODCSServer) -> Union[str, BindingRefusal, None]:
    """The DataHub platform for a server, a refusal, or None if unmapped.

    An `iceberg` server whose REST catalog is AWS Glue's default catalog holds
    tables the Glue connector catalogs, so it binds to `glue`; other Iceberg
    catalogs bind to `iceberg`. A refusal means this server's platform cannot be
    known, and stops the search: binding a later server in its place would link
    the contract to a table it may not describe.
    """
    server_type = _server_type(server)
    if VARIABLE_MARKER in server_type:
        return _unresolved_variable(f"server '{server.server}' type", server.type)
    if server_type != SERVER_TYPE_ICEBERG:
        return SERVER_TYPE_TO_PLATFORM.get(server_type)
    catalog_url = server.catalogUrl or ""
    if VARIABLE_MARKER in catalog_url:
        return _unresolved_variable(f"server '{server.server}' catalogUrl", catalog_url)
    if not _GLUE_ENDPOINT_HOST.match(_url_host(catalog_url)):
        return SERVER_TYPE_TO_PLATFORM.get(server_type)
    # On a Glue catalog, `warehouse` selects the catalog the table lives in.
    warehouse = (server.warehouse or "").strip()
    if VARIABLE_MARKER in warehouse:
        return _unresolved_variable(f"server '{server.server}' warehouse", warehouse)
    if warehouse and not _AWS_ACCOUNT_ID.match(warehouse):
        # e.g. `<account>:s3tablescatalog/<bucket>`: a federated catalog the
        # Glue connector does not catalog.
        return BindingRefusal(
            RefusalKind.UNMAPPABLE,
            f"server '{server.server}' warehouse '{warehouse}' names a Glue catalog "
            "other than the account's default, which the Glue connector does not "
            "catalog; supply a physical_urn_overrides entry",
        )
    return PLATFORM_GLUE


def _resolve_server(
    contract: ODCSContract, config: ODCSSourceConfig
) -> Tuple[Optional[ResolvedServer], Optional[BindingRefusal]]:
    """Pick the first contract server that maps to a DataHub platform.

    The platform comes from a matching `server_overrides` entry when it sets
    one, else from the spec-required `servers[].type` (see
    _server_platform). Returns `(resolved, None)` on success or
    `(None, refusal)` when no server is mappable or a server is refused.
    """
    if not contract.servers:
        return None, BindingRefusal(
            RefusalKind.UNMAPPABLE, "contract declares no servers[]"
        )
    unmappable: List[str] = []
    for server in contract.servers:
        mapping = _override_for_server(server.server, contract, config.server_overrides)
        if mapping is not None and mapping.platform:
            platform: Optional[str] = mapping.platform
        else:
            choice = _server_platform(server)
            if isinstance(choice, BindingRefusal):
                return None, choice
            platform = choice
        if platform:
            return ResolvedServer(
                server=server, platform=platform, mapping=mapping
            ), None
        unmappable.append(f"{server.server} (type={server.type or 'missing'})")
    return None, BindingRefusal(
        RefusalKind.UNMAPPABLE,
        "no servers[] entry maps to a DataHub platform; "
        f"unmappable: {', '.join(unmappable)}",
    )


def _compose_physical_name(
    platform: str,
    server: ODCSServer,
    table: str,
    convert_to_lowercase: bool,
) -> Tuple[Optional[str], Optional[BindingRefusal], bool]:
    """Compose the fully-qualified physical dataset name for a platform.

    Follows each platform connector's URN naming convention (postgres:
    `database.schema.table`, bigquery: `project.dataset.table`, ...). A `table`
    that already contains a dot is passed through as-is, on the assumption the
    contract author supplied a pre-qualified physicalName. Returns
    `(name, None, passthrough)` on success or `(None, refusal, False)` when the
    name cannot be composed. Lowercasing applies only to platforms whose
    connectors lowercase by default (see LOWERCASE_BY_DEFAULT_PLATFORMS).
    Values containing an unresolved `${...}` variable are refused.
    """
    # ODCS v3.2 (RFC 0050) allows ${VAR} / ${VAR:-default} in any string. This
    # source does not resolve them; composing one into a URN would bind the
    # logical dataset to a dataset that does not exist.
    if VARIABLE_MARKER in table:
        return None, _unresolved_variable("physicalName", table), False
    lowercase = convert_to_lowercase and platform in LOWERCASE_BY_DEFAULT_PLATFORMS
    if "." in table:
        return table.lower() if lowercase else table, None, True
    parts_spec = (
        PLATFORM_NAME_PARTS[SERVER_TYPE_ICEBERG]
        if _is_iceberg_server(server)
        else PLATFORM_NAME_PARTS.get(platform)
    )
    if parts_spec is None:
        return (
            None,
            BindingRefusal(
                RefusalKind.UNMAPPABLE,
                f"platform '{platform}' has no name-composition rule; supply a "
                "fully-qualified dotted physicalName or a physical_urn_overrides "
                "entry",
            ),
            False,
        )
    values: List[str] = []
    missing: List[str] = []
    for attr in parts_spec:
        value = getattr(server, attr)
        if value and VARIABLE_MARKER in str(value):
            return (
                None,
                _unresolved_variable(
                    f"server '{server.server}' {attr.rstrip('_')}", value
                ),
                False,
            )
        if value:
            values.append(str(value))
        else:
            missing.append(attr.rstrip("_"))
    if missing:
        return (
            None,
            BindingRefusal(
                RefusalKind.UNMAPPABLE,
                f"server '{server.server}' is missing {'/'.join(missing)} needed to "
                f"qualify a {platform} table name",
            ),
            False,
        )
    name = ".".join([*values, table])
    return name.lower() if lowercase else name, None, False


def _override_table_name(
    urn: DatasetUrn,
    resolved: Optional[ResolvedServer],
    server_overrides: List[ServerMapping],
) -> Optional[str]:
    # An instance prefix cannot be told apart from the table path. Only the
    # instance of the contract's own server on the same platform is stripped;
    # a name that may start with any other configured instance is not guessed
    # at. A mapping pinned to another platform can't prefix this URN.
    name = urn.name
    lowered = name.lower()
    platform = urn.get_data_platform_urn().platform_name
    if resolved is not None and resolved.mapping is not None:
        instance = resolved.mapping.platform_instance
        if instance and resolved.platform == platform:
            prefix = f"{instance.lower()}."
            if lowered.startswith(prefix):
                return name[len(prefix) :]
    if any(
        m.platform_instance
        and m.platform in (None, platform)
        and lowered.startswith(f"{m.platform_instance.lower()}.")
        for m in server_overrides
    ):
        return None
    return name


def _override_binding(
    index: int,
    schema_entry: ODCSSchemaObject,
    logical_urn: str,
    override: Optional[str],
    resolved: Optional[ResolvedServer],
    server_overrides: List[ServerMapping],
) -> PhysicalBinding:
    override_urn = (override or "").strip()
    if not override_urn:
        refusal = BindingRefusal(
            RefusalKind.EXPLICITLY_UNBOUND,
            "explicitly unbound by physical_urn_overrides",
        )
    elif VARIABLE_MARKER in override_urn:
        refusal = BindingRefusal(
            RefusalKind.UNRESOLVED_VARIABLE,
            f"physical_urn_overrides value '{override_urn}' contains an unresolved "
            "ODCS variable",
        )
    else:
        try:
            urn: Optional[DatasetUrn] = DatasetUrn.from_string(override_urn)
        except InvalidUrnError:
            urn = None
        if urn is None:
            refusal = BindingRefusal(
                RefusalKind.INVALID_OVERRIDE,
                f"physical_urn_overrides value '{override_urn}' is not a dataset URN",
            )
        # GMS stores envs upper-cased (a FabricType value or a custom env id), so
        # a spelling such as `prod` names no dataset.
        elif not is_env_name(urn.env):
            refusal = BindingRefusal(
                RefusalKind.INVALID_OVERRIDE,
                f"physical_urn_overrides value '{override_urn}' has env '{urn.env}', "
                f"which is neither one of {', '.join(sorted(ALL_ENV_TYPES))} nor a "
                "custom environment id (uppercase letters, digits and underscores)",
            )
        else:
            return PhysicalBinding(
                index=index,
                schema_entry=schema_entry,
                logical_urn=logical_urn,
                physical_urn=urn.urn(),
                table_name=_override_table_name(urn, resolved, server_overrides),
            )
    return PhysicalBinding(
        index=index,
        schema_entry=schema_entry,
        logical_urn=logical_urn,
        physical_urn=None,
        refusal=refusal,
    )


def physical_urn_overrides_for(
    contract: ODCSContract, config: ODCSSourceConfig
) -> Optional[Dict[str, str]]:
    """The contract's `physical_urn_overrides` entry: the exact id's, else the
    one whose stripped key is the stripped id, as server_overrides' `contract`
    is matched."""
    contract_id = contract.id.strip()
    if not contract_id:
        return None
    exact = config.physical_urn_overrides.get(contract.id)
    if exact is not None:
        return exact
    return next(
        (
            entries
            for key, entries in config.physical_urn_overrides.items()
            if key.strip() == contract_id
        ),
        None,
    )


def odcs_to_physical_bindings(
    contract: ODCSContract, config: ODCSSourceConfig
) -> List[PhysicalBinding]:
    """Resolve a PhysicalBinding per `schema[]` entry.

    Every entry yields a logical ODCS dataset URN. The physical URN — used only
    for the `logicalParent` link — is resolved via, in priority order:
      1. `physical_urn_overrides[contract.id][schema_entry.name]`
         (empty string = deliberately unbound; absent = fall through).
      2. The contract's first mappable `servers[]` entry (platform from
         `server_overrides` or the spec-required server `type`), with the
         table name qualified per the platform's naming convention.
    When neither resolves, `physical_urn` is None and `unmapped_reason`
    explains why; the logical dataset and its assertions are unaffected.
    """
    bindings: List[PhysicalBinding] = []
    if not contract.schema_:
        return bindings

    overrides = physical_urn_overrides_for(contract, config)
    resolved, server_refusal = _resolve_server(contract, config)

    for index, schema_entry in enumerate(contract.schema_):
        logical_urn = odcs_to_logical_dataset_urn(contract, schema_entry, config)

        if overrides is not None and schema_entry.name in overrides:
            bindings.append(
                _override_binding(
                    index=index,
                    schema_entry=schema_entry,
                    logical_urn=logical_urn,
                    override=overrides[schema_entry.name],
                    resolved=resolved,
                    # Every configured instance, not only this contract's: one
                    # scoped to another contract can still prefix this table's
                    # name, so it isn't guessed at either.
                    server_overrides=config.server_overrides,
                )
            )
            continue

        table = schema_entry.physicalName or schema_entry.name
        if not table:
            bindings.append(
                PhysicalBinding(
                    index=index,
                    schema_entry=schema_entry,
                    logical_urn=logical_urn,
                    physical_urn=None,
                    refusal=BindingRefusal(
                        RefusalKind.NO_TABLE_NAME,
                        "schema entry has no physicalName or name",
                    ),
                )
            )
            continue
        if resolved is None:
            bindings.append(
                PhysicalBinding(
                    index=index,
                    schema_entry=schema_entry,
                    logical_urn=logical_urn,
                    physical_urn=None,
                    refusal=server_refusal,
                )
            )
            continue

        physical_name, compose_refusal, passthrough = _compose_physical_name(
            platform=resolved.platform,
            server=resolved.server,
            table=table,
            convert_to_lowercase=config.lowercase_physical_urns,
        )
        if physical_name is None:
            bindings.append(
                PhysicalBinding(
                    index=index,
                    schema_entry=schema_entry,
                    logical_urn=logical_urn,
                    physical_urn=None,
                    refusal=compose_refusal,
                )
            )
            continue

        physical_urn = make_dataset_urn_with_platform_instance(
            platform=resolved.platform,
            name=physical_name,
            platform_instance=(
                resolved.mapping.platform_instance
                if resolved.mapping is not None
                else None
            ),
            env=resolved.mapping.env if resolved.mapping is not None else config.env,
        )
        bindings.append(
            PhysicalBinding(
                index=index,
                schema_entry=schema_entry,
                logical_urn=logical_urn,
                physical_urn=physical_urn,
                name_passthrough=passthrough,
                table_name=physical_name,
            )
        )
    return bindings


def _make_tag_associations(
    tags: Optional[List[str]], tag_prefix: Optional[str]
) -> List[TagAssociationClass]:
    if not tags:
        return []
    out: List[TagAssociationClass] = []
    seen: set = set()
    for tag in tags:
        if not tag:
            continue
        full = f"{tag_prefix}{tag}" if tag_prefix else tag
        urn = make_tag_urn(full)
        if urn in seen:
            continue
        seen.add(urn)
        out.append(TagAssociationClass(tag=urn))
    return out


def _make_owners(
    contract: ODCSContract,
    strip_owner_email_domain: bool = False,
    owner_email_domain: Optional[str] = None,
) -> List[OwnerClass]:
    """Owners from `team`, with identifier normalization to match the org's
    identity source: ODCS usernames are "username or email", so
    `strip_owner_email_domain` maps emails to their local part and
    `owner_email_domain` maps bare usernames to emails. Explicit corpuser /
    corpGroup URNs pass through untouched."""
    owners: List[OwnerClass] = []
    seen: set = set()
    for member in contract.team_members:
        if member.dateOut:
            continue
        username = member.username or member.name
        if not username:
            continue
        role_key = (member.role or "").strip()
        ownership_type = OWNER_ROLE_MAP.get(
            role_key, OwnershipTypeClass.TECHNICAL_OWNER
        )
        if username.startswith(("urn:li:corpuser:", "urn:li:corpGroup:")):
            owner_urn = username
        else:
            identifier = username
            if strip_owner_email_domain and "@" in identifier:
                identifier = identifier.split("@", 1)[0]
            elif owner_email_domain and "@" not in identifier:
                identifier = f"{identifier}@{owner_email_domain}"
            owner_urn = make_user_urn(identifier)
        key = (owner_urn, ownership_type)
        if key in seen:
            continue
        seen.add(key)
        owners.append(OwnerClass(owner=owner_urn, type=ownership_type))
    return owners


def unmapped_owner_roles(contract: ODCSContract) -> List[str]:
    """Distinct non-empty `team[].role` values that fall back to TECHNICAL_OWNER.

    An empty/absent role legitimately defaults; a *named* role the map does not
    know (e.g. `producer`, `consumer`, or a typo) is silently coerced, so the
    source can surface it for telemetry. Mirrors the eligibility rules in
    `_make_owners` (skip departed members and members with no identifier).
    """
    roles: Set[str] = set()
    for member in contract.team_members:
        if member.dateOut:
            continue
        if not (member.username or member.name):
            continue
        role_key = (member.role or "").strip()
        if role_key and role_key not in OWNER_ROLE_MAP:
            roles.add(role_key)
    return sorted(roles)


def _walk_properties(
    properties: Optional[List[ODCSProperty]],
    parent_path: str = "",
    physical: bool = False,
) -> Iterable[Tuple[str, ODCSProperty]]:
    """Yield (field_path, property) pairs, recursing into nested properties.
    With `physical`, each path segment is the column's physical name."""
    if not properties:
        return
    for prop in properties:
        name = (prop.physicalName or prop.name) if physical else prop.name
        path = f"{parent_path}.{name}" if parent_path else name
        yield path, prop
        if prop.properties:
            yield from _walk_properties(prop.properties, path, physical)


def physical_column_paths(
    schema_entry: ODCSSchemaObject, lowercase: bool
) -> Dict[str, str]:
    """Logical field path -> the column path on the physical table: physical
    names, lowercased for platforms whose connectors lowercase them. Measures
    are aggregates, not columns, so neither they nor anything nested under them
    has a physical path."""
    columns = _without_measures(schema_entry).properties
    return {
        logical_path: physical_path.lower() if lowercase else physical_path
        for (logical_path, _), (physical_path, _) in zip(
            _walk_properties(columns),
            _walk_properties(columns, physical=True),
            strict=True,
        )
    }


def _map_field_type(prop: ODCSProperty) -> Tuple[SchemaFieldDataTypeClass, bool]:
    """Map an ODCS property's logical/physical type to a SchemaFieldDataType.

    Returns `(data_type, is_fallback)`. `is_fallback` is True when neither the
    logicalType nor the physicalType matched a known type and the field fell
    back to NullType, so the caller can report the gap.
    """
    for candidate in (prop.logicalType, prop.physicalType):
        if not candidate:
            continue
        type_cls = LOGICAL_TYPE_MAP.get(candidate.strip().lower())
        if type_cls is not None:
            return SchemaFieldDataTypeClass(type=type_cls()), False
    return SchemaFieldDataTypeClass(type=NullTypeClass()), True


def _native_data_type(prop: ODCSProperty) -> str:
    """Non-null native type string for a SchemaField.

    Prefers the ODCS physicalType (closest to the warehouse type), then the
    logicalType, then a stable `unknown` sentinel (the field is required by the
    schema model and must not be null).
    """
    return prop.physicalType or prop.logicalType or "unknown"


def _backtick_fence(text: str, minimum: int) -> str:
    # Longer than any backtick run in the text, so the text cannot close it.
    longest = max((len(run) for run in re.findall(r"`+", text)), default=0)
    return "`" * max(minimum, longest + 1)


def _field_description(prop: ODCSProperty) -> Optional[str]:
    """The property description followed by how the column is derived.

    The source rewrites the whole schema aspect every run, so appended sections
    never accumulate and disappear when the contract drops them.
    """
    parts = [_description_to_str(prop.description)]
    business_name = _one_line(prop.businessName)
    # A business name that only re-cases the column name (`OrderId` for
    # `order_id`) adds nothing.
    if business_name and _alphanumeric(business_name) != _alphanumeric(prop.name):
        parts.append(f"**Business name:** {business_name}")
    transform_description = _description_to_str(prop.transformDescription)
    transform_logic = _description_to_str(prop.transformLogic)
    if transform_description or transform_logic:
        derivation = "**Derivation:**"
        if transform_description:
            derivation += f" {transform_description}"
        if transform_logic:
            fence = _backtick_fence(transform_logic, minimum=3)
            derivation += f"\n\n{fence}sql\n{transform_logic}\n{fence}"
        parts.append(derivation)
    if prop.enum:
        parts.append(
            "**Allowed values:**\n"
            + "\n".join(_enum_value_line(entry) for entry in prop.enum)
        )
    return "\n\n".join(p for p in parts if p) or None


def field_description_with_synonyms(
    description: Optional[str], synonyms: List[str]
) -> str:
    """A field's description followed by its synonyms, for a column whose AI
    context another source wrote."""
    line = f"**Synonyms:** {', '.join(synonyms)}"
    return f"{description}\n\n{line}" if description else line


def _alphanumeric(text: str) -> str:
    # Unicode-aware, so different non-Latin names do not both reduce to "".
    return "".join(c for c in text.casefold() if c.isalnum())


def _one_line(text: Optional[str]) -> Optional[str]:
    # A newline would end a list item and let the rest render as new items.
    return " ".join((text or "").split()) or None


def _code_span(text: str) -> str:
    fence = _backtick_fence(text, minimum=1)
    # A span that starts or ends with a backtick needs a space inside the fence.
    pad = " " if text.startswith("`") or text.endswith("`") else ""
    return f"{fence}{pad}{text}{pad}{fence}"


def _enum_value_line(entry: ODCSEnumValue) -> str:
    line = f"- {_code_span(entry.value)}"
    label = _one_line(entry.label)
    if label and label != entry.value:
        line += f" ({label})"
    description = _one_line(entry.description)
    if description:
        line += f": {description}"
    return line


def business_term_urn(reference: str) -> Optional[str]:
    """The glossary term urn an ODCS term reference names, or None if it names none.

    A `urn:li:glossaryTerm:` urn is used as is. Anything else (an external
    reference such as `term:order_line`, or a plain name) becomes a term id:
    trimmed and lowercased, each `:` turned into `-` (with the whitespace
    around it dropped), and other runs of whitespace into `_`. Letters and
    digits in any script, `_`, `-` and `.` are kept as they are. A reference
    with any other character (`+`, `&`, parentheses, ...), or with nothing on
    one side of a `:`, names no term: distinct references must never collapse
    onto one term. So `term:order_line` names `term-order_line`,
    `External Glossary Term` names `external_glossary_term` and
    `classification:機密` names `classification-機密`. The term is referenced,
    never created.
    """
    if reference.startswith("urn:li:glossaryTerm:"):
        try:
            GlossaryTermUrn.from_string(reference)
        except InvalidUrnError:
            return None
        return reference
    segments = ["_".join(seg.split()) for seg in reference.strip().lower().split(":")]
    term_id = "-".join(segments)
    if not all(segments) or not all(c.isalnum() or c in "_-." for c in term_id):
        return None
    return make_term_urn(term_id)


def _is_business_definition(definition: ODCSAuthoritativeDefinition) -> bool:
    return (definition.type or "").strip() == AUTHDEF_TYPE_BUSINESS_DEFINITION


def _definition_term_reference(
    definition: ODCSAuthoritativeDefinition,
) -> Optional[str]:
    """The term reference a property's business definition holds, if any.

    A web page stays a link, and a path (anything with `/`, such as the
    relative `../docs/orders.md` ODCS allows) is a link GMS cannot store, not
    a term reference.
    """
    url = definition.url
    if not url or not _is_business_definition(definition):
        return None
    if _is_storable_link_url(url) or "/" in url:
        return None
    return url


def _field_term_references(
    prop: ODCSProperty, classification_terms: Optional[Mapping[str, str]] = None
) -> List[str]:
    references = [
        ref
        for d in prop.authoritativeDefinitions or []
        if (ref := _definition_term_reference(d))
    ]
    classification = (prop.classification or "").strip()
    if classification:
        references.append(
            (classification_terms or {}).get(classification.casefold())
            or f"{CLASSIFICATION_TERM_PREFIX}{classification}"
        )
    return references


def _field_term_urns(
    prop: ODCSProperty, classification_terms: Optional[Mapping[str, str]] = None
) -> List[str]:
    urns = (
        business_term_urn(ref)
        for ref in _field_term_references(prop, classification_terms)
    )
    return list(dict.fromkeys(urn for urn in urns if urn))


def unresolved_term_references(
    contract: ODCSContract, classification_terms: Optional[Mapping[str, str]] = None
) -> List[str]:
    """Distinct property term references (business definitions and
    `classification:<value>`) that name no glossary term, so the source can
    report them."""
    return sorted(
        {
            ref
            for entry in contract.schema_ or []
            for _, prop in _walk_properties(entry.properties)
            for ref in _field_term_references(prop, classification_terms)
            if business_term_urn(ref) is None
        }
    )


def unmapped_classifications(
    contract: ODCSContract, classification_terms: Mapping[str, str]
) -> List[str]:
    """Distinct `classification` values the mapping has no entry for."""
    values = (
        (prop.classification or "").strip()
        for entry in contract.schema_ or []
        for _, prop in _walk_properties(entry.properties)
    )
    return sorted(
        {
            value
            for value in values
            if value and value.casefold() not in classification_terms
        }
    )


def physical_field_term_urns(
    schema_entry: ODCSSchemaObject, classification_terms: Mapping[str, str]
) -> Dict[str, List[str]]:
    """Physical column path -> the glossary terms the contract gives it.
    Measures are not columns, so they have none; properties sharing a
    physical path share their terms."""
    columns = _without_measures(schema_entry).properties
    terms_by_path: Dict[str, List[str]] = {}
    for path, prop in _walk_properties(columns, physical=True):
        terms = _field_term_urns(prop, classification_terms)
        if terms:
            merged = terms_by_path.setdefault(path, [])
            merged.extend(t for t in terms if t not in merged)
    return terms_by_path


def measures_with_terms(
    schema_entry: ODCSSchemaObject, classification_terms: Mapping[str, str]
) -> List[str]:
    """Paths of the measures, and properties under them, that give glossary
    terms: they have no column on a physical table to carry them."""
    found: List[str] = []

    def walk(
        props: Optional[List[ODCSProperty]], parent: str, in_measure: bool
    ) -> None:
        for prop in props or []:
            path = f"{parent}.{prop.name}" if parent else prop.name
            measure = in_measure or (
                (prop.semanticType or "").strip().lower() == SEMANTIC_TYPE_MEASURE
            )
            if measure and _field_term_urns(prop, classification_terms):
                found.append(path)
            walk(prop.properties, path, measure)

    walk(schema_entry.properties, "", False)
    return found


def build_schema_metadata(
    schema_entry: ODCSSchemaObject,
    tag_prefix: Optional[str] = None,
    classification_terms: Optional[Mapping[str, str]] = None,
) -> SchemaBuildResult:
    """Build canonical `schemaMetadata` from an ODCS `schema[].properties[]` tree.

    Field paths are dotted (`address.street`) to mirror the nested ODCS
    `properties[]` structure. Descriptions, tags, nullability (from `required`),
    key membership (from `primaryKey`) and glossary terms (from business
    definitions and `classification`, see `business_term_urn`) are carried
    through. Returns no schema metadata when the entry declares no properties.
    """
    fields: List[SchemaFieldClass] = []
    unmapped_types: List[str] = []
    for field_path, prop in _walk_properties(schema_entry.properties):
        data_type, is_fallback = _map_field_type(prop)
        if is_fallback and (prop.logicalType or prop.physicalType):
            unmapped_types.append(
                f"{field_path}:{prop.logicalType or prop.physicalType}"
            )
        tag_assoc = _make_tag_associations(prop.tags, tag_prefix)
        term_urns = _field_term_urns(prop, classification_terms)
        fields.append(
            SchemaFieldClass(
                fieldPath=field_path,
                type=data_type,
                nativeDataType=_native_data_type(prop),
                description=_field_description(prop),
                nullable=not bool(prop.required),
                isPartOfKey=bool(prop.primaryKey),
                globalTags=GlobalTagsClass(tags=tag_assoc) if tag_assoc else None,
                glossaryTerms=GlossaryTermsClass(
                    terms=[GlossaryTermAssociationClass(urn=u) for u in term_urns],
                    auditStamp=AuditStampClass(time=0, actor=ODCS_ACTOR),
                )
                if term_urns
                else None,
                recursive=False,
            )
        )
    if not fields:
        return SchemaBuildResult(schema_metadata=None, unmapped_types=unmapped_types)
    return SchemaBuildResult(
        schema_metadata=SchemaMetadataClass(
            schemaName=schema_entry.name,
            platform=make_data_platform_urn(ODCS_PLATFORM),
            version=0,
            hash="",
            platformSchema=OtherSchemaClass(rawSchema=""),
            fields=fields,
        ),
        unmapped_types=unmapped_types,
    )


def _count_quality_rules(schema_entry: ODCSSchemaObject) -> int:
    count = len(schema_entry.quality or [])
    for _, prop in _walk_properties(schema_entry.properties):
        count += len(prop.quality or [])
    return count


# Schemes GMS UrlValidator accepts for institutionalMemory links; keep in sync
# with InstitutionalMemoryLinkUrls.ALLOWED_SCHEMES. ODCS allows relative paths
# and non-web URLs (e.g. jdbc:), which GMS rejects.
_LINK_URL_SCHEMES: FrozenSet[str] = frozenset({"http", "https", "ftp", "mailto"})
# Characters java.net.URI never accepts unescaped, as found in hand-written
# links (spaces in Confluence titles, Grafana {}, Kibana |). Not full URI
# validation: other syntax errors are still rejected by GMS.
_URI_ILLEGAL_CHARS = re.compile(r'[\s\x00-\x1f\x7f-\x9f"<>\\^`{|}]')


def _is_storable_link_url(url: str) -> bool:
    """Whether GMS accepts `url` as an institutionalMemory link."""
    if _URI_ILLEGAL_CHARS.search(url):
        return False
    try:
        return urlparse(url).scheme in _LINK_URL_SCHEMES
    except ValueError:
        return False


def _authoritative_definitions(
    contract: ODCSContract, schema_entries: List[ODCSSchemaObject]
) -> List[ODCSAuthoritativeDefinition]:
    defs = list(contract.authoritativeDefinitions or [])
    for schema_entry in schema_entries:
        defs.extend(schema_entry.authoritativeDefinitions or [])
        for _, prop in _walk_properties(schema_entry.properties):
            defs.extend(prop.authoritativeDefinitions or [])
    return defs


def unstorable_authoritative_definition_urls(contract: ODCSContract) -> List[str]:
    """Distinct contract/schema/property authoritativeDefinitions URLs that GMS
    would reject as links (relative paths, other schemes), so the source can
    report them; `_institutional_memory_mcp` skips them. A property's business
    definition that holds a term reference is a field term instead (or reported
    by `unresolved_term_references`); the same reference at contract or schema
    level is reported here."""
    urls: Set[str] = set()
    for d in contract.authoritativeDefinitions or []:
        urls.add(d.url or "")
    for entry in contract.schema_ or []:
        for d in entry.authoritativeDefinitions or []:
            urls.add(d.url or "")
        for _, prop in _walk_properties(entry.properties):
            for d in prop.authoritativeDefinitions or []:
                if _definition_term_reference(d) is None:
                    urls.add(d.url or "")
    return sorted(url for url in urls if url and not _is_storable_link_url(url))


def unlinked_support_channels(contract: ODCSContract) -> List[str]:
    """`support` channels with no URL DataHub can store as a link."""
    return [
        item.channel
        for item in contract.support or []
        if not (item.url and _is_storable_link_url(item.url))
    ]


def _support_link_label(item: ODCSSupportItem) -> str:
    label = f"Support: {item.channel}"
    if item.tool:
        label += f" ({item.tool})"
    if item.description:
        label += f" — {item.description}"
    return label


def _institutional_memory_mcp(
    logical_urn: str, schema_entry: ODCSSchemaObject, contract: ODCSContract
) -> Optional[MetadataChangeProposalWrapper]:
    """Link the logical dataset to author-provided authoritativeDefinitions and
    `support` channels.

    Only author-declared URLs are emitted (deterministic, not tied to the
    ingesting host's filesystem). The source-file basename is carried in
    DatasetProperties.customProperties instead.
    """
    links = [
        (d.url, d.type or "ODCS authoritative definition")
        for d in _authoritative_definitions(contract, [schema_entry])
        if d.url
    ]
    links.extend(
        (item.url, _support_link_label(item))
        for item in contract.support or []
        if item.url
    )
    seen: Set[str] = set()
    elements: List[InstitutionalMemoryMetadataClass] = []
    for url, description in links:
        if url in seen or not _is_storable_link_url(url):
            continue
        seen.add(url)
        elements.append(
            InstitutionalMemoryMetadataClass(
                url=url,
                description=description,
                # Fixed epoch (not wall-clock): the link content is stable across
                # runs, so a fresh timestamp each run would churn the aspect and
                # cause needless write amplification.
                createStamp=AuditStampClass(
                    time=0,
                    actor=ODCS_ACTOR,
                ),
            )
        )
    if not elements:
        return None
    return MetadataChangeProposalWrapper(
        entityUrn=logical_urn,
        aspect=InstitutionalMemoryClass(elements=elements),
    )


def _entry_deprecation_note(contract: ODCSContract) -> str:
    return f"Marked deprecated in ODCS contract {contract.id}"


def _status_deprecation_note(contract: ODCSContract, status: str) -> str:
    return f"ODCS contract {contract.id} is {status}"


def _deprecation(contract: ODCSContract, deprecated: bool) -> DeprecationClass:
    return DeprecationClass(
        deprecated=deprecated,
        note=_entry_deprecation_note(contract) if deprecated else "",
        actor=ODCS_ACTOR,
    )


def _contract_status(contract: ODCSContract) -> str:
    return (contract.status or "").strip().lower()


def is_contract_active(contract: ODCSContract) -> bool:
    return _contract_status(contract) == CONTRACT_STATUS_ACTIVE


def contract_lifecycle_stage(contract: ODCSContract) -> Optional[str]:
    """The DataHub lifecycle stage urn a contract's ODCS `status` maps to, or
    None for an `active` contract or any status without one."""
    return CONTRACT_LIFECYCLE_STAGES.get(_contract_status(contract))


def is_contract_retired(contract: ODCSContract) -> bool:
    return _contract_status(contract) == CONTRACT_STATUS_RETIRED


def is_contract_deprecated_or_retired(contract: ODCSContract) -> bool:
    return _contract_status(contract) in (
        CONTRACT_STATUS_DEPRECATED,
        CONTRACT_STATUS_RETIRED,
    )


# The notes _entry_deprecation_note and _status_deprecation_note write for a
# contract id without whitespace, so a note with a reason added doesn't match.
_ODCS_DEPRECATION_NOTE = re.compile(
    rf"Marked deprecated in ODCS contract \S+|ODCS contract \S+ is "
    rf"(?:{CONTRACT_STATUS_DEPRECATED}|{CONTRACT_STATUS_RETIRED})"
)


def is_odcs_deprecation(
    contracts: Iterable[ODCSContract], deprecation: DeprecationClass
) -> bool:
    """Whether an ODCS contract's mapping set the deprecation, not someone in
    DataHub: the exact note one of `contracts` writes, or any contract's. A
    contract that shared the logical dataset may be gone, and its deprecation
    must not stay for good."""
    if not deprecation.deprecated:
        return False
    note = deprecation.note or ""
    return bool(_ODCS_DEPRECATION_NOTE.fullmatch(note)) or any(
        note
        in (
            _entry_deprecation_note(contract),
            _status_deprecation_note(contract, CONTRACT_STATUS_DEPRECATED),
            _status_deprecation_note(contract, CONTRACT_STATUS_RETIRED),
        )
        for contract in contracts
    )


def dataset_deprecation(
    contract: ODCSContract, schema_entry: ODCSSchemaObject
) -> Optional[DeprecationClass]:
    """The logical dataset's deprecation, or None when the contract says nothing."""
    if is_contract_deprecated_or_retired(contract):
        return DeprecationClass(
            deprecated=True,
            note=_status_deprecation_note(contract, _contract_status(contract)),
            actor=ODCS_ACTOR,
        )
    if schema_entry.deprecated is not None:
        return _deprecation(contract, schema_entry.deprecated)
    return None


def _field_aspect_mcps(
    contract: ODCSContract, schema_entry: ODCSSchemaObject, logical_urn: str
) -> List[MetadataChangeProposalWrapper]:
    """Per-field `deprecation` and `aiContext` aspects (ODCS v3.2).

    An explicit `deprecated` (true or false) is asserted, so reverting the flag
    in the contract clears the deprecation; an absent key emits nothing.
    """
    mcps: List[MetadataChangeProposalWrapper] = []
    for field_path, prop in _walk_properties(schema_entry.properties):
        field_urn = make_schema_field_urn(logical_urn, field_path)
        if prop.deprecated is not None:
            mcps.append(
                MetadataChangeProposalWrapper(
                    entityUrn=field_urn,
                    aspect=_deprecation(contract, prop.deprecated),
                )
            )
        if prop.synonyms is None:
            continue
        names = [
            s if isinstance(s, str) else s.synonym
            for s in prop.synonyms
            # RFC 0041: a deprecated synonym is a former name, not a current one.
            if isinstance(s, str)
            or (s.status or "").strip().lower() != SYNONYM_STATUS_DEPRECATED
        ]
        # A present key is asserted even when empty, so removing every synonym
        # from the contract clears the earlier ones. The source merges these
        # synonyms into the field's existing aiContext when it can read it.
        mcps.append(
            MetadataChangeProposalWrapper(
                entityUrn=field_urn,
                aspect=AiContextClass(synonyms=[name for name in names if name]),
            )
        )
    return mcps


def dataset_description(
    contract: ODCSContract,
    schema_entry: ODCSSchemaObject,
    include_context: bool = True,
) -> Optional[str]:
    """Table description, then its grain, then the contract description, then
    the v3.2 `context` unless it goes to the dataset's AI context instead.

    A multi-table contract repeats the contract description on every table:
    each logical dataset is read on its own, by people and by Ask DataHub.
    """
    grain = _description_to_str(schema_entry.dataGranularityDescription)
    parts = [
        _description_to_str(schema_entry.description),
        f"**Grain:** {grain}" if grain else None,
        _description_to_str(contract.description),
        _context_section([contract.context, schema_entry.context])
        if include_context
        else None,
    ]
    return "\n\n".join(p for p in parts if p) or None


@dataclass
class _ContextParts:
    instructions: List[str]
    constraints: List[str]
    # (question, answer or None)
    statements: List[Tuple[str, Optional[str]]]


def _context_parts(contexts: List[Optional[ODCSContext]]) -> _ContextParts:
    """v3.2 `context` entries, contract level first, as one-line pieces.
    `${VAR}` in them is prose and kept verbatim."""
    parts = _ContextParts(instructions=[], constraints=[], statements=[])
    for context in contexts:
        if context is None:
            continue
        text = _description_to_str(context.instructions)
        if text:
            parts.instructions.append(text)
        for c in context.constraints or []:
            constraint = _one_line(c.constraint)
            if constraint:
                parts.constraints.append(constraint)
        for v in context.verifiedStatements or []:
            question = _one_line(v.question)
            if question:
                parts.statements.append((question, _one_line(v.answer)))
    return parts


def _context_section(contexts: List[Optional[ODCSContext]]) -> Optional[str]:
    """v3.2 `context` as one description section, for servers whose datasets
    have no AI context aspect, and for a table whose AI context belongs to
    another source: there people and Ask DataHub read it in the description."""
    context = _context_parts(contexts)
    parts = list(context.instructions)
    if context.constraints:
        parts.append(
            "**Constraints:**\n" + "\n".join(f"- {c}" for c in context.constraints)
        )
    if context.statements:
        parts.append(
            "**Verified Q&A:**\n"
            + "\n".join(f"- {_qa_line(q, a)}" for q, a in context.statements)
        )
    if not parts:
        return None
    return "\n\n".join(["**Guidance for AI and analysts:**", *parts])


def _qa_line(question: str, answer: Optional[str]) -> str:
    return f"Q: {question} A: {answer}" if answer else f"Q: {question}"


def dataset_ai_context(
    contract: ODCSContract, schema_entry: ODCSSchemaObject
) -> Optional[AiContextClass]:
    """The v3.2 `context` of a table, contract level first, as the dataset's AI
    context: instructions, constraints as custom instructions, and verified
    statements as examples. None when the contract gives no context."""
    context = _context_parts([contract.context, schema_entry.context])
    if not (context.instructions or context.constraints or context.statements):
        return None
    return AiContextClass(
        instructions="\n\n".join(context.instructions) or None,
        customInstructions="\n".join(f"- {c}" for c in context.constraints) or None,
        examples=[_qa_line(q, a) for q, a in context.statements] or None,
    )


def _sla_label(sla: ODCSSlaProperty, element: Optional[str]) -> str:
    value = (
        None
        if sla.value is None
        else sla.value
        if isinstance(sla.value, str)
        else json.dumps(sla.value)
    )
    label = f"{sla.property}: " + " ".join(p for p in (value, sla.unit) if p)
    details = ", ".join(
        f"{key}: {text}"
        for key, text in (("element", element), ("driver", sla.driver))
        if text
    )
    return f"{label} ({details})" if details else label


def _sla_applies(
    element: Optional[str], schema_entry: ODCSSchemaObject, tables: Set[str]
) -> bool:
    """Whether an SLA with `element` applies to `schema_entry`.

    An SLA without an element is contract-wide. Otherwise one of its
    comma-separated elements must name the table (`table` or `table.column`),
    a column of it by dotted path or physical name (`address.street`), or,
    when it names no table of the contract (`tables`), a column of it under
    another table name (`<unknown table>.column`).
    """
    if not element:
        return True
    names = {n.lower() for n in (schema_entry.name, schema_entry.physicalName) if n}
    columns = {
        name.lower()
        for path, prop in _walk_properties(schema_entry.properties)
        for name in (path, prop.physicalName)
        if name
    }
    for part in element.split(","):
        part = part.strip().lower()
        if part in columns:
            return True
        # A table name may itself contain dots (`sales.orders`), so match it
        # as a whole and as a prefix rather than splitting at the first dot.
        if any(part == n or part.startswith(n + ".") for n in names):
            return True
        table, _, column = part.partition(".")
        if column and table not in tables and column in columns:
            return True
    return False


def _table_names(contract: ODCSContract) -> Set[str]:
    return {
        n.lower()
        for entry in contract.schema_ or []
        for n in (entry.name, entry.physicalName)
        if n
    }


def _latency_slas(
    contract: ODCSContract,
) -> Iterable[Tuple[ODCSSlaProperty, Optional[str]]]:
    """The `latency` SLA entries, each with its effective element."""
    for sla in contract.slaProperties or []:
        if sla.property.strip().lower() == SLA_PROPERTY_LATENCY:
            yield sla, sla.element or contract.slaDefaultElement


def unplaced_sla_entries(contract: ODCSContract) -> List[str]:
    """Latency SLAs whose element names no table or column of the contract."""
    entries = contract.schema_ or []
    tables = _table_names(contract)
    return [
        _sla_label(sla, element)
        for sla, element in _latency_slas(contract)
        if entries and not any(_sla_applies(element, e, tables) for e in entries)
    ]


def unconvertible_latency_slas(contract: ODCSContract) -> List[str]:
    """Latency SLAs that cannot become a freshness assertion's interval."""
    return [
        _sla_label(sla, element)
        for sla, element in _latency_slas(contract)
        if _sla_interval(sla) is None
    ]


def duplicate_latency_slas(contract: ODCSContract) -> List[str]:
    """Latency SLAs that repeat an earlier one on the same table (same `id`, or
    with no id the same element and driver), so they share its assertion there
    and are skipped. Assertion URNs include the dataset, so the same key on
    different tables is not a duplicate."""
    entries = contract.schema_ or []
    tables = _table_names(contract)
    seen: Set[Tuple[Tuple[str, ...], int]] = set()
    duplicates: List[str] = []
    for sla, element in _latency_slas(contract):
        if _sla_interval(sla) is None:
            continue
        key = ("id", sla.id) if sla.id else ("element", element or "", sla.driver or "")
        targets = {
            (key, index)
            for index, entry in enumerate(entries)
            if _sla_applies(element, entry, tables)
        }
        if targets & seen:
            duplicates.append(_sla_label(sla, element))
        seen |= targets
    return duplicates


def unmapped_sla_properties(
    contract: ODCSContract, retention_mapped: bool = False
) -> List[str]:
    """Distinct SLA properties that are not mapped: all but `latency`, and
    `retention` too unless `retention_glossary_terms` is set."""
    mapped = {SLA_PROPERTY_LATENCY}
    if retention_mapped:
        mapped.add(SLA_PROPERTY_RETENTION)
    return sorted(
        {
            sla.property
            for sla in contract.slaProperties or []
            if sla.property.strip().lower() not in mapped
        }
    )


def _sla_number(sla: ODCSSlaProperty) -> Optional[float]:
    """The SLA's value as a finite number, or None."""
    value = sla.value
    if isinstance(value, str) and value.strip().isdecimal():
        try:
            value = int(value)
        except ValueError:  # beyond Python's digit limit for int()
            return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def _retention_slas(
    contract: ODCSContract,
) -> Iterable[Tuple[ODCSSlaProperty, Optional[str]]]:
    """The `retention` SLA entries, each with its effective element."""
    for sla in contract.slaProperties or []:
        if sla.property.strip().lower() == SLA_PROPERTY_RETENTION:
            yield sla, sla.element or contract.slaDefaultElement


def _retention_days(sla: ODCSSlaProperty) -> Optional[float]:
    days_per_unit = RETENTION_UNIT_DAYS.get((sla.unit or "").strip().lower())
    value = _sla_number(sla)
    if days_per_unit is None or value is None or value < 0:
        return None
    days = value * days_per_unit
    # A huge finite value can overflow to infinity in days.
    return days if math.isfinite(days) else None


def _retention_term(
    days: float, retention_terms: List[RetentionGlossaryTerm]
) -> Optional[str]:
    eligible = [t for t in retention_terms if t.min_days <= days]
    return max(eligible, key=lambda t: t.min_days).term if eligible else None


def retention_term_urn(
    contract: ODCSContract,
    schema_entry: ODCSSchemaObject,
    retention_terms: List[RetentionGlossaryTerm],
) -> Optional[str]:
    """The term for the longest retention SLA on the entry's table or its
    columns: a table keeps its data as long as its longest retention."""
    tables = _table_names(contract)
    applying = (
        _retention_days(sla)
        for sla, element in _retention_slas(contract)
        if _sla_applies(element, schema_entry, tables)
    )
    days = [d for d in applying if d is not None]
    return _retention_term(max(days), retention_terms) if days else None


def unmapped_retention_slas(
    contract: ODCSContract, retention_terms: List[RetentionGlossaryTerm]
) -> List[str]:
    """Retention SLAs that give no term: on no table of the contract, with a
    value or unit that is not a number of days, or fewer days than every
    `retention_glossary_terms` entry."""
    entries = contract.schema_ or []
    tables = _table_names(contract)
    unmapped = []
    for sla, element in _retention_slas(contract):
        days = _retention_days(sla)
        if (
            not any(_sla_applies(element, e, tables) for e in entries)
            or days is None
            or _retention_term(days, retention_terms) is None
        ):
            unmapped.append(_sla_label(sla, element))
    return unmapped


def odcs_to_logical_dataset_mcps(
    contract: ODCSContract,
    schema_entry: ODCSSchemaObject,
    logical_urn: str,
    source_file: Optional[str] = None,
    tag_prefix: Optional[str] = None,
    replicate_contract_metadata: bool = True,
    strip_owner_email_domain: bool = False,
    owner_email_domain: Optional[str] = None,
    classification_terms: Optional[Mapping[str, str]] = None,
    context_in_description: bool = True,
) -> Tuple[List[MetadataChangeProposalWrapper], List[str]]:
    """Emit the aspects ODCS owns on the logical `odcs` dataset.

    Returns `(mcps, unmapped_types)` — the MCPs to emit and any field types that
    fell back to NullType (for SourceReport telemetry). Without
    `context_in_description` the v3.2 `context` is left out of the description,
    for the caller to write as the dataset's AI context.
    """
    mcps: List[MetadataChangeProposalWrapper] = []

    description = dataset_description(
        contract, schema_entry, include_context=context_in_description
    )
    custom_props: Dict[str, str] = {
        PROP_ID: contract.id,
        PROP_SCHEMA_NAME: schema_entry.name,
        PROP_QUALITY_RULE_COUNT: str(_count_quality_rules(schema_entry)),
    }
    # (key, value) pairs emitted only when the value is truthy.
    for key, value in (
        (PROP_VERSION, contract.version),
        (PROP_API_VERSION, contract.apiVersion),
        (PROP_STATUS, contract.status),
        (PROP_PHYSICAL_NAME, schema_entry.physicalName),
        (PROP_SOURCE_FILE, source_file),
        (PROP_DOMAIN, contract.domain),
        (PROP_DATA_PRODUCT, contract.dataProduct),
        (PROP_TENANT, contract.tenant),
    ):
        if value:
            custom_props[key] = value

    if contract.name and schema_entry.name:
        display_name: Optional[str] = f"{contract.name} — {schema_entry.name}"
    else:
        display_name = schema_entry.name or contract.name

    mcps.append(
        MetadataChangeProposalWrapper(
            entityUrn=logical_urn,
            aspect=DatasetPropertiesClass(
                description=description,
                customProperties=custom_props,
                name=display_name,
            ),
        )
    )

    schema_result = build_schema_metadata(
        schema_entry, tag_prefix, classification_terms
    )
    if schema_result.schema_metadata is not None:
        mcps.append(
            MetadataChangeProposalWrapper(
                entityUrn=logical_urn,
                aspect=schema_result.schema_metadata,
            )
        )

    contract_tags: List[str] = []
    if replicate_contract_metadata and contract.tags:
        contract_tags.extend(contract.tags)
    if schema_entry.tags:
        contract_tags.extend(schema_entry.tags)
    tag_associations = _make_tag_associations(contract_tags, tag_prefix)
    if tag_associations:
        mcps.append(
            MetadataChangeProposalWrapper(
                entityUrn=logical_urn,
                aspect=GlobalTagsClass(tags=tag_associations),
            )
        )

    if replicate_contract_metadata:
        owners = _make_owners(
            contract,
            strip_owner_email_domain=strip_owner_email_domain,
            owner_email_domain=owner_email_domain,
        )
        if owners:
            mcps.append(
                MetadataChangeProposalWrapper(
                    entityUrn=logical_urn,
                    aspect=OwnershipClass(owners=owners),
                )
            )

    inst_mem = _institutional_memory_mcp(logical_urn, schema_entry, contract)
    if inst_mem is not None:
        mcps.append(inst_mem)

    deprecation = dataset_deprecation(contract, schema_entry)
    if deprecation is not None:
        mcps.append(
            MetadataChangeProposalWrapper(entityUrn=logical_urn, aspect=deprecation)
        )
    mcps.extend(_field_aspect_mcps(contract, schema_entry, logical_urn))

    return mcps, schema_result.unmapped_types


def odcs_to_logical_parent_mcp(
    physical_urn: str, logical_urn: str
) -> MetadataChangeProposalWrapper:
    """Emit the `logicalParent` (PhysicalInstanceOf) link on the physical dataset.

    The aspect lives on the physical dataset and points at the logical ODCS
    dataset, so ODCS never becomes platform-of-record for the physical asset.
    """
    return MetadataChangeProposalWrapper(
        entityUrn=physical_urn,
        aspect=LogicalParentClass(parent=EdgeClass(destinationUrn=logical_urn)),
    )


# Assertions target the logical `odcs` dataset by default; propagation onto
# bound physical datasets is left to DataHub's PhysicalInstanceOf relationship.
# With `bind_to_physical_dataset` they target the bound physical table instead.


@dataclass
class _RuleContext:
    """Everything a builder needs to emit one rule's assertion."""

    rule: ODCSQualityRule
    column: Optional[str]
    scope: str
    entity_urn: str
    contract_id: str
    index: int
    # For a rule without an `id` on a physically bound entry: what it checks,
    # so the urn survives a rename or reorder (see `rule_content_key`).
    content_key: Optional[str] = None
    # The 2nd, 3rd... rule in the entry with the same content key, so identical
    # checks keep separate urns. 1 for the first, which leaves its urn unchanged.
    content_occurrence: int = 1
    # The contract's own column path. Rules without an id are keyed on it, so
    # the urn doesn't move when the table's column casing is read or not.
    logical_column: Optional[str] = None

    @property
    def label(self) -> str:
        return self.rule.name or self.rule.id or f"<unnamed:{self.scope}:{self.index}>"


def _num(v: Union[float, int]) -> AssertionStdParameterClass:
    """Normalize a numeric threshold to a stable string form.

    Both `5` (int) and `5.0` (float) render as `"5"`; `5.5` renders as `"5.5"`.
    """
    return AssertionStdParameterClass(
        value=f"{float(v):g}",
        type=AssertionStdParameterTypeClass.NUMBER,
    )


def _is_plain_number(
    value: Optional[Union[float, int, str, bool]],
) -> TypeGuard[float]:
    # bool is an int subclass in Python, so exclude it explicitly.
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _must_be_zero(rule: ODCSQualityRule) -> bool:
    """True when the rule's only threshold is exactly `mustBe: 0`."""
    return (
        _is_plain_number(rule.mustBe)
        and float(rule.mustBe) == 0.0
        and _thresholds_set(rule) == ["mustBe"]
    )


_THRESHOLD_FIELD_NAMES = (
    "mustBe",
    "mustNotBe",
    "mustBeGreaterThan",
    "mustBeGreaterOrEqualTo",
    "mustBeLessThan",
    "mustBeLessOrEqualTo",
    "mustBeBetween",
    "mustNotBeBetween",
)


def _thresholds_set(rule: ODCSQualityRule) -> List[str]:
    return [name for name in _THRESHOLD_FIELD_NAMES if getattr(rule, name) is not None]


def _has_any_threshold(rule: ODCSQualityRule) -> bool:
    return bool(_thresholds_set(rule))


def _operator_and_params_from_threshold(
    rule: ODCSQualityRule,
) -> Tuple[Optional[str], Optional[AssertionStdParametersClass]]:
    """Translate an ODCS `mustBe*` threshold into a DataHub operator + parameters.

    Returns `(None, None)` when no native operator applies — either because no
    threshold is provided or because it is an unmappable one such as
    `mustNotBeBetween`.

    A rule may combine thresholds, and all of them must hold. Only `>=` with
    `<=` is one native operator (`BETWEEN` includes both ends); any other
    combination returns `(None, None)`, so the rule is kept as a custom
    assertion with every threshold rather than reduced to the first.
    """
    combined = _thresholds_set(rule)
    if len(combined) > 1:
        if (
            sorted(combined) == ["mustBeGreaterOrEqualTo", "mustBeLessOrEqualTo"]
            and _is_plain_number(rule.mustBeGreaterOrEqualTo)
            and _is_plain_number(rule.mustBeLessOrEqualTo)
        ):
            return AssertionStdOperatorClass.BETWEEN, AssertionStdParametersClass(
                minValue=_num(rule.mustBeGreaterOrEqualTo),
                maxValue=_num(rule.mustBeLessOrEqualTo),
            )
        return None, None
    if rule.mustBeBetween and len(rule.mustBeBetween) == 2:
        return AssertionStdOperatorClass.BETWEEN, AssertionStdParametersClass(
            minValue=_num(rule.mustBeBetween[0]),
            maxValue=_num(rule.mustBeBetween[1]),
        )
    if rule.mustNotBeBetween and len(rule.mustNotBeBetween) == 2:
        return None, None
    if rule.mustBeGreaterThan is not None:
        return AssertionStdOperatorClass.GREATER_THAN, AssertionStdParametersClass(
            value=_num(rule.mustBeGreaterThan)
        )
    if rule.mustBeGreaterOrEqualTo is not None:
        return (
            AssertionStdOperatorClass.GREATER_THAN_OR_EQUAL_TO,
            AssertionStdParametersClass(value=_num(rule.mustBeGreaterOrEqualTo)),
        )
    if rule.mustBeLessThan is not None:
        return AssertionStdOperatorClass.LESS_THAN, AssertionStdParametersClass(
            value=_num(rule.mustBeLessThan)
        )
    if rule.mustBeLessOrEqualTo is not None:
        return (
            AssertionStdOperatorClass.LESS_THAN_OR_EQUAL_TO,
            AssertionStdParametersClass(value=_num(rule.mustBeLessOrEqualTo)),
        )
    if _is_plain_number(rule.mustBe):
        return AssertionStdOperatorClass.EQUAL_TO, AssertionStdParametersClass(
            value=_num(rule.mustBe)
        )
    if _is_plain_number(rule.mustNotBe):
        return AssertionStdOperatorClass.NOT_EQUAL_TO, AssertionStdParametersClass(
            value=_num(rule.mustNotBe)
        )
    return None, None


def _fail_threshold_from_rule(
    rule: ODCSQualityRule, unit: str
) -> Optional[FieldValuesFailThresholdClass]:
    """Map an ODCS tolerance onto a FieldValues failThreshold, exactly or not at all.

    `failThreshold.value` is a long, so only exactly-representable tolerances
    map: no threshold at all (the v3.0 `validValues` form) and `mustBe: 0`
    both mean "no failing rows tolerated"; an integral `mustBeLessOrEqualTo`
    maps to COUNT (rows) or PERCENTAGE (percent). Anything else — strict
    less-than, non-integral values, other operators — returns None and the
    rule is preserved as a custom assertion instead of being approximated.
    """
    if not _has_any_threshold(rule) or _must_be_zero(rule):
        return FieldValuesFailThresholdClass(
            type=FieldValuesFailThresholdTypeClass.COUNT, value=0
        )
    tolerance = rule.mustBeLessOrEqualTo
    if (
        tolerance is not None
        and float(tolerance).is_integer()
        and not any(
            getattr(rule, name) is not None
            for name in _THRESHOLD_FIELD_NAMES
            if name != "mustBeLessOrEqualTo"
        )
    ):
        threshold_type = (
            FieldValuesFailThresholdTypeClass.PERCENTAGE
            if unit == UNIT_PERCENT
            else FieldValuesFailThresholdTypeClass.COUNT
        )
        return FieldValuesFailThresholdClass(type=threshold_type, value=int(tolerance))
    return None


def _stable_assertion_urn(ctx: _RuleContext, rule_kind: str) -> str:
    """Stable assertion URN; the spec's `quality.id` wins when present.

    v3.1's `quality.id` is documented as "a unique identifier ... used to
    create stable, refactor-safe references", so it survives rule renames and
    reordering. The contract id is included so two contracts reusing the same
    rule id do not collide.
    """
    if ctx.rule.id:
        guid_dict = {
            "contract": ctx.contract_id,
            "odcs_rule_id": ctx.rule.id,
            "dataset": ctx.entity_urn,
        }
    elif ctx.content_key is not None:
        guid_dict = {
            "contract": ctx.contract_id,
            "rule_content": ctx.content_key,
            "dataset": ctx.entity_urn,
        }
        if ctx.content_occurrence > 1:
            guid_dict["occurrence"] = str(ctx.content_occurrence)
    else:
        guid_dict = {
            "contract": ctx.contract_id,
            "dataset": ctx.entity_urn,
            "rule_name": ctx.rule.name or f"{rule_kind}_{ctx.index}",
            "rule_kind": rule_kind,
            "field": ctx.logical_column or ctx.column or "",
        }
    return make_assertion_urn(datahub_guid(guid_dict))


# Wording and annotations that do not change what a rule checks.
_RULE_TEXT_FIELDS = frozenset(
    (
        "name",
        "description",
        "businessImpact",
        "dimension",
        "severity",
        "schedule",
        "scheduler",
        "method",
        "tags",
        "customProperties",
        "authoritativeDefinitions",
    )
)


def _unit_ignored(rule: ODCSQualityRule, column: Optional[str]) -> bool:
    """Whether the rule's unit leaves what it checks unchanged, so it stays out
    of the content key. The unit counts only where it picks the native metric
    or threshold type, or shows in a library rule's custom-assertion logic."""
    if not rule.effective_metric:
        # No metric: the logic is the query, implementation or description.
        return True
    rule_type = (rule.type or RULE_TYPE_LIBRARY).strip().lower()
    if rule_type != RULE_TYPE_LIBRARY:
        # SQL, custom and text rules show their query or implementation when
        # they have one; otherwise their logic is the library rendition, unit
        # included.
        return bool(rule.query or _has_implementation(rule))
    if column is None:
        return False
    metric = rule.effective_metric
    if metric in (METRIC_NULL_VALUES, METRIC_DUPLICATE_VALUES, METRIC_DUPLICATE_COUNT):
        # No nulls, or a single column without duplicates, whatever the unit.
        return _must_be_zero(rule) and not (
            metric != METRIC_NULL_VALUES
            and rule.arguments is not None
            and bool(rule.arguments.properties)
        )
    if metric in (METRIC_INVALID_VALUES, METRIC_VALID_VALUES):
        # Natively a per-row check; with no failing rows tolerated the unit
        # does not pick the threshold type.
        args = rule.arguments
        valid_values = (args.validValues if args is not None else None) or (
            rule.validValues
        )
        pattern = args.pattern if args is not None else None
        native = bool(valid_values) != bool(isinstance(pattern, str) and pattern)
        return native and (not _has_any_threshold(rule) or _must_be_zero(rule))
    return False


def _has_implementation(rule: ODCSQualityRule) -> bool:
    # A blank implementation string is skipped by `_custom_logic_for_rule`.
    if isinstance(rule.implementation, str):
        return bool(rule.implementation.strip())
    return rule.implementation is not None


def rule_content_key(
    rule: ODCSQualityRule, schema_name: str, column: Optional[str]
) -> str:
    """A stable key for what a rule checks: the schema entry, the column as the
    contract names it, and the rule without its wording. Renaming or
    reordering the rule keeps the key; changing its check gives a new one.
    Spellings the router treats alike (`rule` for `metric`, an omitted
    `type: library`, the case of `type` and `unit`) key alike."""
    body = rule.model_dump(
        mode="json",
        exclude_none=True,
        exclude=set(_RULE_TEXT_FIELDS | {"metric", "rule", "type", "unit"}),
    )
    body["metric"] = rule.effective_metric
    body["type"] = (rule.type or RULE_TYPE_LIBRARY).strip().lower()
    if not _has_implementation(rule):
        body.pop("implementation", None)
    if not _unit_ignored(rule, column):
        body["unit"] = (rule.unit or UNIT_ROWS).strip().lower()
    for name in _THRESHOLD_FIELD_NAMES:
        # 0 and 0.0 are the same threshold, as `_num` renders them.
        value = body.get(name)
        if _is_plain_number(value):
            body[name] = float(value)
        elif isinstance(value, list):
            body[name] = [float(v) if _is_plain_number(v) else v for v in value]
    if not (rule.query or _has_implementation(rule) or _library_rule_logic(rule)):
        # A text rule's wording is its check.
        body["text"] = _description_to_str(rule.description) or rule.name
    return json.dumps(
        {"schema": schema_name, "column": column or "", "rule": body}, sort_keys=True
    )


def _render_thresholds(rule: ODCSQualityRule) -> List[str]:
    parts: List[str] = []
    for name in _THRESHOLD_FIELD_NAMES:
        value = getattr(rule, name)
        if value is not None:
            parts.append(f"{name} {json.dumps(value)}")
    return parts


def _arguments_json(arguments: Optional[ODCSQualityArguments]) -> Optional[str]:
    if arguments is None:
        return None
    # by_alias + exclude_none so provenance matches the source document, and
    # extra="allow" keeps engine-specific keys.
    payload = arguments.model_dump(by_alias=True, exclude_none=True)
    if not payload:
        return None
    try:
        return json.dumps(payload, sort_keys=True)
    except (TypeError, ValueError):
        return None


def _library_rule_logic(rule: ODCSQualityRule) -> Optional[str]:
    """Stable, human-readable rendition of a library rule for custom `logic`.

    Used when a library metric cannot be represented natively (e.g. a
    duplicate tolerance, a percent-unit rowCount, missingValues) so the
    original intent round-trips into the custom assertion body.
    """
    metric = rule.effective_metric
    if not metric:
        return None
    parts = [metric]
    args_json = _arguments_json(rule.arguments)
    if args_json is not None:
        parts.append(f"arguments={args_json}")
    if rule.validValues is not None:
        try:
            parts.append(f"validValues={json.dumps(rule.validValues)}")
        except (TypeError, ValueError):
            pass
    parts.extend(_render_thresholds(rule))
    if rule.unit:
        parts.append(f"unit {rule.unit}")
    return " ".join(parts)


def _custom_logic_for_rule(rule: ODCSQualityRule, scope: str) -> Optional[str]:
    """Resolve the `logic` body for a CustomAssertionInfo.

    Order: query > serialized implementation > library-rule rendition >
    description > "name:scope".
    """
    if rule.query:
        return rule.query
    if rule.implementation is not None:
        if isinstance(rule.implementation, str):
            stripped = rule.implementation.strip()
            if stripped:
                return stripped
        else:
            try:
                return json.dumps(rule.implementation, sort_keys=True)
            except (TypeError, ValueError):
                pass
    library_logic = _library_rule_logic(rule)
    if library_logic:
        return library_logic
    desc = _description_to_str(rule.description)
    if desc:
        return desc
    if rule.name:
        return f"{rule.name}:{scope}"
    return None


def _custom_props_for_rule(ctx: _RuleContext) -> Dict[str, str]:
    """Per-assertion customProperties, carrying ODCS provenance.

    `odcs.scope` is one of "schema" or "property" — where in the contract the
    rule came from. `odcs.id` is the contract id so an assertion can always be
    traced back to its source contract.
    """
    rule = ctx.rule
    props: Dict[str, str] = {
        PROP_RULE: "true",
        PROP_SCOPE: ctx.scope,
        PROP_ID: ctx.contract_id,
    }
    # (key, value) pairs emitted only when the value is truthy.
    for key, value in (
        (PROP_RULE_ID, rule.id),
        (PROP_RULE_NAME, rule.name),
        (PROP_RULE_METRIC, rule.effective_metric),
        (PROP_RULE_UNIT, rule.unit),
        (PROP_RULE_DIMENSION, rule.dimension),
        (PROP_RULE_SEVERITY, rule.severity),
        (PROP_RULE_BUSINESS_IMPACT, rule.businessImpact),
        (PROP_RULE_TYPE, rule.type),
    ):
        if value:
            props[key] = value
    # arguments stays special-cased: the typed model is serialized via
    # _arguments_json, which returns None when there is nothing to emit.
    args_json = _arguments_json(rule.arguments)
    if args_json is not None:
        props[PROP_RULE_ARGUMENTS] = args_json
    return props


def _rule_external_url(rule: ODCSQualityRule) -> Optional[str]:
    for definition in rule.authoritativeDefinitions or []:
        if definition.url:
            return definition.url
    return None


def _rule_display_description(ctx: _RuleContext) -> str:
    # An assertion's `description` is what the UI shows as its name (assertion
    # list, dataset Contract tab, etc.). ODCS rules frequently omit a
    # description, which would otherwise surface as blank / "No description
    # found", so synthesise a concise label from whatever the rule carries.
    explicit = _description_to_str(ctx.rule.description)
    if explicit:
        return explicit
    rule = ctx.rule
    subject = rule.name or rule.effective_metric or rule.type or "quality rule"
    return f"{subject} on `{ctx.column}`" if ctx.column else subject


def _assertion_info_template(
    ctx: _RuleContext, assertion_type: str
) -> AssertionInfoClass:
    """Shared header for an AssertionInfoClass; caller sets the sub-aspect."""
    return AssertionInfoClass(
        type=assertion_type,
        source=make_assertion_source(),
        description=_rule_display_description(ctx),
        customProperties=_custom_props_for_rule(ctx),
        externalUrl=_rule_external_url(ctx.rule),
    )


def assertion_platform_instance_mcp(
    assertion_urn: str,
) -> MetadataChangeProposalWrapper:
    """Attach the `odcs` platform to an assertion entity.

    AssertionInfo's contract: an EXTERNAL-source assertion is expected to have
    a corresponding dataPlatformInstance aspect naming the platform it was
    ingested from (same pattern as the Snowflake DMF assertions).
    """
    return MetadataChangeProposalWrapper(
        entityUrn=assertion_urn,
        aspect=DataPlatformInstanceClass(
            platform=make_data_platform_urn(ODCS_PLATFORM)
        ),
    )


def _build_field_values_assertion(
    ctx: _RuleContext,
    operator: str,
    parameters: Optional[AssertionStdParametersClass] = None,
    fail_threshold: Optional[FieldValuesFailThresholdClass] = None,
    exclude_nulls: bool = True,
) -> Tuple[str, MetadataChangeProposalWrapper]:
    assertion_urn = _stable_assertion_urn(ctx, rule_kind="field_values")
    assert ctx.column is not None
    field_spec = SchemaFieldSpecClass(path=ctx.column, type="", nativeType="")
    field_values = FieldValuesAssertionClass(
        field=field_spec,
        operator=operator,
        parameters=parameters,
        failThreshold=fail_threshold
        or FieldValuesFailThresholdClass(
            type=FieldValuesFailThresholdTypeClass.COUNT, value=0
        ),
        excludeNulls=exclude_nulls,
    )
    info = _assertion_info_template(ctx, AssertionTypeClass.FIELD)
    info.fieldAssertion = FieldAssertionInfoClass(
        type=FieldAssertionTypeClass.FIELD_VALUES,
        entity=ctx.entity_urn,
        fieldValuesAssertion=field_values,
    )
    return assertion_urn, MetadataChangeProposalWrapper(
        entityUrn=assertion_urn, aspect=info
    )


def _build_field_metric_assertion(
    ctx: _RuleContext,
    metric: str,
    operator: str,
    params: AssertionStdParametersClass,
) -> Tuple[str, MetadataChangeProposalWrapper]:
    assertion_urn = _stable_assertion_urn(ctx, rule_kind="field_metric")
    assert ctx.column is not None
    field_spec = SchemaFieldSpecClass(path=ctx.column, type="", nativeType="")
    info = _assertion_info_template(ctx, AssertionTypeClass.FIELD)
    info.fieldAssertion = FieldAssertionInfoClass(
        type=FieldAssertionTypeClass.FIELD_METRIC,
        entity=ctx.entity_urn,
        fieldMetricAssertion=FieldMetricAssertionClass(
            field=field_spec,
            metric=metric,
            operator=operator,
            parameters=params,
        ),
    )
    return assertion_urn, MetadataChangeProposalWrapper(
        entityUrn=assertion_urn, aspect=info
    )


def _build_volume_assertion(
    ctx: _RuleContext,
    operator: str,
    params: AssertionStdParametersClass,
) -> Tuple[str, MetadataChangeProposalWrapper]:
    assertion_urn = _stable_assertion_urn(ctx, rule_kind="volume")
    info = _assertion_info_template(ctx, AssertionTypeClass.VOLUME)
    info.volumeAssertion = VolumeAssertionInfoClass(
        type=VolumeAssertionTypeClass.ROW_COUNT_TOTAL,
        entity=ctx.entity_urn,
        rowCountTotal=RowCountTotalClass(operator=operator, parameters=params),
    )
    return assertion_urn, MetadataChangeProposalWrapper(
        entityUrn=assertion_urn, aspect=info
    )


def _build_sql_assertion(
    ctx: _RuleContext,
    operator: str,
    params: AssertionStdParametersClass,
) -> Tuple[str, MetadataChangeProposalWrapper]:
    assertion_urn = _stable_assertion_urn(ctx, rule_kind="sql")
    info = _assertion_info_template(ctx, AssertionTypeClass.SQL)
    info.sqlAssertion = SqlAssertionInfoClass(
        type=SqlAssertionTypeClass.METRIC,
        entity=ctx.entity_urn,
        statement=ctx.rule.query or "",
        operator=operator,
        parameters=params,
    )
    return assertion_urn, MetadataChangeProposalWrapper(
        entityUrn=assertion_urn, aspect=info
    )


def _build_custom_assertion(
    ctx: _RuleContext,
    custom_type: Optional[str] = None,
) -> Optional[Tuple[str, MetadataChangeProposalWrapper]]:
    """Build a CustomAssertionInfo for a rule, or None to signal a skip.

    A custom assertion must have a non-None `logic` body. If the rule has no
    query / implementation / library rendition / description / name, the
    caller skips with a warning rather than emit a content-less assertion.
    """
    logic = _custom_logic_for_rule(ctx.rule, ctx.scope)
    if logic is None:
        return None
    assertion_urn = _stable_assertion_urn(ctx, rule_kind="custom")
    resolved_type = custom_type or ctx.rule.effective_metric or ctx.rule.type or "odcs"
    field_urn = (
        make_schema_field_urn(ctx.entity_urn, ctx.column) if ctx.column else None
    )
    info = _assertion_info_template(ctx, AssertionTypeClass.CUSTOM)
    combined = _thresholds_set(ctx.rule)
    props = info.customProperties
    if (
        props is not None
        and combined
        and (ctx.rule.query or _has_implementation(ctx.rule))
    ):
        # The logic then says how to measure, not what passes; keep the thresholds beside it.
        props[PROP_RULE_THRESHOLDS] = json.dumps(
            {name: getattr(ctx.rule, name) for name in combined},
            sort_keys=True,
            default=str,
        )
    info.customAssertion = CustomAssertionInfoClass(
        type=resolved_type,
        entity=ctx.entity_urn,
        field=field_urn,
        logic=logic,
    )
    return assertion_urn, MetadataChangeProposalWrapper(
        entityUrn=assertion_urn, aspect=info
    )


def iter_schema_rules(
    schema_entry: ODCSSchemaObject,
) -> Iterable[Tuple[ODCSQualityRule, Optional[str], str]]:
    """Yield (rule, column, scope) for rules attached to one schema entry.

    Per spec, quality rules live at the schema-object level (scope="schema",
    no column) or the property level (scope="property", column = the dotted
    field path).
    """
    for rule in schema_entry.quality or []:
        yield rule, None, SCOPE_SCHEMA
    for field_path, prop in _walk_properties(schema_entry.properties):
        for rule in prop.quality or []:
            yield rule, field_path, SCOPE_PROPERTY


@dataclass
class AssertionRoutingTrace:
    """Per-rule routing decisions for SourceReport telemetry."""

    skipped_no_body: List[str] = field(default_factory=list)
    skipped_no_column: List[str] = field(default_factory=list)
    routed_to_custom: List[str] = field(default_factory=list)
    deprecated_rule_key: List[str] = field(default_factory=list)
    # Id-less rules that check the same thing as an earlier rule in the entry.
    repeated_rule_checks: List[str] = field(default_factory=list)


def _custom_or_skip(
    ctx: _RuleContext,
    trace: AssertionRoutingTrace,
    custom_type: Optional[str] = None,
) -> Optional[Tuple[str, MetadataChangeProposalWrapper]]:
    built = _build_custom_assertion(ctx, custom_type=custom_type)
    if built is None:
        trace.skipped_no_body.append(ctx.label)
        return None
    trace.routed_to_custom.append(ctx.label)
    return built


def _route_library_rule(
    ctx: _RuleContext,
    trace: AssertionRoutingTrace,
) -> Optional[Tuple[str, MetadataChangeProposalWrapper]]:
    rule = ctx.rule
    metric = rule.effective_metric
    unit = (rule.unit or UNIT_ROWS).strip().lower()
    args = rule.arguments

    if metric == METRIC_NULL_VALUES:
        if ctx.column is None:
            return _custom_or_skip(ctx, trace)
        if _must_be_zero(rule):
            # "no null values at all" — a per-row NOT_NULL check with zero
            # tolerated failures. excludeNulls must be False or the check
            # would never see the very rows it is asserting about.
            return _build_field_values_assertion(
                ctx,
                operator=AssertionStdOperatorClass.NOT_NULL,
                fail_threshold=FieldValuesFailThresholdClass(
                    type=FieldValuesFailThresholdTypeClass.COUNT, value=0
                ),
                exclude_nulls=False,
            )
        op_opt, params_opt = _operator_and_params_from_threshold(rule)
        if op_opt is None or params_opt is None:
            return _custom_or_skip(ctx, trace)
        metric_type = (
            FieldMetricTypeClass.NULL_PERCENTAGE
            if unit == UNIT_PERCENT
            else FieldMetricTypeClass.NULL_COUNT
        )
        return _build_field_metric_assertion(
            ctx, metric=metric_type, operator=op_opt, params=params_opt
        )

    if metric in (METRIC_DUPLICATE_VALUES, METRIC_DUPLICATE_COUNT):
        if args is not None and args.properties:
            # Multi-column uniqueness (schema-level duplicateValues) has no
            # native DataHub metric; preserve as custom.
            return _custom_or_skip(ctx, trace)
        if ctx.column is not None and _must_be_zero(rule):
            # Zero duplicates <=> the column is fully unique.
            return _build_field_metric_assertion(
                ctx,
                metric=FieldMetricTypeClass.UNIQUE_PERCENTAGE,
                operator=AssertionStdOperatorClass.EQUAL_TO,
                params=AssertionStdParametersClass(value=_num(100)),
            )
        # "at most N duplicates" has no native duplicate-count metric, and
        # inverting it into a unique-percentage bound would change semantics.
        return _custom_or_skip(ctx, trace)

    if metric in (METRIC_INVALID_VALUES, METRIC_VALID_VALUES):
        valid_values = (
            args.validValues if args is not None else None
        ) or rule.validValues
        pattern = args.pattern if args is not None else None
        if ctx.column is None or (valid_values and pattern):
            return _custom_or_skip(ctx, trace)
        fail_threshold = _fail_threshold_from_rule(rule, unit)
        if fail_threshold is None:
            return _custom_or_skip(ctx, trace)
        if valid_values:
            try:
                serialized = json.dumps(valid_values)
            except (TypeError, ValueError):
                return _custom_or_skip(ctx, trace)
            return _build_field_values_assertion(
                ctx,
                operator=AssertionStdOperatorClass.IN,
                parameters=AssertionStdParametersClass(
                    value=AssertionStdParameterClass(
                        value=serialized,
                        type=AssertionStdParameterTypeClass.SET,
                    )
                ),
                fail_threshold=fail_threshold,
            )
        if pattern and isinstance(pattern, str):
            return _build_field_values_assertion(
                ctx,
                operator=AssertionStdOperatorClass.REGEX_MATCH,
                parameters=AssertionStdParametersClass(
                    value=AssertionStdParameterClass(
                        value=pattern,
                        type=AssertionStdParameterTypeClass.STRING,
                    )
                ),
                fail_threshold=fail_threshold,
            )
        return _custom_or_skip(ctx, trace)

    if metric == METRIC_MISSING_VALUES:
        # "value is in an author-defined missing list (possibly including
        # null)" has no native metric; NOT_IN plus null handling would change
        # semantics, so the rule is preserved as custom.
        return _custom_or_skip(ctx, trace)

    if metric == METRIC_ROW_COUNT:
        if unit == UNIT_PERCENT:
            # A relative row count only makes sense against some baseline the
            # contract does not define; preserve as custom.
            return _custom_or_skip(ctx, trace)
        op_opt, params_opt = _operator_and_params_from_threshold(rule)
        if op_opt is None or params_opt is None:
            return _custom_or_skip(ctx, trace)
        return _build_volume_assertion(ctx, operator=op_opt, params=params_opt)

    # Unknown library metric (ODCS does not constrain engines from extending).
    return _custom_or_skip(ctx, trace)


def _route_and_build(
    ctx: _RuleContext,
    trace: AssertionRoutingTrace,
    api_version: str,
) -> Optional[Tuple[str, MetadataChangeProposalWrapper]]:
    """Route a single rule to the appropriate assertion builder.

    Returns None when the rule produces no assertion. The trace is updated
    in-place so the source can report aggregate counters.
    """
    rule = ctx.rule
    rule_type = (rule.type or RULE_TYPE_LIBRARY).strip().lower()

    if rule_type == RULE_TYPE_SQL:
        if rule.query:
            op_opt, params_opt = _operator_and_params_from_threshold(rule)
            if op_opt is not None and params_opt is not None:
                return _build_sql_assertion(ctx, operator=op_opt, params=params_opt)
        return _custom_or_skip(ctx, trace)

    if rule_type == RULE_TYPE_CUSTOM:
        return _custom_or_skip(ctx, trace, custom_type=rule.engine)

    if rule_type == RULE_TYPE_TEXT:
        return _custom_or_skip(ctx, trace, custom_type=RULE_TYPE_TEXT)

    # library (the default)
    if rule.used_deprecated_rule_key and api_version.startswith("3.1"):
        trace.deprecated_rule_key.append(ctx.label)
    return _route_library_rule(ctx, trace)


# `{{object}}` is an escaped brace pair in some templating tools, not the
# placeholder, so a doubled brace is left alone.
_OBJECT_PLACEHOLDER_RE = re.compile(r"(?<![{$])\$?\{object\}(?!\})")


def has_object_placeholder(query: str) -> bool:
    return _OBJECT_PLACEHOLDER_RE.search(query) is not None


def has_object_reference(text: str) -> bool:
    """Whether `{object}` is left in the text other than as an escaped `{{object}}`.

    Catches a mistyped placeholder such as `{object}}` that is not substituted.
    """
    return "{object}" in text.replace("{{object}}", "")


def substitute_object_placeholder(query: str, table: str) -> str:
    return _OBJECT_PLACEHOLDER_RE.sub(lambda _: table, query)


def odcs_to_assertion_mcps(
    contract: ODCSContract,
    schema_entry: ODCSSchemaObject,
    entity_urn: str,
    bound_table: Optional[str] = None,
    column_paths: Optional[Mapping[str, str]] = None,
) -> Tuple[List[str], List[MetadataChangeProposalWrapper], AssertionRoutingTrace]:
    """Emit Assertion entities for every rule on one schema entry.

    Assertions target `entity_urn`: the logical dataset, or the bound physical
    table under `bind_to_physical_dataset`. Each assertion also gets a
    dataPlatformInstance aspect attributing it to the `odcs` platform. Returns the assertion URNs,
    the MCPs, and a routing trace.
    """
    assertion_urns: List[str] = []
    mcps: List[MetadataChangeProposalWrapper] = []
    trace = AssertionRoutingTrace()
    api_version = (contract.apiVersion or "").lstrip("v")
    # Content key -> (rules seen with it, the first one's label).
    seen_checks: Dict[str, Tuple[int, str]] = {}

    for index, (rule, column, scope) in enumerate(iter_schema_rules(schema_entry)):
        # Keyed before the table is substituted into the query, so the key
        # does not move with the table.
        content_key = (
            rule_content_key(rule, schema_entry.name, column)
            if column_paths is not None and not rule.id
            else None
        )
        if bound_table and rule.query:
            # Before routing, so the SQL assertion and the custom-assertion
            # fallback show the same query.
            rule = rule.model_copy(
                update={"query": substitute_object_placeholder(rule.query, bound_table)}
            )
        if column and column_paths is not None and column not in column_paths:
            # A measure has no column on the physical table to check.
            trace.skipped_no_column.append(rule.name or rule.id or column)
            continue
        ctx = _RuleContext(
            rule=rule,
            column=(column_paths or {}).get(column, column) if column else column,
            scope=scope,
            entity_urn=entity_urn,
            contract_id=contract.id,
            index=index,
            content_key=content_key,
            logical_column=column,
        )
        if content_key is not None:
            count, first_label = seen_checks.get(content_key, (0, ctx.label))
            seen_checks[content_key] = (count + 1, first_label)
            if count:
                ctx.content_occurrence = count + 1
                trace.repeated_rule_checks.append(f"{ctx.label} (as {first_label})")
        built = _route_and_build(ctx, trace, api_version)
        if built is None:
            continue
        assertion_urn, mcp = built
        assertion_urns.append(assertion_urn)
        mcps.append(mcp)
        mcps.append(assertion_platform_instance_mcp(assertion_urn))

    return assertion_urns, mcps, trace


def _without_measures(schema_entry: ODCSSchemaObject) -> ODCSSchemaObject:
    """The schema entry minus v3.2 `semanticType: measure` properties.

    A measure is an aggregate expression (`transformLogic`), not a column of the
    physical table, so the schema-compliance assertion must not require it.
    """

    def keep(props: Optional[List[ODCSProperty]]) -> Optional[List[ODCSProperty]]:
        if props is None:
            return None
        return [
            p.model_copy(update={"properties": keep(p.properties)})
            for p in props
            if (p.semanticType or "").strip().lower() != SEMANTIC_TYPE_MEASURE
        ]

    return schema_entry.model_copy(update={"properties": keep(schema_entry.properties)})


def odcs_to_schema_assertion_mcps(
    contract: ODCSContract,
    schema_entry: ODCSSchemaObject,
    entity_urn: str,
    compatibility: SchemaAssertionCompatibility,
    column_paths: Optional[Mapping[str, str]] = None,
    classification_terms: Optional[Mapping[str, str]] = None,
    tag_prefix: Optional[str] = None,
) -> Tuple[Optional[str], List[MetadataChangeProposalWrapper]]:
    """Emit one DATA_SCHEMA assertion pinning the contract's schema.

    The assertion carries the ODCS-derived SchemaMetadata and targets
    `entity_urn`: "this dataset must present (at least) this schema". This is
    what makes schema drift an evaluable contract violation rather than an
    implied one. Returns (None, []) when the entry declares no
    properties — there is no schema to assert.
    """
    # tag_prefix covers every tag the source emits; without it here the
    # assertion's field tags name different tag entities than the dataset's.
    schema_result = build_schema_metadata(
        _without_measures(schema_entry),
        tag_prefix=tag_prefix,
        classification_terms=classification_terms,
    )
    if schema_result.schema_metadata is None:
        return None, []
    for schema_field in schema_result.schema_metadata.fields:
        schema_field.fieldPath = (column_paths or {}).get(
            schema_field.fieldPath, schema_field.fieldPath
        )
    assertion_urn = make_assertion_urn(
        datahub_guid(
            {
                "contract": contract.id,
                "dataset": entity_urn,
                "kind": "schema_compliance",
                "schema": schema_entry.name,
            }
        )
    )
    info = AssertionInfoClass(
        type=AssertionTypeClass.DATA_SCHEMA,
        source=make_assertion_source(),
        description=(
            f"Schema compliance with ODCS contract '{contract.id}' "
            f"schema '{schema_entry.name}'"
        ),
        customProperties={
            PROP_ID: contract.id,
            PROP_SCOPE: SCOPE_SCHEMA,
            PROP_ASSERTION: ASSERTION_SCHEMA_COMPLIANCE,
        },
        schemaAssertion=SchemaAssertionInfoClass(
            entity=entity_urn,
            schema=schema_result.schema_metadata,
            compatibility=compatibility.value,
        ),
    )
    return assertion_urn, [
        MetadataChangeProposalWrapper(entityUrn=assertion_urn, aspect=info),
        assertion_platform_instance_mcp(assertion_urn),
    ]


# The interval's `multiple` is an Avro int.
_MAX_INTERVAL_MULTIPLE = 2**31 - 1


def _sla_interval(sla: ODCSSlaProperty) -> Optional[FixedIntervalScheduleClass]:
    unit = SLA_UNIT_TO_CALENDAR_INTERVAL.get((sla.unit or "").strip().lower())
    value = _sla_number(sla)
    if (
        unit is None
        or value is None
        or not 0 < value <= _MAX_INTERVAL_MULTIPLE
        or not value.is_integer()
    ):
        return None
    return FixedIntervalScheduleClass(unit=unit, multiple=int(value))


@dataclass
class SlaFreshnessResult:
    """Freshness assertions for one schema entry."""

    assertion_urns: List[str] = field(default_factory=list)
    mcps: List[MetadataChangeProposalWrapper] = field(default_factory=list)


def _sla_assertion_urn(
    contract: ODCSContract, sla: ODCSSlaProperty, element: Optional[str], urn: str
) -> str:
    # The SLA's stable `id` (v3.1+) survives edits to its element; without one
    # the element and driver tell entries apart.
    if sla.id:
        key = {"contract": contract.id, "sla_id": sla.id, "dataset": urn}
    else:
        key = {
            "contract": contract.id,
            "dataset": urn,
            "kind": "sla_latency",
            "element": element or "",
        }
        if sla.driver:
            key["driver"] = sla.driver
    return make_assertion_urn(datahub_guid(key))


def odcs_to_sla_freshness_assertion_mcps(
    contract: ODCSContract,
    schema_entry: ODCSSchemaObject,
    entity_urn: str,
) -> SlaFreshnessResult:
    """One FRESHNESS assertion per `latency` SLA that applies to the entry.

    Like the quality-rule assertions, it records the contract's promise on
    `entity_urn`. A latency without a whole positive value and an
    unambiguous unit, or one repeating an earlier entry, produces none; see
    `unconvertible_latency_slas` and `duplicate_latency_slas`.
    """
    result = SlaFreshnessResult()
    tables = _table_names(contract)
    for sla, element in _latency_slas(contract):
        if not _sla_applies(element, schema_entry, tables):
            continue
        interval = _sla_interval(sla)
        if interval is None:
            continue
        urn = _sla_assertion_urn(contract, sla, element, entity_urn)
        if urn in result.assertion_urns:
            continue
        props = {
            PROP_ID: contract.id,
            PROP_SCOPE: SCOPE_SCHEMA,
            PROP_ASSERTION: ASSERTION_SLA_LATENCY,
        }
        for key, value in ((PROP_SLA_ELEMENT, element), (PROP_SLA_DRIVER, sla.driver)):
            if value:
                props[key] = value
        description = sla.description or (
            f"Latency SLA: {interval.multiple} {sla.unit}"
            + (f" on `{element}`" if element else "")
        )
        info = AssertionInfoClass(
            type=AssertionTypeClass.FRESHNESS,
            source=make_assertion_source(),
            description=description,
            customProperties=props,
            freshnessAssertion=FreshnessAssertionInfoClass(
                type=FreshnessAssertionTypeClass.DATASET_CHANGE,
                entity=entity_urn,
                schedule=FreshnessAssertionScheduleClass(
                    type=FreshnessAssertionScheduleTypeClass.FIXED_INTERVAL,
                    fixedInterval=interval,
                ),
            ),
        )
        result.assertion_urns.append(urn)
        result.mcps.append(MetadataChangeProposalWrapper(entityUrn=urn, aspect=info))
        result.mcps.append(assertion_platform_instance_mcp(urn))
    return result


def odcs_data_contract_urn(entity_urn: str) -> str:
    # Stable per target dataset and identical to the convention the DataContract
    # SDK uses, so a hand-authored contract and the ODCS-derived one collapse to
    # the same urn instead of racing as duplicates. Because the urn is keyed on
    # the entity, the logical and physical contracts are distinct entities.
    return f"urn:li:dataContract:{datahub_guid({'entity': entity_urn})}"


def odcs_data_contract_id_urn(
    contract: ODCSContract, schema_entry: ODCSSchemaObject, prefix: Optional[str]
) -> str:
    """The contract urn keyed on the ODCS `id` and schema entry.

    The schema entry is always part of it, so an entry keeps its urn when the
    contract gains or loses another entry. A `/` inside the id or schema entry
    key is encoded, so `a/b` + `c` and `a` + `b/c` stay distinct.
    """
    parts = [
        contract_urn_part(contract.id),
        contract_urn_part(schema_entry_key(schema_entry)),
    ]
    if prefix:
        parts.insert(0, prefix)
    return DataContractUrn("/".join(parts)).urn()


def schema_entry_key(schema_entry: ODCSSchemaObject) -> str:
    """The schema entry's part of an id-keyed contract urn: its ODCS `id`, which
    the spec says should stay stable across versions, else its `name`, which
    may change when the contract is refactored."""
    return (schema_entry.id or "").strip() or schema_entry.name


def contract_urn_part(value: str) -> str:
    """An id or schema entry key as it appears in an id-keyed contract urn."""
    return value.strip().replace("%", "%25").replace("/", "%2F")


def urn_encoded_length(urn: str) -> int:
    """The urn's length as GMS checks it: URL-encoded, the way Java's
    URLEncoder does it (UrnValidationUtil)."""
    return len(urllib.parse.quote_plus(urn, safe="*"))


# Userinfo is the authority's part before its last `@`; it cannot hold `/`, `?`
# or `#`, which start the path, so an `@` there (`/a@b`) is never redacted, but
# an unencoded `@` in a password is.
_URL_CREDENTIALS_RE = re.compile(r"(?<=://)[^\s/?#@:]+:[^\s/?#]*@(?=[^\s/?#@]+)")


def redact_url_credentials(text: str) -> str:
    """Replaces `user:password@` in URLs, so stored contract text holds no secrets."""
    return _URL_CREDENTIALS_RE.sub("<redacted>@", text)


def odcs_to_data_contract_mcps(
    contract: ODCSContract,
    entity_urn: str,
    schema_assertion_urn: Optional[str],
    data_quality_assertion_urns: List[str],
    freshness_assertion_urns: List[str],
    contract_urn: Optional[str] = None,
    raw_contract: Optional[str] = None,
    lifecycle_stage: Optional[str] = None,
    write_status: bool = True,
) -> Tuple[Optional[str], List[MetadataChangeProposalWrapper]]:
    """Emit a native DataHub `dataContract` on `entity_urn`.

    Both the logical `odcs` dataset (where the assertions actually live — the
    self-consistent home) and the bound physical dataset (where consumers browse)
    use this: the contract just references the schema, data-quality and
    freshness assertion urns, never duplicating assertion entities. State
    mirrors ODCS `status` (`active` and `deprecated` -> ACTIVE, otherwise
    PENDING); the caller emits no contract for a `retired` one. Returns
    (None, []) when the entry produced no assertions worth pinning a contract to.
    `contract_urn` defaults to the urn keyed on `entity_urn`. `lifecycle_stage`
    is the stage the caller found the server accepts for the contract's status;
    the `status` aspect is written whole, so None clears an earlier stage;
    `write_status=False` leaves the `status` aspect out, keeping whatever stage
    it has.
    """
    schema_contracts = (
        [SchemaContractClass(assertion=schema_assertion_urn)]
        if schema_assertion_urn
        else None
    )
    dq_contracts = [
        DataQualityContractClass(assertion=urn) for urn in data_quality_assertion_urns
    ]
    freshness_contracts = [
        FreshnessContractClass(assertion=urn) for urn in freshness_assertion_urns
    ]
    if schema_contracts is None and not dq_contracts and not freshness_contracts:
        return None, []

    contract_urn = contract_urn or odcs_data_contract_urn(entity_urn)
    # A deprecated contract is still in force until it is retired, so it is
    # active; its Deprecated lifecycle stage says it is on its way out.
    state = (
        DataContractStateClass.ACTIVE
        if _contract_status(contract) in CONTRACT_STATUSES_IN_FORCE
        else DataContractStateClass.PENDING
    )
    mcps = list(
        MetadataChangeProposalWrapper.construct_many(
            entityUrn=contract_urn,
            aspects=[
                DataContractPropertiesClass(
                    entity=entity_urn,
                    schema=schema_contracts,
                    dataQuality=dq_contracts or None,
                    freshness=freshness_contracts or None,
                    rawContract=raw_contract,
                ),
                *(
                    [StatusClass(removed=False, lifecycleStage=lifecycle_stage)]
                    if write_status
                    else []
                ),
                DataContractStatusClass(state=state),
            ],
        )
    )
    return contract_urn, mcps


def odcs_to_data_product_urn(data_product: str) -> str:
    """The DataProduct urn a contract's `dataProduct` value names, read as an id.

    Raises `InvalidUrnError` when the value cannot form a urn — e.g. commas and
    parens are structural in urns, so `Sales, Orders (EU)` only resolves by name.
    """
    urn = make_data_product_urn(data_product.strip())
    DataProductUrn.from_string(urn)
    return urn


def odcs_to_domain_urn(domain: str) -> str:
    """The Domain urn a contract's `domain` value names, read as an id.

    Raises `InvalidUrnError` when the value cannot form a urn, or is a urn that
    is not a plain Domain urn (another entity's, odd casing, or a urn nested in
    the id), which `make_domain_urn` would otherwise wrap into a bogus Domain id.
    """
    value = domain.strip()
    if value.lower().startswith("urn:") and not value.startswith("urn:li:domain:"):
        raise InvalidUrnError(f"Not a Domain urn: {value}")
    urn = make_domain_urn(value)
    if DomainUrn.from_string(urn).id.lower().startswith("urn:"):
        raise InvalidUrnError(f"Not a Domain urn: {value}")
    return urn


def odcs_to_data_product_output_port_mcps(
    data_product_urn: str, asset_urns: List[str], name: Optional[str] = None
) -> List[MetadataChangeProposalClass]:
    """Add `asset_urns` to a DataProduct as output ports, as an additive patch.

    A patch, not a `DataProductProperties` write, because ODCS contributes to a
    product it does not own and must not clear assets added by hand or another
    source. `name` is set only for a product this run creates, so it never
    overwrites a display name curated in DataHub.
    """
    patcher = DataProductPatchBuilder(data_product_urn)
    if name is not None:
        patcher.set_name(name)
    for asset_urn in asset_urns:
        patcher.add_asset(asset_urn, output_port=True)
    return patcher.build()
