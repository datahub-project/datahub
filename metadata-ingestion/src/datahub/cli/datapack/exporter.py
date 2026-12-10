"""Export entities from a live DataHub instance into a loadable data pack."""

import hashlib
import json
import logging
import pathlib
import re
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import (
    AbstractSet,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Protocol,
    Sequence,
    Set,
    Tuple,
    Type,
)

from datahub.cli.datapack.loader import (
    CLOUD_FILES_FIELD,
    PARTIAL_FIELD,
    aspect_payload,
    collect_urn_refs,
    reference_entity_types,
)
from datahub.cli.datapack.time_shift import (
    TIME_SHIFT_PATHS_FIELD,
    AspectPaths,
    iter_shifted_timestamps,
    map_shifted_timestamps,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.serialization_helper import (
    post_json_transform,
    pre_json_transform,
)
from datahub.ingestion.graph.entity_aspect_specs import EntityAspectSpecs
from datahub.ingestion.graph.filters import RawSearchFilter, generate_filter
from datahub.ingestion.graph.openapi import ScrollResult
from datahub.ingestion.sink.file import write_metadata_file
from datahub.metadata.schema_classes import (
    ASPECT_NAME_MAP,
    KEY_ASPECTS,
    BrowsePathsV2Class,
    ChangeTypeClass,
    CorpGroupInfoClass,
    DomainPropertiesClass,
    GlossaryNodeInfoClass,
    GroupMembershipClass,
    NativeGroupMembershipClass,
    StatusClass,
    _Aspect,
)
from datahub.metadata.urns import SchemaFieldUrn
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.urn import guess_entity_type

logger = logging.getLogger(__name__)

# A pack record or other JSON object, as read from or written to a pack file.
JsonDict = Dict[str, object]

INDEX_FILE = "index.json"
PREREQUISITES_FILE = "01-prerequisites.json"
DEFINITIONS_FILE = "02-definitions.json"
DATA_FILE = "03-data.json"
TIMESERIES_FILE = "04-timeseries.json"
# Listed under cloud_files in the index: loaded only on DataHub Cloud.
CLOUD_FILE = "05-cloud.json"
# Cloud-only records of the prerequisite and definition tiers, loaded first.
CLOUD_PREREQUISITES_FILE = "05-cloud-prerequisites.json"
CLOUD_DEFINITIONS_FILE = "05-cloud-definitions.json"
REGISTRY_ENTRY_FILE = "registry-entry.json"
# Every file name this command writes; --force removes stale copies of these.
PACK_FILE_NAMES: FrozenSet[str] = frozenset(
    {
        INDEX_FILE,
        PREREQUISITES_FILE,
        DEFINITIONS_FILE,
        DATA_FILE,
        TIMESERIES_FILE,
        CLOUD_FILE,
        CLOUD_PREREQUISITES_FILE,
        CLOUD_DEFINITIONS_FILE,
        REGISTRY_ENTRY_FILE,
    }
)
URL_PLACEHOLDER = "<REPLACE_WITH_BASE_URL>/" + INDEX_FILE

# Load order is driven by the server's write-time (proposal) validators, which
# read the referenced entity while the request is handled. Within one async
# file nothing orders writes, so each dependency level gets its own waited file:
# - UrnAnnotationValidator enforces `exist: true` on StructuredPropertyDefinition
#   valueType (dataType), entityTypes (entityType) and allowedPlatforms
#   (dataPlatform); LifecycleStageValidator requires Status.lifecycleStage to
#   name an existing lifecycleStageType. dataType/entityType come from the
#   server's registry, so only platforms and lifecycle stages are exported.
# - StructuredPropertiesValidator rejects assignments whose definition is
#   missing, on any entity type (including tags, terms, users, forms).
# No validator checks that tags, terms, domains, owners, ownership types or
# forms exist, so those load with the data, first in the file.
PREREQUISITE_ENTITY_TYPES: Sequence[str] = ("dataPlatform", "lifecycleStageType")
DEFINITION_ENTITY_TYPES: Sequence[str] = ("structuredProperty", "ownershipType")
# Entities other records are validated against; see _cloud_only_records.
_MOVES_WHOLE_ENTITY_TYPES = frozenset(
    {*PREREQUISITE_ENTITY_TYPES, *DEFINITION_ENTITY_TYPES}
)
REFERENCE_ENTITY_TYPES: Sequence[str] = (
    "tag",
    "glossaryNode",
    "glossaryTerm",
    "domain",
    "corpuser",
    "corpGroup",
    "businessAttribute",
    "form",
)

# Registered types left out of an export unless named with --entity-type.
# Everything prefixed dataHub* is excluded too: secrets, access tokens,
# connections, policies, roles, ingestion sources, execution requests, views,
# personas, page templates and other instance configuration.
EXCLUDED_BY_DEFAULT: Mapping[str, str] = {
    "dataPlatform": "bootstrapped catalog; custom platforms the pack references "
    "are added automatically",
    "dataType": "derived from the server's entity registry",
    "entityType": "derived from the server's entity registry",
    "lifecycleStageType": "bootstrapped catalog; custom stages the pack references "
    "are added automatically",
    "searchTemplate": "instance search configuration",
    "globalSettings": "instance settings",
    "inviteToken": "credential",
    "telemetry": "instance telemetry",
    "service": "external service endpoints (MCP server URLs, custom headers)",
    "platformResource": "connector and application state",
    "role": "access-management roles and the actors granted them",
    "test": "metadata test definitions and their actions",
    "post": "home page announcements of the source instance",
    "query": "SQL text can embed literals and credentials; high volume",
    "dataProcessInstance": "run history; high volume",
}
EXCLUDED_PREFIX = "dataHub"

# Aspects never exported, whatever the flags: they carry credentials, per-user
# settings or privilege grants, and loading them elsewhere would overwrite a
# same-named user's password or grant roles.
SENSITIVE_ASPECTS: Mapping[str, str] = {
    "corpUserCredentials": "salt, hashed password and reset token",
    "corpUserSettings": "per-user settings (views, notifications, appearance)",
    "roleMembership": "DataHub role grants (users and groups)",
    "slackUserInfo": "the user's identity in the source Slack workspace",
    "icebergWarehouseInfo": "warehouse client secret reference and role ARNs",
}

# Group membership is pack content when the group is in the pack. Entries for
# other groups are dropped: on the target they would resolve to whatever
# same-named group exists there, along with the policies attached to it.
_MEMBERSHIP_LIST_FIELDS: Mapping[str, str] = {
    GroupMembershipClass.ASPECT_NAME: "groups",
    NativeGroupMembershipClass.ASPECT_NAME: "nativeGroups",
    # Deprecated nested-group list; the group's other info is kept even when
    # every listed group is dropped.
    CorpGroupInfoClass.ASPECT_NAME: "groups",
}

# Aspects SchemaFieldSideEffect writes on schemaField entities when the parent
# dataset's schemaMetadata/status is written; an entity holding nothing else
# is recreated by loading the dataset.
_DERIVED_SCHEMA_FIELD_ASPECTS: FrozenSet[str] = frozenset(
    {StatusClass.ASPECT_NAME, "schemaFieldAliases"}
)

# Bootstrap MCPs are written with runId "bootstrap-<name>-<version>"
# (BootstrapMCPStep), so every instance of that version already has them.
_BOOTSTRAP_RUN_ID_PREFIX = "bootstrap-"
# Every server bootstraps these roles, so a reference to one is never missing,
# even when the source edited the role after bootstrap. Keep in sync with
# metadata-service/configuration/src/main/resources/bootstrap_mcps/roles.yaml.
_BUILT_IN_ROLES: FrozenSet[str] = frozenset(
    f"urn:li:dataHubRole:{name}" for name in ("Admin", "Editor", "Reader")
)

# Ingestion bookkeeping, not catalog metadata.
_SKIPPED_TIMESERIES_ASPECTS: FrozenSet[str] = frozenset(
    {"datahubIngestionCheckpoint", "datahubIngestionRunSummary"}
)

# Registry-derived on every instance, so references to them are never missing.
_ALWAYS_PRESENT_REF_TYPES: FrozenSet[str] = frozenset({"dataType", "entityType"})
# Referenced types whose presence on the source is checked after export, to
# add custom prerequisites or recognise bootstrapped ones.
_RESOLVED_REF_TYPES: FrozenSet[str] = frozenset(
    {*PREREQUISITE_ENTITY_TYPES, "ownershipType", "structuredProperty", "dataHubRole"}
)
# Referenced types added to the pack when the source defines them: the server
# rejects a record whose platform, lifecycle stage or structured property
# definition is missing.
_AUTO_INCLUDED_REF_TYPES: FrozenSet[str] = frozenset(
    {*PREREQUISITE_ENTITY_TYPES, "structuredProperty"}
)
# A reference timestamp this close to the export start usually comes from an
# aspect the server stamped at write time, so a load would barely shift.
_RECENT_REFERENCE_WINDOW_MS = 24 * 60 * 60 * 1000
# Stands in for the reference timestamp while locating its field. A fresh
# random string cannot already be in the payload, unlike any number.
_REFERENCE_MARK = f"datapack-reference-{uuid.uuid4()}"
_SYSTEM_ACTORS: FrozenSet[str] = frozenset(
    {
        "urn:li:corpuser:unknown",
        "urn:li:corpuser:datahub",
        "urn:li:corpuser:__datahub_system",
    }
)
# Audit stamps and attributions ({time, actor, source, ...}) say who or what
# made a change, not what the entity depends on.
_ACTOR_FIELDS: FrozenSet[str] = frozenset({"actor", "impersonator"})
_STAMP_FIELDS: FrozenSet[str] = frozenset({"time", "actor"})
_EMBEDDED_PLATFORM = re.compile(r"urn:li:dataPlatform:[^,()]+")

_PACK_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
# The loader's check_version_compatibility matches this prefix.
_LOADER_VERSION = re.compile(r"(\d+)\.(\d+)\.(\d+)")
_SOURCE_VERSION = re.compile(r"v?(\d+)\.(\d+)\.(\d+)")

_SCROLL_PAGE_SIZE = 500
_VERSION_HASH_LENGTH = 12

SKIP_SOFT_DELETED = "soft-deleted"
SKIP_UNMODELED_TYPE = "entity type this CLI does not model"
SKIP_NOT_FOUND = "not on the server (stale search hit)"
SKIP_BOOTSTRAPPED = "server-bootstrapped"
SKIP_DERIVED_SCHEMA_FIELD = "derived schemaField (recreated from its dataset)"


class ExportGraph(Protocol):
    """The subset of DataHubGraph the exporter uses."""

    def get_entity_aspect_specs(self) -> Optional[EntityAspectSpecs]: ...

    def scroll_entities(
        self,
        *,
        entity_names: Optional[List[str]] = None,
        count: Optional[int] = None,
        query: Optional[str] = None,
        scroll_id: Optional[str] = None,
        filter: Optional[RawSearchFilter] = None,
    ) -> ScrollResult: ...

    def get_entity_raw(
        self, entity_urn: str, aspects: Optional[List[str]] = None
    ) -> JsonDict: ...

    def get_timeseries_values_raw(
        self,
        entity_urn: str,
        aspect_name: str,
        filter: Mapping[str, object],
        limit: int = 10,
    ) -> List[JsonDict]: ...

    def exists(self, entity_urn: str) -> bool: ...


class ScrollStalledError(Exception):
    """The server returned a scroll id it had already returned."""


@dataclass
class SearchFilters:
    entity_types: List[str] = field(default_factory=list)
    platform: Optional[str] = None
    env: Optional[str] = None
    query: Optional[str] = None

    def is_empty(self) -> bool:
        return not (self.entity_types or self.platform or self.env or self.query)


@dataclass
class ExportOptions:
    search: SearchFilters = field(default_factory=SearchFilters)
    explicit_urns: List[str] = field(default_factory=list)
    urn_pattern: Optional[re.Pattern[str]] = None
    include_timeseries: bool = False
    timeseries_limit: int = 10
    # Export aspects this CLI's metadata model does not define. Off by default:
    # the sensitive-aspect denylist can only name aspects the CLI knows.
    include_unmodeled_aspects: bool = False
    # Entity types to load only on DataHub Cloud. Their records, and every
    # record that references one of them, go to CLOUD_FILE.
    cloud_entity_types: FrozenSet[str] = frozenset()
    # Aspects never exported (regular and timeseries), whatever other options say.
    exclude_aspects: FrozenSet[str] = frozenset()
    # Audit-stamp actor URN -> replacement, applied to every exported record.
    replace_actors: Mapping[str, str] = field(default_factory=dict)
    # Extra timestamp paths per aspect, written to the index as time_shift_paths.
    time_shift_paths: AspectPaths = field(default_factory=dict)


@dataclass
class ExportReport:
    """What the export did besides writing records.

    ``errors`` are failures that leave the pack incomplete; ``warnings`` are not.
    """

    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)
    dropped_aspects: Counter[str] = field(default_factory=Counter)
    pruned_memberships: int = 0
    skipped: Counter[str] = field(default_factory=Counter)
    auto_included: List[str] = field(default_factory=list)
    # Aspects the CLI does not model: name -> records left out (or exported,
    # with include_unmodeled_aspects).
    unmodeled_aspects: Counter[str] = field(default_factory=Counter)
    # Known aspects that carried fields the CLI does not model, kept as read.
    unmodeled_fields: Counter[str] = field(default_factory=Counter)
    # Aspects left out by --exclude-aspect: name -> records.
    excluded_aspects: Counter[str] = field(default_factory=Counter)
    # Timeseries aspects left out by --exclude-aspect: name -> entities.
    excluded_timeseries: Counter[str] = field(default_factory=Counter)
    # Records of known aspects this CLI's model cannot interpret (e.g. an enum
    # value only a newer server defines), exported as read: (urn, aspect).
    # They go to the Cloud-only file.
    uninterpretable: List[Tuple[str, str]] = field(default_factory=list)
    # The same records as objects, so that one timeseries value the model
    # cannot parse moves alone, not every value of its aspect. Matched by
    # identity: --replace-actor and group pruning edit records in place after
    # they are read, which would change a match by value.
    uninterpretable_records: List[JsonDict] = field(default_factory=list)
    # Audit stamps whose actor was replaced, per replaced actor.
    replaced_actors: Counter[str] = field(default_factory=Counter)


@dataclass
class PackFile:
    path: str
    records: List[JsonDict]
    wait_for_completion: bool = False
    requires_cloud: bool = False


@dataclass
class ExportResult:
    files: List[PackFile]
    entity_counts: Dict[str, int]
    reference_timestamp: Optional[int]
    missing_refs: Dict[str, Set[str]]
    report: ExportReport
    time_shift_paths: AspectPaths = field(default_factory=dict)


@dataclass
class WrittenPack:
    version: str
    registry_entry: JsonDict


@dataclass
class VersionRequirement:
    min_server_version: Optional[str] = None
    min_cloud_version: Optional[str] = None


class _SortKey(NamedTuple):
    rank: int
    entity_type: str
    depth: int
    urn: str
    aspect_name: str
    timestamp: int
    tiebreak: str


def validate_pack_name(name: str) -> None:
    """Raise ValueError unless name is usable as a registry key and directory."""
    if not _PACK_NAME.match(name):
        raise ValueError(
            "Pack name must start with a letter or digit and contain only "
            "letters, digits, '.', '_' or '-' (at most 100 characters)."
        )


def validate_min_version(version: str) -> None:
    """Raise ValueError unless the loader's version check can parse version."""
    if not _LOADER_VERSION.match(version):
        raise ValueError(
            f"'{version}' is not a version the loader can check; use MAJOR.MINOR.PATCH."
        )


def source_version_requirement(
    service_version: Optional[str], is_cloud: bool
) -> VersionRequirement:
    """Minimum version for a pack exported from this server.

    The loader compares ``min_cloud_version`` on DataHub Cloud and
    ``min_server_version`` on OSS, and only parses MAJOR.MINOR.PATCH, so a
    raw value such as ``v1.9.0rc1`` is normalized to ``1.9.0``.
    """
    match = _SOURCE_VERSION.match(service_version or "")
    if not match:
        return VersionRequirement()
    version = ".".join(match.groups())
    if is_cloud:
        return VersionRequirement(min_cloud_version=version)
    return VersionRequirement(min_server_version=version)


def read_urn_file(path: pathlib.Path) -> List[str]:
    """One URN per line; blank lines and lines starting with '#' are ignored."""
    urns: List[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("#"):
            urns.append(stripped)
    return urns


def is_excluded_by_default(entity_type: str) -> bool:
    return entity_type in EXCLUDED_BY_DEFAULT or entity_type.startswith(EXCLUDED_PREFIX)


def default_entity_types(specs: EntityAspectSpecs) -> List[str]:
    """The server's types a default export enumerates.

    Types this CLI has no model for (newer than the CLI, or DataHub Cloud
    only) are left out: their aspects cannot be read back into a pack.
    """
    return sorted(
        t
        for t in specs.entity_aspects
        if not is_excluded_by_default(t) and t in KEY_ASPECTS
    )


def unmodeled_entity_types(specs: EntityAspectSpecs) -> List[str]:
    """The server's types a default export leaves out because the CLI lacks them."""
    return sorted(
        t
        for t in specs.entity_aspects
        if not is_excluded_by_default(t) and t not in KEY_ASPECTS
    )


def resolve_entity_types(graph: ExportGraph, search: SearchFilters) -> List[str]:
    if search.entity_types:
        return list(search.entity_types)
    specs = graph.get_entity_aspect_specs()
    if specs is None:
        raise ValueError(
            "Could not read the server's entity registry; "
            "pass --entity-type or --urn explicitly."
        )
    return default_entity_types(specs)


def _scroll_pages(
    graph: ExportGraph,
    entity_type: str,
    query: Optional[str],
    search_filter: Optional[RawSearchFilter],
) -> Iterator[List[str]]:
    """URN pages of one type, until the server stops returning a scroll id.

    A page can be short or empty while more follow (the server filters hits
    after fetching them), so only a missing scroll id ends the scroll.
    """
    scroll_id: Optional[str] = None
    seen: Set[str] = set()
    while True:
        result = graph.scroll_entities(
            entity_names=[entity_type],
            count=_SCROLL_PAGE_SIZE,
            query=query,
            scroll_id=scroll_id,
            filter=search_filter,
        )
        yield list(result.entities)
        if not result.scroll_id:
            return
        if result.scroll_id in seen:
            raise ScrollStalledError(
                f"the server repeated a scroll id while scrolling {entity_type}"
            )
        seen.add(result.scroll_id)
        scroll_id = result.scroll_id


def enumerate_urns(
    graph: ExportGraph,
    options: ExportOptions,
    report: ExportReport,
    on_type: Optional[Callable[[str, int], None]] = None,
) -> List[str]:
    """URNs to export, sorted and de-duplicated.

    Search goes through the OpenAPI v3 scroll, one entity type at a time,
    because the GraphQL scroll only covers the server's default search types
    and cannot name some types (ownershipType) at all. The scroll applies the
    server's default search flags, so entities hidden from default search are
    not enumerated (see the docs).
    """
    pattern = options.urn_pattern
    if options.explicit_urns:
        return sorted(
            {
                u
                for u in options.explicit_urns
                if pattern is None or pattern.search(u) is not None
            }
        )

    search = options.search
    search_filter: Optional[RawSearchFilter] = None
    if search.platform or search.env:
        search_filter = generate_filter(
            platform=search.platform,
            platform_instance=None,
            env=search.env,
            container=None,
            status=None,
            extra_filters=None,
        )

    found: Set[str] = set()
    for entity_type in resolve_entity_types(graph, search):
        kept = 0
        try:
            for page in _scroll_pages(graph, entity_type, search.query, search_filter):
                for urn in page:
                    if pattern is None or pattern.search(urn) is not None:
                        found.add(urn)
                        kept += 1
        except Exception as e:
            logger.debug("Scroll failed for %s", entity_type, exc_info=True)
            report.errors.append(
                f"Could not enumerate all {entity_type} entities "
                f"({kept} found before the failure): {e}"
            )
        if on_type:
            on_type(entity_type, kept)
    return sorted(found)


def _key_aspect_name(entity_type: str) -> str:
    key_class = KEY_ASPECTS.get(entity_type)
    return key_class.ASPECT_NAME if key_class else f"{entity_type}Key"


@dataclass
class _RawAspect:
    """One aspect as the server returned it (Rest.li JSON), before any typing."""

    name: str
    value: JsonDict
    run_id: Optional[str]


def read_raw_aspects(graph: ExportGraph, urn: str) -> List[_RawAspect]:
    """The entity's non-timeseries aspects, including ones this CLI cannot model."""
    stored = graph.get_entity_raw(urn).get("aspects")
    aspects: List[_RawAspect] = []
    if not isinstance(stored, dict):
        return aspects
    for name, body in stored.items():
        if not isinstance(body, dict) or not isinstance(body.get("value"), dict):
            continue
        system_metadata = body.get("systemMetadata")
        run_id = (
            system_metadata.get("runId") if isinstance(system_metadata, dict) else None
        )
        aspects.append(_RawAspect(name=name, value=body["value"], run_id=run_id))
    return aspects


def _is_bootstrapped(aspects: Sequence[_RawAspect]) -> bool:
    return bool(aspects) and all(
        (a.run_id or "").startswith(_BOOTSTRAP_RUN_ID_PREFIX) for a in aspects
    )


def _with_unmodeled_fields(typed: object, raw: object) -> object:
    """typed, plus every field of raw that typed lacks, recursively.

    typed is what the CLI's model serializes, which is what packs have always
    contained; raw is what the server returned. Fields the model does not
    define exist only in raw and are copied over, so a richer server's
    content survives the export.
    """
    if isinstance(typed, dict) and isinstance(raw, dict):
        merged = {
            key: _with_unmodeled_fields(value, raw[key]) if key in raw else value
            for key, value in typed.items()
        }
        for key, value in raw.items():
            if key not in typed and value is not None:
                merged[key] = value
        return merged
    if isinstance(typed, list) and isinstance(raw, list) and len(typed) == len(raw):
        return [_with_unmodeled_fields(t, r) for t, r in zip(typed, raw, strict=True)]
    return typed


def _serialize(mcp: MetadataChangeProposalWrapper) -> JsonDict:
    obj = mcp.to_obj(simplified_structure=True)
    # The loader's trace verification rejects replayed run ids.
    obj.pop("systemMetadata", None)
    return obj


def _text(record: Mapping[str, object], key: str) -> str:
    """A string field of a record, or "" when it is missing or not a string."""
    value = record.get(key)
    return value if isinstance(value, str) else ""


def serialize_raw_aspect(
    urn: str,
    aspect_name: str,
    value: JsonDict,
    report: ExportReport,
    *,
    timeseries: bool = False,
) -> JsonDict:
    """A pack record for one aspect as read.

    Aspects the CLI models are written as its model serializes them (what
    packs have always contained), with any field the model lacks added back
    from the server's value. An aspect the CLI does not model is written as
    the server returned it; whether to export one is the caller's decision.
    """
    aspect_class = ASPECT_NAME_MAP.get(aspect_name)
    if aspect_class is None:
        return {
            "entityType": guess_entity_type(urn),
            "entityUrn": urn,
            "changeType": ChangeTypeClass.UPSERT,
            "aspectName": aspect_name,
            "aspect": {"json": pre_json_transform(value)},
        }
    try:
        # Timeseries values come back without the Rest.li union rewrite.
        typed = aspect_class.from_obj(
            value if timeseries else post_json_transform(value), tuples=False
        )
        record = _serialize(MetadataChangeProposalWrapper(entityUrn=urn, aspect=typed))
    except Exception:
        # A value this CLI's model cannot hold, such as an enum value only a
        # newer server defines. The record is exported as read and placed in
        # the Cloud-only file: the loader's pre-flight stops a base file that
        # holds a record it cannot parse, but sends one in a Cloud-only file.
        logger.debug("Exporting %s %s as read", urn, aspect_name, exc_info=True)
        report.uninterpretable.append((urn, aspect_name))
        as_read: JsonDict = {
            "entityType": guess_entity_type(urn),
            "entityUrn": urn,
            "changeType": ChangeTypeClass.UPSERT,
            "aspectName": aspect_name,
            "aspect": {"json": pre_json_transform(value)},
        }
        report.uninterpretable_records.append(as_read)
        return as_read
    modeled = _aspect_json(record)
    # The simplified serialization writes union arms with Rest.li names, as
    # the server does, so both sides compare in the same shape.
    merged = _with_unmodeled_fields(modeled, pre_json_transform(value))
    if merged != modeled:
        report.unmodeled_fields[aspect_name] += 1
        record["aspect"] = {"json": merged}
    return record


def _aspect_json(record: JsonDict) -> JsonDict:
    payload = aspect_payload(record)
    return payload if isinstance(payload, dict) else {}


@dataclass
class _EntityRead:
    records: List[JsonDict]
    skip_reason: Optional[str] = None


def read_entity(
    graph: ExportGraph,
    urn: str,
    report: ExportReport,
    *,
    explicit: bool,
    include_unmodeled_aspects: bool = False,
    exclude_aspects: FrozenSet[str] = frozenset(),
) -> _EntityRead:
    """Read one entity and serialize the aspects a pack may carry.

    Reads the server's raw JSON, so fields and aspects this CLI's model does
    not define are not lost. Drops systemMetadata, sensitive aspects (always),
    unmodeled aspects (unless include_unmodeled_aspects), and the
    server-derived key aspect unless the key is all the entity has. Entities
    whose read returns only a key are confirmed with ``exists``: for an
    unknown URN the server synthesizes the key aspect instead of returning
    nothing.
    """
    aspects = read_raw_aspects(graph, urn)
    for aspect in aspects:
        if aspect.name == StatusClass.ASPECT_NAME and aspect.value.get("removed"):
            return _EntityRead([], SKIP_SOFT_DELETED)

    entity_type = guess_entity_type(urn)
    modeled = entity_type in KEY_ASPECTS
    if not modeled and not include_unmodeled_aspects:
        # The type's own aspects are unmodeled and would be dropped, leaving
        # only shared ones (status, ownership).
        return _EntityRead([], SKIP_UNMODELED_TYPE)
    key_name = _key_aspect_name(entity_type)
    non_key = [a for a in aspects if a.name != key_name]
    if not non_key:
        # exists() needs the key class, which a type this CLI does not model
        # lacks, so its key-only read cannot be confirmed.
        if not modeled:
            return _EntityRead([], SKIP_UNMODELED_TYPE)
        if not graph.exists(urn):
            return _EntityRead([], SKIP_NOT_FOUND)
    if not explicit and _is_bootstrapped(aspects):
        return _EntityRead([], SKIP_BOOTSTRAPPED)
    if (
        not explicit
        and entity_type == "schemaField"
        and {a.name for a in non_key} <= _DERIVED_SCHEMA_FIELD_ASPECTS
    ):
        return _EntityRead([], SKIP_DERIVED_SCHEMA_FIELD)

    kept: List[_RawAspect] = []
    for aspect in non_key:
        if aspect.name in exclude_aspects:
            report.excluded_aspects[aspect.name] += 1
        elif aspect.name in SENSITIVE_ASPECTS:
            report.dropped_aspects[aspect.name] += 1
        elif aspect.name not in ASPECT_NAME_MAP:
            report.unmodeled_aspects[aspect.name] += 1
            if include_unmodeled_aspects:
                kept.append(aspect)
        else:
            kept.append(aspect)
    if not kept:
        key_aspects = [a for a in aspects if a.name == key_name]
        if key_name in exclude_aspects:
            report.excluded_aspects[key_name] += len(key_aspects)
        else:
            kept = key_aspects
    return _EntityRead(
        [serialize_raw_aspect(urn, a.name, a.value, report) for a in kept]
    )


def _prune_group_membership(
    records: List[JsonDict], exported: Set[str], report: ExportReport
) -> List[JsonDict]:
    result: List[JsonDict] = []
    for record in records:
        list_field = _MEMBERSHIP_LIST_FIELDS.get(_text(record, "aspectName"))
        payload = _aspect_json(record)
        groups = payload.get(list_field) if list_field else None
        if list_field is None or not isinstance(groups, list):
            result.append(record)
            continue
        kept = [g for g in groups if g in exported]
        report.pruned_memberships += len(groups) - len(kept)
        if kept or _text(record, "aspectName") == CorpGroupInfoClass.ASPECT_NAME:
            payload[list_field] = kept
            result.append(record)
    return result


def _timeseries_aspects_for(
    entity_type: str, specs: EntityAspectSpecs
) -> List[Type[_Aspect]]:
    classes: List[Type[_Aspect]] = []
    for name in sorted(specs.entity_aspects.get(entity_type, ())):
        aspect_class = ASPECT_NAME_MAP.get(name)
        if (
            aspect_class is not None
            and aspect_class.get_aspect_type() == "timeseries"
            and name not in _SKIPPED_TIMESERIES_ASPECTS
        ):
            classes.append(aspect_class)
    return classes


def fetch_timeseries(
    graph: ExportGraph,
    urn: str,
    specs: EntityAspectSpecs,
    limit: int,
    report: ExportReport,
    exclude_aspects: FrozenSet[str] = frozenset(),
) -> List[JsonDict]:
    """The latest ``limit`` values of each timeseries aspect the entity type has.

    Values are read raw, so fields this CLI does not model are kept. Only
    timeseries aspects the CLI models are read: the registry does not mark
    which unmodeled aspects are timeseries.
    """
    records: List[JsonDict] = []
    for aspect_class in _timeseries_aspects_for(guess_entity_type(urn), specs):
        if aspect_class.ASPECT_NAME in exclude_aspects:
            # Not read at all, so counted per entity rather than per value.
            report.excluded_timeseries[aspect_class.ASPECT_NAME] += 1
            continue
        try:
            values = graph.get_timeseries_values_raw(
                entity_urn=urn,
                aspect_name=aspect_class.ASPECT_NAME,
                filter={},
                limit=limit,
            )
            for value in values:
                records.append(
                    serialize_raw_aspect(
                        urn, aspect_class.ASPECT_NAME, value, report, timeseries=True
                    )
                )
        except Exception as e:
            logger.debug("Timeseries read failed for %s", urn, exc_info=True)
            report.errors.append(
                f"Could not read {aspect_class.ASPECT_NAME} for {urn}: {e}"
            )
    return records


def _parent_urn(record: JsonDict) -> Optional[str]:
    payload = _aspect_json(record)
    if record.get("aspectName") == GlossaryNodeInfoClass.ASPECT_NAME:
        parent = payload.get("parentNode")
    elif record.get("aspectName") == DomainPropertiesClass.ASPECT_NAME:
        parent = payload.get("parentDomain")
    else:
        return None
    return parent if isinstance(parent, str) else None


def _hierarchy_depths(records: Sequence[JsonDict]) -> Dict[str, int]:
    """Depth of each glossary node / domain below the exported roots."""
    parents: Dict[str, str] = {}
    for record in records:
        parent = _parent_urn(record)
        if parent:
            parents[_text(record, "entityUrn")] = parent

    depths: Dict[str, int] = {}
    for urn in parents:
        depth, current, seen = 0, urn, {urn}
        while current in parents and parents[current] not in seen:
            current = parents[current]
            seen.add(current)
            depth += 1
        depths[urn] = depth
    return depths


def order_records(
    records: Sequence[JsonDict],
    type_order: Sequence[str] = (),
    timeseries: bool = False,
) -> List[JsonDict]:
    """Deterministic order: type rank, parents before children, URN, aspect.

    Timeseries values are ordered oldest first; only they need a payload
    tiebreak, since an entity has one value per non-timeseries aspect.
    """
    depths = _hierarchy_depths(records)
    # Entity types match case-insensitively, as GMS resolves them, so a
    # corpUser record keeps the rank given to corpuser. Unlisted types rank
    # by the full order's length, which stays after every listed index even
    # when two spellings of one type collapse into one key.
    type_rank: Dict[str, int] = {}
    for i, t in enumerate(type_order):
        type_rank.setdefault(t.lower(), i)

    def key(record: JsonDict) -> _SortKey:
        entity_type = _text(record, "entityType")
        urn = _text(record, "entityUrn")
        payload = _aspect_json(record) if timeseries else {}
        timestamp = payload.get("timestampMillis")
        return _SortKey(
            rank=type_rank.get(entity_type.lower(), len(type_order)),
            entity_type=entity_type,
            depth=depths.get(urn, 0),
            urn=urn,
            aspect_name=_text(record, "aspectName"),
            timestamp=timestamp if isinstance(timestamp, int) else 0,
            tiebreak=json.dumps(payload, sort_keys=True) if timeseries else "",
        )

    return sorted(records, key=key)


def derive_reference_timestamp(
    records: Iterable[JsonDict], aspect_paths: Optional[AspectPaths] = None
) -> Optional[int]:
    """Newest timestamp the loader's time shifter would move, if any."""
    newest = max(
        (
            ts
            for r in records
            for ts in iter_shifted_timestamps(r, aspect_paths=aspect_paths)
        ),
        default=0,
    )
    return newest or None


def _value_path(obj: object, value: str, prefix: str = "") -> Optional[str]:
    """Dotted path of the first string equal to value.

    List levels are skipped, as in --time-shift-path.
    """
    if isinstance(obj, dict):
        for key, child in obj.items():
            path = f"{prefix}.{key}" if prefix else key
            if child == value:
                return path
            found = _value_path(child, value, path)
            if found is not None:
                return found
    elif isinstance(obj, list):
        for item in obj:
            found = _value_path(item, value, prefix)
            if found is not None:
                return found
    return None


def _warn_if_recent_reference(
    records: Sequence[JsonDict],
    reference_timestamp: Optional[int],
    export_started_ms: int,
    aspect_paths: AspectPaths,
    report: ExportReport,
) -> None:
    # A reference in the future is worse than a recent one: a load before that
    # time gets a negative delta and moves the whole pack into the past.
    if (
        reference_timestamp is None
        or reference_timestamp < export_started_ms - _RECENT_REFERENCE_WINDOW_MS
    ):
        return
    record = next(
        (
            r
            for r in records
            if reference_timestamp
            in iter_shifted_timestamps(r, aspect_paths=aspect_paths)
        ),
        None,
    )
    if record is None:
        return
    # Mark only the fields the time shift moves, so an equal number elsewhere
    # in the payload (a count, an id) is not named instead.
    marked = map_shifted_timestamps(
        record,
        lambda v: _REFERENCE_MARK if v == reference_timestamp else v,
        aspect_paths=aspect_paths,
    )
    field_path = (
        _value_path(aspect_payload(marked), _REFERENCE_MARK)
        if isinstance(marked, dict)
        else None
    )
    where = (
        f"{field_path or 'a field'} of {record.get('aspectName')} on "
        f"{record.get('entityUrn')}"
    )
    if reference_timestamp > export_started_ms + _RECENT_REFERENCE_WINDOW_MS:
        report.warnings.append(
            f"The newest timestamp in the data ({where}) is more than 24 hours "
            "after the export, so a time-shifted load before that time will move "
            "the pack into the past. Check the source's clock or that field, or "
            "load with --reference-timestamp."
        )
        return
    report.warnings.append(
        f"The newest timestamp in the data ({where}) is within 24 hours of the "
        "export, so a time-shifted load soon after the export moves timestamps "
        "by less than a day (into the past if that timestamp is still ahead). "
        "If the server stamped it at write time, load with --reference-timestamp "
        "or re-export with --exclude-aspect for that aspect."
    )


def _collect_refs(obj: object) -> Iterator[str]:
    if isinstance(obj, str):
        if obj.startswith("urn:li:"):
            yield obj
    elif isinstance(obj, dict):
        if obj.keys() >= _STAMP_FIELDS:
            return
        for k, v in obj.items():
            if k not in _ACTOR_FIELDS:
                yield from _collect_refs(v)
    elif isinstance(obj, list):
        for item in obj:
            yield from _collect_refs(item)


def _record_refs(record: JsonDict) -> Iterator[str]:
    """URNs a record depends on.

    browsePathsV2 is skipped: it repeats the container ancestry that the
    ``container`` aspect already references one level at a time.
    """
    if record.get("aspectName") == BrowsePathsV2Class.ASPECT_NAME:
        return
    yield from _collect_refs(_aspect_json(record))
    yield from _EMBEDDED_PLATFORM.findall(_text(record, "entityUrn"))


def find_missing_refs(
    records: Sequence[JsonDict], present: Set[str]
) -> Dict[str, Set[str]]:
    """URNs referenced by records but neither exported nor known to be present."""
    exported = {_text(r, "entityUrn") for r in records}
    missing: Dict[str, Set[str]] = {}
    for record in records:
        source = _text(record, "entityUrn")
        for ref in _record_refs(record):
            if _safe_entity_type(ref) == SchemaFieldUrn.ENTITY_TYPE:
                # A field exists only while its dataset does, so the dataset is
                # what must be exported or present, even if the field is.
                try:
                    ref = SchemaFieldUrn.from_string(ref).parent
                except InvalidUrnError:
                    continue
            if (
                ref in exported
                or ref in present
                or ref == source
                or ref in _SYSTEM_ACTORS
            ):
                continue
            try:
                ref_type = guess_entity_type(ref)
            except Exception:
                continue
            if ref_type in _ALWAYS_PRESENT_REF_TYPES:
                continue
            missing.setdefault(ref, set()).add(source)
    return missing


@dataclass
class _Prerequisites:
    records: List[JsonDict]
    # Referenced URNs needing no export: bootstrapped on every instance, or
    # (for platforms) not defined on the source either.
    present: Set[str]


def _resolve_referenced(
    graph: ExportGraph,
    records: Sequence[JsonDict],
    report: ExportReport,
    *,
    include_unmodeled_aspects: bool,
    exclude_aspects: FrozenSet[str],
    resolved: FrozenSet[str] = frozenset(),
) -> _Prerequisites:
    """Add referenced custom platforms, lifecycle stages and structured properties.

    The server bootstraps the standard ones; a custom one must exist on the
    target before anything that references it is validated. They are read
    with the export's aspect options, like the entities that reference them.
    URNs in ``resolved`` were looked up by an earlier pass and are not read
    again.
    """
    exported = {_text(r, "entityUrn") for r in records}
    candidates = sorted(
        {
            ref
            for r in records
            for ref in _record_refs(r)
            if ref not in exported
            and ref not in resolved
            and _safe_entity_type(ref) in _RESOLVED_REF_TYPES
        }
    )
    added: List[JsonDict] = []
    present: Set[str] = set()
    for urn in candidates:
        if urn in _BUILT_IN_ROLES:
            present.add(urn)
            continue
        entity_type = guess_entity_type(urn)
        try:
            aspects = read_raw_aspects(graph, urn)
            key_name = _key_aspect_name(entity_type)
            on_source = any(a.name != key_name for a in aspects) or graph.exists(urn)
            if not on_source:
                # A dataset's platform needs no entity to load or display.
                if entity_type == "dataPlatform":
                    present.add(urn)
                continue
            if _is_bootstrapped(aspects):
                present.add(urn)
                continue
            if entity_type not in _AUTO_INCLUDED_REF_TYPES:
                continue
            entity = read_entity(
                graph,
                urn,
                report,
                explicit=True,
                include_unmodeled_aspects=include_unmodeled_aspects,
                exclude_aspects=exclude_aspects,
            )
        except Exception as e:
            logger.debug("Could not resolve %s", urn, exc_info=True)
            report.errors.append(f"Could not read referenced {urn}: {e}")
            continue
        if entity.records:
            added.extend(entity.records)
            report.auto_included.append(urn)
    return _Prerequisites(records=added, present=present)


def _resolve_all_referenced(
    graph: ExportGraph,
    records: Sequence[JsonDict],
    report: ExportReport,
    options: ExportOptions,
) -> _Prerequisites:
    """The prerequisites of records, and those of the prerequisites themselves.

    An auto-included structured property can name custom platforms in
    allowedPlatforms that nothing else references; GMS checks they exist.
    Platforms and stages reference nothing further, so one more pass is enough.
    """
    first = _resolve_referenced(
        graph,
        records,
        report,
        include_unmodeled_aspects=options.include_unmodeled_aspects,
        exclude_aspects=options.exclude_aspects,
    )
    if not first.records:
        return first
    with_first = [*records, *first.records]
    second = _resolve_referenced(
        graph,
        with_first,
        report,
        include_unmodeled_aspects=options.include_unmodeled_aspects,
        exclude_aspects=options.exclude_aspects,
        resolved=frozenset(first.present | {_text(r, "entityUrn") for r in with_first}),
    )
    return _Prerequisites(
        records=first.records + second.records,
        present=first.present | second.present,
    )


def _safe_entity_type(urn: str) -> Optional[str]:
    try:
        return guess_entity_type(urn)
    except Exception:
        return None


def export_entities(
    graph: ExportGraph,
    urns: Sequence[str],
    options: ExportOptions,
    report: ExportReport,
    on_entity: Optional[Callable[[str], None]] = None,
) -> ExportResult:
    export_started_ms = int(time.time() * 1000)
    specs: Optional[EntityAspectSpecs] = None
    if options.include_timeseries:
        specs = graph.get_entity_aspect_specs()
        if specs is None:
            report.errors.append(
                "Could not read the server's entity registry, so no timeseries "
                "aspects were exported."
            )

    explicit = set(options.explicit_urns)
    entity_records: List[JsonDict] = []
    timeseries: List[JsonDict] = []
    for urn in urns:
        if on_entity:
            on_entity(urn)
        is_explicit = urn in explicit
        try:
            entity = read_entity(
                graph,
                urn,
                report,
                explicit=is_explicit,
                include_unmodeled_aspects=options.include_unmodeled_aspects,
                exclude_aspects=options.exclude_aspects,
            )
        except Exception as e:
            logger.debug("Export failed for %s", urn, exc_info=True)
            report.errors.append(f"Could not export {urn}: {e}")
            continue
        if entity.skip_reason:
            report.skipped[entity.skip_reason] += 1
            if is_explicit:
                report.warnings.append(f"Skipping {urn}: {entity.skip_reason}")
            continue
        entity_records.extend(entity.records)
        if specs is not None:
            timeseries.extend(
                fetch_timeseries(
                    graph,
                    urn,
                    specs,
                    options.timeseries_limit,
                    report,
                    exclude_aspects=options.exclude_aspects,
                )
            )

    prerequisites = _resolve_all_referenced(graph, entity_records, report, options)
    entity_records.extend(prerequisites.records)
    if options.replace_actors:
        for record in entity_records + timeseries:
            _replace_actors(aspect_payload(record), options.replace_actors, report)
    exported = {_text(r, "entityUrn") for r in entity_records}
    entity_records = _prune_group_membership(entity_records, exported, report)

    by_file: Dict[str, List[JsonDict]] = {
        PREREQUISITES_FILE: [],
        DEFINITIONS_FILE: [],
        DATA_FILE: [],
    }
    entity_counts: Counter[str] = Counter()
    seen: Set[str] = set()
    for record in entity_records:
        entity_type = _text(record, "entityType")
        urn = _text(record, "entityUrn")
        if urn not in seen:
            seen.add(urn)
            entity_counts[entity_type] += 1
        if entity_type in PREREQUISITE_ENTITY_TYPES:
            by_file[PREREQUISITES_FILE].append(record)
        elif entity_type in DEFINITION_ENTITY_TYPES:
            by_file[DEFINITIONS_FILE].append(record)
        else:
            by_file[DATA_FILE].append(record)

    files: List[PackFile] = []
    if by_file[PREREQUISITES_FILE]:
        files.append(
            PackFile(
                path=PREREQUISITES_FILE,
                records=order_records(
                    by_file[PREREQUISITES_FILE], PREREQUISITE_ENTITY_TYPES
                ),
                wait_for_completion=True,
            )
        )
    if by_file[DEFINITIONS_FILE]:
        files.append(
            PackFile(
                path=DEFINITIONS_FILE,
                records=order_records(
                    by_file[DEFINITIONS_FILE], DEFINITION_ENTITY_TYPES
                ),
                wait_for_completion=True,
            )
        )
    if by_file[DATA_FILE]:
        files.append(
            PackFile(
                path=DATA_FILE,
                records=order_records(by_file[DATA_FILE], REFERENCE_ENTITY_TYPES),
            )
        )
    if timeseries:
        files.append(
            PackFile(
                path=TIMESERIES_FILE,
                records=order_records(timeseries, timeseries=True),
            )
        )

    if options.cloud_entity_types or report.uninterpretable:
        files = _split_cloud_records(
            files,
            options.cloud_entity_types,
            uninterpretable=frozenset(id(r) for r in report.uninterpretable_records),
        )

    all_records = [r for f in files for r in f.records]
    reference_timestamp = derive_reference_timestamp(
        all_records, options.time_shift_paths
    )
    _warn_if_recent_reference(
        all_records,
        reference_timestamp,
        export_started_ms,
        options.time_shift_paths,
        report,
    )
    return ExportResult(
        files=files,
        entity_counts=dict(sorted(entity_counts.items())),
        reference_timestamp=reference_timestamp,
        missing_refs=find_missing_refs(all_records, prerequisites.present),
        report=report,
        time_shift_paths=options.time_shift_paths,
    )


def _replace_actors(
    obj: object, replacements: Mapping[str, str], report: ExportReport
) -> None:
    """Replace audit-stamp actors ({time, actor, impersonator}) in place."""
    if isinstance(obj, list):
        for item in obj:
            _replace_actors(item, replacements, report)
        return
    if not isinstance(obj, dict):
        return
    if "time" in obj:
        for field_name in _ACTOR_FIELDS:
            actor = obj.get(field_name)
            if isinstance(actor, str) and actor in replacements:
                obj[field_name] = replacements[actor]
                report.replaced_actors[actor] += 1
    for value in obj.values():
        _replace_actors(value, replacements, report)


def needs_cloud(record: JsonDict, cloud_entity_types: FrozenSet[str]) -> bool:
    """Whether a record is of, or references, an entity type marked Cloud-only.

    A reference counts because GMS rejects an aspect whose URN field names an
    entity type it does not register, together with the request it came in.
    That includes an entity type's own entity, such as the
    urn:li:entityType:datahub.<type> a structured property lists.
    """
    # GMS matches entity types case-insensitively (urn:li:corpUser:x is a
    # corpuser), so compare in lower case.
    cloud_types = {t.lower() for t in cloud_entity_types}
    if _text(record, "entityType").lower() in cloud_types:
        return True
    # Every URN string counts, as in the loader's pre-flight check, and so
    # does a platform embedded in the record's own URN.
    refs = [
        *collect_urn_refs(aspect_payload(record)),
        *_EMBEDDED_PLATFORM.findall(_text(record, "entityUrn")),
    ]
    return any(
        entity_type.lower() in cloud_types
        for ref in refs
        for entity_type in reference_entity_types(ref)
    )


def _cloud_only_records(
    records: Sequence[JsonDict],
    cloud_entity_types: FrozenSet[str],
    uninterpretable: AbstractSet[int],
) -> Set[int]:
    """ids of the records that must load only on DataHub Cloud.

    Besides the records needs_cloud picks and those the CLI cannot interpret,
    a record that references an entity all of whose records are Cloud-only is
    Cloud-only too: on open source that entity would not exist. This repeats
    until nothing more moves.

    A prerequisite or definition entity moves whole once any of its records
    moves. Left behind, its other records (a property's settings or status)
    would keep it in the base pack, and with it the assignments that open
    source rejects without the definition.
    """
    refs = {id(r): frozenset(collect_urn_refs(aspect_payload(r))) for r in records}
    ids_by_urn: Dict[str, List[int]] = defaultdict(list)
    for r in records:
        ids_by_urn[_text(r, "entityUrn")].append(id(r))
    whole_entities = {
        _text(r, "entityUrn")
        for r in records
        if _text(r, "entityType") in _MOVES_WHOLE_ENTITY_TYPES
    }
    moved = {
        id(r)
        for r in records
        if needs_cloud(r, cloud_entity_types) or id(r) in uninterpretable
    }
    while True:
        for urn in whole_entities:
            if not moved.isdisjoint(ids_by_urn[urn]):
                moved.update(ids_by_urn[urn])
        base_urns = {_text(r, "entityUrn") for r in records if id(r) not in moved}
        cloud_urns = {
            _text(r, "entityUrn") for r in records if id(r) in moved
        } - base_urns
        newly_moved = {
            id(r)
            for r in records
            if id(r) not in moved and not refs[id(r)].isdisjoint(cloud_urns)
        }
        if not newly_moved:
            return moved
        moved |= newly_moved


def _split_cloud_records(
    files: Sequence[PackFile],
    cloud_entity_types: FrozenSet[str],
    *,
    uninterpretable: AbstractSet[int],
) -> List[PackFile]:
    """Move Cloud-only records out of the base files into waited Cloud files.

    The Cloud files load after every base file, so what they reference from
    the base pack exists by then.
    """
    moved = _cloud_only_records(
        [r for f in files for r in f.records], cloud_entity_types, uninterpretable
    )
    base: List[PackFile] = []
    cloud: List[JsonDict] = []
    cloud_timeseries: List[JsonDict] = []
    for pack_file in files:
        kept = [r for r in pack_file.records if id(r) not in moved]
        moved_here = [r for r in pack_file.records if id(r) in moved]
        if pack_file.path == TIMESERIES_FILE:
            cloud_timeseries.extend(moved_here)
        else:
            cloud.extend(moved_here)
        if kept:
            base.append(
                PackFile(
                    path=pack_file.path,
                    records=kept,
                    wait_for_completion=pack_file.wait_for_completion,
                )
            )
    return base + _cloud_files(cloud, cloud_timeseries, cloud_entity_types)


def _cloud_files(
    records: Sequence[JsonDict],
    timeseries: Sequence[JsonDict],
    cloud_entity_types: FrozenSet[str],
) -> List[PackFile]:
    """Cloud-only records as waited files, in the base pack's load tiers.

    One async file does not order its writes, so a definition and an
    assignment of it in the same file can reach the server in either order;
    each tier gets its own waited file, listed in load order. The Cloud-only
    entity types come first in the last file.
    """
    by_file: Dict[str, List[JsonDict]] = {
        CLOUD_PREREQUISITES_FILE: [],
        CLOUD_DEFINITIONS_FILE: [],
        CLOUD_FILE: [],
    }
    for record in records:
        entity_type = _text(record, "entityType")
        if entity_type in PREREQUISITE_ENTITY_TYPES:
            by_file[CLOUD_PREREQUISITES_FILE].append(record)
        elif entity_type in DEFINITION_ENTITY_TYPES:
            by_file[CLOUD_DEFINITIONS_FILE].append(record)
        else:
            by_file[CLOUD_FILE].append(record)
    type_orders: Dict[str, Sequence[str]] = {
        CLOUD_PREREQUISITES_FILE: PREREQUISITE_ENTITY_TYPES,
        CLOUD_DEFINITIONS_FILE: DEFINITION_ENTITY_TYPES,
        CLOUD_FILE: (*sorted(cloud_entity_types), *REFERENCE_ENTITY_TYPES),
    }
    files: List[PackFile] = []
    for path, tier in by_file.items():
        ordered = order_records(tier, type_orders[path])
        if path == CLOUD_FILE:
            ordered += order_records(timeseries, timeseries=True)
        if ordered:
            files.append(
                PackFile(
                    path=path,
                    records=ordered,
                    wait_for_completion=True,
                    requires_cloud=True,
                )
            )
    return files


def build_pack(graph: ExportGraph, options: ExportOptions) -> ExportResult:
    report = ExportReport()
    urns = enumerate_urns(graph, options, report)
    return export_entities(graph, urns, options, report)


def build_index(
    files: Sequence[PackFile],
    version: str,
    reference_timestamp: int,
    partial: bool = False,
    time_shift_paths: Optional[AspectPaths] = None,
) -> JsonDict:
    def entry(f: PackFile) -> Dict[str, object]:
        if f.wait_for_completion:
            return {"path": f.path, "wait_for_completion": True}
        return {"path": f.path}

    index: JsonDict = {
        "version": version,
        "reference_timestamp": reference_timestamp,
        "files": [entry(f) for f in files if not f.requires_cloud],
    }
    # A separate list, so CLIs that predate it load only the base files.
    cloud = [entry(f) for f in files if f.requires_cloud]
    if cloud:
        index[CLOUD_FILES_FIELD] = cloud
    if time_shift_paths:
        # Read by CLIs that know it; older CLIs ignore unknown index keys.
        index[TIME_SHIFT_PATHS_FIELD] = {
            aspect: sorted(paths) for aspect, paths in sorted(time_shift_paths.items())
        }
    if partial:
        index[PARTIAL_FIELD] = True
    return index


def check_output_dir(out_dir: pathlib.Path, force: bool) -> List[str]:
    """Refuse a non-empty output directory unless force.

    Returns the entries that are not this command's files; they stay in place
    and would be uploaded with the pack.
    """
    if not out_dir.exists():
        return []
    if not out_dir.is_dir():
        raise ValueError(f"{out_dir} exists and is not a directory.")
    entries = sorted(p.name for p in out_dir.iterdir())
    if entries and not force:
        raise ValueError(
            f"{out_dir} is not empty. Choose an empty directory, or pass --force "
            "to replace this command's files in it."
        )
    return [e for e in entries if e not in PACK_FILE_NAMES]


def _size_hint(total_bytes: int) -> str:
    if total_bytes < 1024 * 1024:
        return f"~{max(1, round(total_bytes / 1024))} KB"
    return f"~{total_bytes / (1024 * 1024):.1f} MB"


def write_pack(
    result: ExportResult,
    out_dir: pathlib.Path,
    *,
    name: str,
    pack_version: Optional[str],
    reference_timestamp: int,
    description: Optional[str],
    tags: List[str],
    versions: VersionRequirement,
    partial: bool = False,
) -> WrittenPack:
    """Write the data files, index.json and registry-entry.json.

    Removes this command's files left from an earlier export. Without
    ``pack_version`` the version is a hash of the data files, so the loader's
    cache picks up a re-export.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    for file_name in PACK_FILE_NAMES:
        (out_dir / file_name).unlink(missing_ok=True)

    content_hash = hashlib.sha256()
    total_bytes = 0
    for pack_file in result.files:
        path = out_dir / pack_file.path
        write_metadata_file(path, pack_file.records)
        data = path.read_bytes()
        content_hash.update(pack_file.path.encode() + b"\0" + data)
        total_bytes += len(data)

    if partial:
        # The loader's cache keys on the version, so a partial export and a
        # complete one of the same data must not share it.
        content_hash.update(f"{PARTIAL_FIELD}\0".encode())
    version = pack_version or content_hash.hexdigest()[:_VERSION_HASH_LENGTH]
    index = build_index(
        result.files, version, reference_timestamp, partial, result.time_shift_paths
    )
    (out_dir / INDEX_FILE).write_text(json.dumps(index, indent=2) + "\n")

    # An index pack carries no sha256: the registry checksum would cover only
    # index.json, not the data files it lists.
    registry_entry: JsonDict = {
        "name": name,
        "description": description or f"Data pack '{name}' exported from DataHub",
        "url": URL_PLACEHOLDER,
        "size_hint": _size_hint(total_bytes),
        "tags": tags,
        "trust": "community",
        "reference_timestamp": reference_timestamp,
        "pack_format_version": "1",
    }
    if versions.min_server_version:
        registry_entry["min_server_version"] = versions.min_server_version
    if versions.min_cloud_version:
        registry_entry["min_cloud_version"] = versions.min_cloud_version
    (out_dir / REGISTRY_ENTRY_FILE).write_text(
        json.dumps(registry_entry, indent=2) + "\n"
    )
    return WrittenPack(version=version, registry_entry=registry_entry)
