import contextlib
import glob
import json
import logging
import os
import pathlib
import re
import tempfile
import traceback
from dataclasses import dataclass, field
from functools import partial
from typing import Dict, Generator, Iterable, List, Optional, Set, Tuple, Type, Union
from urllib.parse import quote, urlparse, urlsplit, urlunsplit

import jsonschema
import requests
import yaml
from pydantic import BaseModel, ValidationError

from datahub.configuration.common import ConfigurationError, GraphError
from datahub.configuration.git import GitInfo
from datahub.emitter.mce_builder import make_schema_field_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_patch_builder import MetadataPatchProposal
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    MetadataWorkUnitProcessor,
    SourceCapability,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.graph.openapi import RelationshipDirection
from datahub.ingestion.source.aws.s3_util import is_s3_uri
from datahub.ingestion.source.common.object_store_files import (
    FileSizeExceededError,
    expand_object_store_glob,
    has_glob_characters,
    is_http_uri,
    read_file_as_bytes,
)
from datahub.ingestion.source.gcs.gcs_utils import is_gcs_uri
from datahub.ingestion.source.odcs.odcs_caller_state import (
    ODCSCallerRunResult,
    ODCSCallerState,
)
from datahub.ingestion.source.odcs.odcs_config import (
    LOWERCASE_BY_DEFAULT_PLATFORMS,
    ODCS_PLATFORM,
    DataContractUrnMode,
    ODCSSourceConfig,
)
from datahub.ingestion.source.odcs.odcs_constants import (
    LIFECYCLE_STAGE_ARCHIVED,
    ODCS_ACTOR,
    VARIABLE_MARKER,
)
from datahub.ingestion.source.odcs.odcs_mapper import (
    PhysicalBinding,
    RefusalKind,
    contract_lifecycle_stage,
    contract_urn_part,
    dataset_ai_context,
    dataset_deprecation,
    dataset_description,
    duplicate_latency_slas,
    field_description_with_synonyms,
    has_object_placeholder,
    has_object_reference,
    is_contract_active,
    is_contract_deprecated_or_retired,
    is_contract_retired,
    is_odcs_deprecation,
    iter_schema_rules,
    measures_with_terms,
    odcs_data_contract_id_urn,
    odcs_data_contract_urn,
    odcs_to_assertion_mcps,
    odcs_to_data_contract_mcps,
    odcs_to_data_product_output_port_mcps,
    odcs_to_data_product_urn,
    odcs_to_domain_urn,
    odcs_to_logical_dataset_mcps,
    odcs_to_logical_dataset_name,
    odcs_to_logical_parent_mcp,
    odcs_to_physical_bindings,
    odcs_to_schema_assertion_mcps,
    odcs_to_sla_freshness_assertion_mcps,
    physical_column_paths,
    physical_field_term_urns,
    physical_urn_overrides_for,
    redact_url_credentials,
    retention_term_urn,
    schema_entry_key,
    substitute_object_placeholder,
    unconvertible_latency_slas,
    unlinked_support_channels,
    unmapped_classifications,
    unmapped_owner_roles,
    unmapped_retention_slas,
    unmapped_sla_properties,
    unplaced_sla_entries,
    unresolved_term_references,
    unstorable_authoritative_definition_urls,
    urn_encoded_length,
)
from datahub.ingestion.source.odcs.odcs_models import (
    KNOWN_UNMAPPED_AUTHDEF_FIELDS,
    KNOWN_UNMAPPED_CONTRACT_FIELDS,
    KNOWN_UNMAPPED_ENTRY_FIELDS,
    KNOWN_UNMAPPED_PROPERTY_FIELDS,
    KNOWN_UNMAPPED_QUALITY_FIELDS,
    KNOWN_UNMAPPED_SCHEMA_FIELDS,
    KNOWN_UNMAPPED_SERVER_FIELDS,
    KNOWN_UNMAPPED_SLA_FIELDS,
    KNOWN_UNMAPPED_SUPPORT_FIELDS,
    KNOWN_UNMAPPED_TEAM_FIELDS,
    KNOWN_UNMAPPED_TEAM_MEMBER_FIELDS,
    LENIENT_FIELDS_BY_MODEL,
    READ_BUT_UNMAPPED_CONTRACT_FIELDS,
    READ_BUT_UNMAPPED_PROPERTY_FIELDS,
    READ_BUT_UNMAPPED_QUALITY_FIELDS,
    READ_BUT_UNMAPPED_SCHEMA_FIELDS,
    READ_BUT_UNMAPPED_SERVER_FIELDS,
    READ_BUT_UNMAPPED_TEAM_MEMBER_FIELDS,
    ODCSAuthoritativeDefinition,
    ODCSContext,
    ODCSContextConstraint,
    ODCSContract,
    ODCSEnumValue,
    ODCSProperty,
    ODCSQualityRule,
    ODCSSchemaObject,
    ODCSServer,
    ODCSSlaProperty,
    ODCSSupportItem,
    ODCSTeam,
    ODCSTeamMember,
    ODCSVerifiedStatement,
)
from datahub.ingestion.source.odcs.odcs_term_state import (
    ODCSTermStateHandler,
    TermTarget,
)
from datahub.ingestion.source.state.entity_removal_state import GenericCheckpointState
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalHandler,
    StaleEntityRemovalSourceReport,
    auto_stale_entity_removal,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionSourceBase,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.metadata.schema_classes import (
    AiContextClass,
    AssertionInfoClass,
    DataContractPropertiesClass,
    DataProductPropertiesClass,
    DatasetKeyClass,
    DatasetPropertiesClass,
    DeprecationClass,
    DocumentationAssociationClass,
    DocumentationClass,
    DomainPropertiesClass,
    DomainsClass,
    GlossaryTermKeyClass,
    LogicalParentClass,
    MetadataAttributionClass,
    OwnershipClass,
    SchemaMetadataClass,
    StatusClass,
)
from datahub.metadata.urns import (
    DataContractUrn,
    DataPlatformUrn,
    DataProductUrn,
    DatasetUrn,
    DomainUrn,
    SchemaFieldUrn,
)
from datahub.specific.aspect_helpers.documentation import HasDocumentationPatch
from datahub.specific.aspect_helpers.terms import HasTermsPatch
from datahub.utilities.lossy_collections import LossyList
from datahub.utilities.urns.error import InvalidUrnError
from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path
from datahub.utilities.urns.urn import guess_entity_type

try:
    from botocore.exceptions import ClientError as _BotocoreClientError
except ImportError:  # botocore comes with the odcs extra (aws_common).
    _BotocoreClientError = None  # type: ignore[assignment,misc]

logger = logging.getLogger(__name__)

_SCHEMA_DIR = pathlib.Path(__file__).parent / "odcs_schema"
_VERSION_TO_SCHEMA = {
    "3.0.0": "odcs-v3.0.2.json",
    "3.0.1": "odcs-v3.0.2.json",
    "3.0.2": "odcs-v3.0.2.json",
    "3.1.0": "odcs-v3.1.0.json",
    "3.2.0": "odcs-v3.2.0.json",
}
# v3.2 is an additive superset, so contracts without an exact validator match
# validate against the widest schema.
_DEFAULT_VERSION = "3.2.0"

_MODEL_FIELDS_CACHE: Dict[type, Set[str]] = {}


def _is_remote_uri(raw: str) -> bool:
    return is_s3_uri(raw) or is_gcs_uri(raw) or is_http_uri(raw)


def _without_userinfo(url: str) -> str:
    """A URL without the credentials before its host; its query and fragment
    are kept. Non-URL values pass through."""
    parts = urlsplit(url)
    if not parts.scheme or "@" not in parts.netloc:
        return url
    return urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))


def _public_url(url: str) -> str:
    """A URL safe to store and show: without userinfo, query or fragment, where
    tokens and presigned signatures live. Non-URL values pass through."""
    parts = urlsplit(url)
    if not parts.scheme or not parts.netloc:
        return url
    host = parts.netloc.rpartition("@")[2]
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


def _has_ambiguous_userinfo(url: str) -> bool:
    """A `?` or `#` before an `@`, ahead of the first `/`. A raw `?` or `#` in
    a password does that, and a parser then ends the host inside the password,
    so the host and the credentials can't be told apart."""
    authority = url.partition("://")[2].partition("/")[0]
    before_at = authority.rpartition("@")[0]
    return "?" in before_at or "#" in before_at


def _git_url_may_hide_credentials(url: str) -> bool:
    """For a git repo URL or url_template, which hold no `@` in their path: a
    raw `/` in a password also moves the rest of it into the path."""
    return _has_ambiguous_userinfo(url) or "@" in urlsplit(url).path


# Stands in for what a reported URL can't show.
_REDACTED = "<redacted>"


def _masked_url(url: str) -> str:
    """A URL for reports: everything before its last `@` masked, and nothing
    after the host and path, where tokens live. With a `?` or `#` before that
    `@`, it may sit in the query or fragment rather than the userinfo, so
    nothing after the scheme is shown."""
    scheme, sep, rest = url.partition("://")
    if not sep:
        return url
    before, _, after = rest.rpartition("@")
    if "?" in before or "#" in before:
        return f"{scheme}://{_REDACTED}"
    match = re.match(r"[\w.~%/:-]*", after)
    return f"{scheme}://{_REDACTED}@{match.group() if match else ''}"


def _reportable_url(url: str) -> str:
    """A URL for reports and `files_skipped`: without credentials or query.
    With any `@` it is masked up to the last one, since a raw `/` or `@` in a
    password moves part of it past where a parser ends the userinfo."""
    scheme, _, rest = url.partition("://")
    if "@" in rest:
        return _masked_url(url)
    try:
        return _public_url(url)
    except ValueError:
        # Unparseable, e.g. an unclosed IPv6 bracket: where its host ends
        # can't be told, so nothing after the scheme is shown.
        return f"{scheme}://{_REDACTED}"


def _is_redacted(reportable: str) -> bool:
    """Whether `_reportable_url` hid part of a URL's host, userinfo or more."""
    return reportable.partition("://")[2].startswith(_REDACTED)


def _http_status(error: BaseException) -> Optional[int]:
    """The HTTP status a failed read got: from requests, or from S3 (and
    S3-compatible stores) through botocore. None for any other error."""
    if isinstance(error, requests.HTTPError):
        # `is not None`: a Response with an error status is falsy.
        return error.response.status_code if error.response is not None else None
    if _BotocoreClientError is not None and isinstance(error, _BotocoreClientError):
        return error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    return None


def _raised_at(error: BaseException, frames: int = 5) -> str:
    """Where `error` was raised, innermost frame first, as file:line and
    function only: no values or message, which may repeat a URL."""
    stack = traceback.extract_tb(error.__traceback__)[-frames:]
    return " < ".join(
        f"{pathlib.Path(frame.filename).name}:{frame.lineno} {frame.name}"
        for frame in reversed(stack)
    )


def _read_failure(
    uri: str, error: BaseException, detail: str = "", with_frames: bool = False
) -> Tuple[str, Optional[BaseException]]:
    """The context and exception to report for a failed read of `uri`. A
    library's error repeats the URL, so for one with credentials or a query,
    which can't be scrubbed from that text reliably, or one that can't be
    parsed, only the error's type and HTTP status are reported, and with
    `with_frames` where it was raised, so a bug in processing stays findable."""
    reportable = _reportable_url(uri)
    context = reportable + detail
    rest = uri.partition("://")[2]
    if not any(c in rest for c in "@?#") and not _is_redacted(reportable):
        return context, error
    status = _http_status(error)
    kind = type(error).__name__ + (f" status={status}" if status else "")
    where = f" at {_raised_at(error)}" if with_frames else ""
    return f"{context} ({kind}{where})", None


def _checkout_branch(checkout_dir: pathlib.Path) -> Optional[str]:
    """The branch a clone checked out, from its HEAD. None when HEAD is
    detached or can't be read."""
    try:
        head = (checkout_dir / ".git" / "HEAD").read_text().strip()
    except OSError:
        return None
    prefix = "ref: refs/heads/"
    return head[len(prefix) :] if head.startswith(prefix) else None


_CONTRACT_URL_PROBE = (
    '{ entity(urn: "urn:li:dataContract:probe") @skip(if: true) '
    "{ ... on DataContract { properties { externalUrl } } } }"
)

_DATASET_AI_CONTEXT_PROBE = (
    '{ entity(urn: "urn:li:dataset:probe") @skip(if: true) '
    "{ ... on Dataset { aiContext { instructions } } } }"
)

_AI_CONTEXT = AiContextClass.ASPECT_NAME


def _contract_context_fields(
    ai: AiContextClass,
) -> Tuple[Optional[str], Optional[str], Tuple[str, ...]]:
    """The AI context fields a contract's `context` writes; synonyms are not
    among them, so other sources' synonyms are kept."""
    return (ai.instructions, ai.customInstructions, tuple(ai.examples or ()))


def _has_contract_context(ai: AiContextClass) -> bool:
    instructions, custom, examples = _contract_context_fields(ai)
    return bool(instructions or custom or examples)


def _ai_context_stated_by(ai: AiContextClass) -> Optional[str]:
    """Who stated `ai`: its attribution's source, else its actor, since a
    person's edit has no source. None only when it has no attribution."""
    if ai.attribution is None:
        return None
    return ai.attribution.source or ai.attribution.actor


def _without_contract_context(ai: AiContextClass) -> AiContextClass:
    """`ai` as it is once a contract's context is cleared from it: what is left
    (synonyms) was not stated by the contract, so it has no attribution."""
    cleared = AiContextClass.from_obj(ai.to_obj())
    cleared.instructions = None
    cleared.customInstructions = None
    cleared.examples = None
    cleared.attribution = None
    return cleared


def _ai_context_is_empty(ai: AiContextClass) -> bool:
    # Synonyms count: the aspect has one author, so another's synonyms make it theirs.
    return not (_has_contract_context(ai) or ai.synonyms)


def _target_what(target: TermTarget) -> str:
    if target.aspect == DocumentationClass.ASPECT_NAME:
        return "description"
    if target.aspect == _AI_CONTEXT:
        return "AI context"
    return "glossary terms"


def _is_unknown_field(error: Exception) -> bool:
    """Whether a GraphQL error is the server's schema lacking a field or type.
    Unlike introspection, this works on servers that turn introspection off."""
    return isinstance(error, GraphError) and (
        "FieldUndefined" in str(error) or "UnknownType" in str(error)
    )


def _schema_has(graph: DataHubGraph, query: str) -> bool:
    """Whether the server's GraphQL schema has every field `query` names. The
    query's fields sit under `@skip(if: true)`, so the server validates them
    but runs nothing. Errors other than an unknown field or type are raised."""
    try:
        graph.execute_graphql(query)
    except Exception as e:
        if _is_unknown_field(e):
            return False
        raise
    return True


_AMBIGUOUS_URL_MESSAGE = (
    "A raw `#`, `?` or `/` in the URL's password makes part of it read as the "
    "host, so its host and credentials can't be told apart. Percent-encode "
    "those characters, or leave the credentials out."
)


def _uri_basename(uri: str) -> str:
    return os.path.basename(urlparse(uri).path) or uri


# Spec-valid-but-unmapped field sets per model, for the unknown-field walker.
_KNOWN_UNMAPPED_BY_MODEL: Dict[type, frozenset] = {
    ODCSContract: KNOWN_UNMAPPED_CONTRACT_FIELDS,
    ODCSSchemaObject: KNOWN_UNMAPPED_SCHEMA_FIELDS,
    ODCSProperty: KNOWN_UNMAPPED_PROPERTY_FIELDS,
    ODCSQualityRule: KNOWN_UNMAPPED_QUALITY_FIELDS,
    ODCSServer: KNOWN_UNMAPPED_SERVER_FIELDS,
    ODCSTeam: KNOWN_UNMAPPED_TEAM_FIELDS,
    ODCSSlaProperty: KNOWN_UNMAPPED_SLA_FIELDS,
    ODCSSupportItem: KNOWN_UNMAPPED_SUPPORT_FIELDS,
    ODCSTeamMember: KNOWN_UNMAPPED_TEAM_MEMBER_FIELDS,
    ODCSAuthoritativeDefinition: KNOWN_UNMAPPED_AUTHDEF_FIELDS,
    ODCSContextConstraint: KNOWN_UNMAPPED_ENTRY_FIELDS,
    ODCSVerifiedStatement: KNOWN_UNMAPPED_ENTRY_FIELDS,
    ODCSEnumValue: KNOWN_UNMAPPED_ENTRY_FIELDS,
}

_READ_BUT_UNMAPPED_BY_MODEL: Dict[type, frozenset] = {
    ODCSContract: READ_BUT_UNMAPPED_CONTRACT_FIELDS,
    ODCSSchemaObject: READ_BUT_UNMAPPED_SCHEMA_FIELDS,
    ODCSProperty: READ_BUT_UNMAPPED_PROPERTY_FIELDS,
    ODCSQualityRule: READ_BUT_UNMAPPED_QUALITY_FIELDS,
    ODCSServer: READ_BUT_UNMAPPED_SERVER_FIELDS,
    ODCSTeamMember: READ_BUT_UNMAPPED_TEAM_MEMBER_FIELDS,
}


class _ContractYamlLoader(yaml.SafeLoader):
    """YAML 1.1 loader whose implicit integers are plain decimals only.

    YAML 1.1 reads an unquoted `0777` as octal 511 and `12:30` as base-60 750,
    so an identifier such as a database name or an AWS account ID would turn
    into a different value and bind the contract to a table that does not
    exist. Such values stay strings here, exactly as written. Unquoted dates
    stay strings too: the JSON Schema types them as strings, and a `date`
    object fails validation.
    """


_DROPPED_IMPLICIT_TAGS = ("tag:yaml.org,2002:int", "tag:yaml.org,2002:timestamp")
_ContractYamlLoader.yaml_implicit_resolvers = {
    first: [
        (tag, regexp) for tag, regexp in resolvers if tag not in _DROPPED_IMPLICIT_TAGS
    ]
    for first, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
_ContractYamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:int",
    re.compile(r"^[-+]?(?:0|[1-9][0-9]*)$"),
    list("-+0123456789"),
)


def _load_contract_yaml(raw_text: str) -> object:
    return yaml.load(raw_text, Loader=_ContractYamlLoader)


# Which list-valued keys of each model recurse into which child model, for the
# unknown-field walker. `authoritativeDefinitions` is handled generically, and
# a dict-valued `team` (the v3.1 canonical object form) is special-cased in the
# walker itself.
_CHILD_MODEL_BY_KEY: Dict[type, Dict[str, type]] = {
    ODCSContract: {
        "schema": ODCSSchemaObject,
        "servers": ODCSServer,
        "team": ODCSTeamMember,
        "slaProperties": ODCSSlaProperty,
        "support": ODCSSupportItem,
    },
    ODCSTeam: {"members": ODCSTeamMember},
    ODCSSchemaObject: {
        "properties": ODCSProperty,
        "quality": ODCSQualityRule,
    },
    ODCSProperty: {
        "properties": ODCSProperty,
        "quality": ODCSQualityRule,
        "enum": ODCSEnumValue,
    },
    ODCSContext: {
        "constraints": ODCSContextConstraint,
        "verifiedStatements": ODCSVerifiedStatement,
    },
}


def _drop_glossary_term_keys(
    stream: Iterable[MetadataWorkUnit],
) -> Iterable[MetadataWorkUnit]:
    """Drop the key aspects the framework adds for every referenced glossary term.

    A key aspect would create the term (and put it in the stale-removal
    checkpoint, to be soft-deleted later); ODCS only references terms. The
    source itself never emits a term key.
    """
    for wu in stream:
        if not isinstance(getattr(wu.metadata, "aspect", None), GlossaryTermKeyClass):
            yield wu


def _model_field_keys(model_cls: type[BaseModel]) -> Set[str]:
    """Return the set of keys (including aliases) that a pydantic model accepts."""
    cached = _MODEL_FIELDS_CACHE.get(model_cls)
    if cached is not None:
        return cached
    keys: Set[str] = set()
    for fname, finfo in model_cls.model_fields.items():
        keys.add(fname)
        alias = getattr(finfo, "alias", None)
        if alias:
            keys.add(alias)
    _MODEL_FIELDS_CACHE[model_cls] = keys
    return keys


@dataclass
class _DataProductMembership:
    """The output ports one DataProduct gains, accumulated across the whole run.

    Several contracts — and several `schema[]` entries within one contract — can
    name the same `dataProduct`, so they are folded together here and patched
    once at the end rather than per schema entry. `created_name` is set only when
    this run creates the product (verification off), so the patch names it.
    """

    asset_urns: List[str] = field(default_factory=list)
    created_name: Optional[str] = None

    def add(self, asset_urn: str) -> None:
        if asset_urn not in self.asset_urns:
            self.asset_urns.append(asset_urn)


# Written only on a domain ODCS creates, so curators can tell where it came from.
_CREATED_DOMAIN_DESCRIPTION = (
    "Created by the DataHub ODCS connector from a data contract's `domain` field."
)


# Urns per GMS read in the end-of-run deprecation and retired-contract checks.
GMS_READ_BATCH_SIZE = 100

# GMS rejects urns longer than this (UrnValidationUtil.URN_NUM_BYTES_LIMIT).
MAX_URN_BYTES = 512
# Kept well under the default Kafka message size, since every schema entry of
# a file stores the whole file.
MAX_RAW_CONTRACT_BYTES = 1_000_000
# A data contract's relationship to the dataset it governs.
_CONTRACT_FOR_RELATIONSHIP = "ContractFor"


class _PhysicalColumns:
    """Finds a physical table's column for an ODCS physical column path."""

    def __init__(self, field_paths: List[str]) -> None:
        self._exact: Dict[str, List[str]] = {}
        self._folded: Dict[str, List[str]] = {}
        for field_path in field_paths:
            simple = get_simple_field_path_from_v2_field_path(field_path)
            self._exact.setdefault(simple, []).append(field_path)
            self._folded.setdefault(simple.casefold(), []).append(field_path)

    def match(self, path: str) -> Optional[str]:
        """The one column with this path, else the one matching it ignoring
        case. Several fields with one path (such as key and value fields), or
        columns that differ only by case, are ambiguous, so none is used."""
        exact = self._exact.get(path, [])
        candidates = exact or self._folded.get(path.casefold(), [])
        return candidates[0] if len(candidates) == 1 else None


_LOGICAL_DATASET_URN_PREFIX = f"urn:li:dataset:(urn:li:dataPlatform:{ODCS_PLATFORM},"


def _term_target_dataset(entity_urn: str) -> Optional[str]:
    """The dataset a glossary term target is on: itself, or a column's table."""
    if entity_urn.startswith("urn:li:dataset:"):
        return entity_urn
    if entity_urn.startswith("urn:li:schemaField:"):
        try:
            parent = SchemaFieldUrn.from_string(entity_urn).parent
        except InvalidUrnError:
            return None
        return parent if parent.startswith("urn:li:dataset:") else None
    return None


def _contract_urn_owner_prefix(contract_urn: str) -> str:
    """The part of an id-keyed contract urn every schema entry of one ODCS
    contract shares: `[prefix/]<id>/`."""
    return contract_urn.rsplit("/", 1)[0] + "/"


def _is_removed_or_archived(status: object) -> bool:
    """Whether DataHub hides this data contract: soft-deleted, or in the
    Archived lifecycle stage, which the server's contract selection skips."""
    return isinstance(status, StatusClass) and (
        bool(status.removed) or status.lifecycleStage == LIFECYCLE_STAGE_ARCHIVED
    )


@dataclass
class _HeldContract:
    """A data contract kept off its table only by contracts this source wrote
    in the previous run, decided once this run's writes are known."""

    table_urn: str
    blockers: Set[str]
    source_uri: str
    linked: bool
    # Its own old-key contracts on the table, replaced only if it is written.
    replacing: Set[str]
    contract: "ODCSContract"
    assertions: "_ContractAssertions"
    raw_contract: Optional[str]
    # Its urn keyed on the entry's name: its old key once it gained an id.
    name_urn: Optional[str] = None
    # Its contract file's link, since it is written after the file is done.
    source_link: Optional[str] = None


class _ContractAssertions(BaseModel):
    """The assertion urns a schema entry's data contract references."""

    schema_urn: Optional[str] = None
    quality_urns: List[str] = []
    freshness_urns: List[str] = []

    @property
    def is_empty(self) -> bool:
        return (
            self.schema_urn is None
            and not self.quality_urns
            and not self.freshness_urns
        )


@dataclass
class _EntityResolution:
    """Outcome of resolving a contract's `dataProduct` or `domain` value to a urn.

    `urn` is None when the value resolves to no entity (reported, skipped).
    `created_name` is set only when this run should create the entity.
    """

    urn: Optional[str] = None
    created_name: Optional[str] = None


@dataclass
class ODCSSourceReport(StaleEntityRemovalSourceReport):
    contracts_scanned: int = 0
    contracts_parsed: int = 0
    contracts_skipped: int = 0
    logical_datasets_emitted: int = 0
    physical_bindings_resolved: int = 0
    logical_parents_emitted: int = 0
    assertions_emitted: int = 0
    schema_assertions_emitted: int = 0
    data_contracts_emitted: int = 0
    data_contracts_skipped_no_assertions: int = 0
    data_contracts_skipped_retired: int = 0
    data_contracts_archived: int = 0
    # Lifecycle stage urn -> data contracts written with it this run.
    data_contract_lifecycle_stages: Dict[str, int] = field(default_factory=dict)
    data_contracts_skipped_existing_contract: int = 0
    data_contracts_skipped_empty_urn_part: int = 0
    data_contracts_skipped_lookup_failed: int = 0
    data_contracts_skipped_shared_id: int = 0
    data_contracts_skipped_build_failed: int = 0
    data_contracts_replaced: int = 0
    physical_first_bindings: int = 0
    governance_terms_entities_patched: int = 0
    governance_terms_removed: int = 0
    physical_descriptions_written: int = 0
    physical_descriptions_removed: int = 0
    contracts_without_schema: int = 0
    data_product_output_ports_emitted: int = 0
    data_products_resolved_by_id: int = 0
    data_products_resolved_by_name: int = 0
    data_products_created: int = 0
    data_products_unresolved: int = 0
    domains_resolved_by_id: int = 0
    domains_resolved_by_name: int = 0
    domains_created: int = 0
    domains_unresolved: int = 0
    unknown_fields_count: int = 0
    validation_errors: int = 0
    unmappable_servers: int = 0
    unresolved_variable_bindings: int = 0
    invalid_physical_urn_overrides: int = 0
    ai_context_merge_skipped: int = 0
    # Dataset-level AI context from v3.2 `context`.
    ai_context_written: int = 0
    ai_context_cleared: int = 0
    # Tables whose AI context couldn't be read to check, without run state,
    # whether the contract's context was there to clear.
    ai_context_unread_to_clear: int = 0
    ai_context_conflicts: int = 0
    ai_context_in_descriptions: int = 0
    # Columns whose v3.2 `synonyms` went into their description, not their AI context.
    column_synonyms_in_descriptions: int = 0
    physical_urns_verified: int = 0
    physical_urns_unverified: int = 0
    physical_urns_link_conflicts: int = 0
    physical_urns_link_check_failed: int = 0
    physical_urns_verify_failed: int = 0
    physical_names_passthrough: int = 0
    owners_unresolved: int = 0
    contracts_validation_skipped: int = 0
    remote_files_scanned: int = 0
    git_checkout: Optional[str] = None
    files_skipped: List[str] = field(default_factory=list)
    rules_skipped_no_threshold: List[str] = field(default_factory=list)
    rules_routed_to_custom: List[str] = field(default_factory=list)
    schema_type_fallbacks: List[str] = field(default_factory=list)
    owners_role_defaulted: List[str] = field(default_factory=list)
    spec_fields_ignored: List[str] = field(default_factory=list)
    filtered: LossyList[str] = field(default_factory=LossyList)

    def report_dropped(self, ent_name: str) -> None:
        self.filtered.append(ent_name)


@platform_name("Open Data Contract Standard", id="odcs")
@config_class(ODCSSourceConfig)
@support_status(SupportStatus.ALPHA)
@capability(
    SourceCapability.SCHEMA_METADATA,
    "Canonical schema (types, descriptions, keys) from `schema[].properties[]`.",
)
@capability(SourceCapability.OWNERSHIP, "Owners derived from `team[]`.")
@capability(SourceCapability.TAGS, "Top-level and column-level `tags`.")
@capability(SourceCapability.DESCRIPTIONS, "Dataset and column descriptions.")
@capability(
    SourceCapability.DELETION_DETECTION,
    "Via standard stateful ingestion (`stateful_ingestion.remove_stale_metadata`): only "
    "the logical `odcs` Datasets, Assertions, and native data contracts ODCS owns are "
    "stale-removed; physical datasets, their `logicalParent` links, the optional "
    "physical-dataset contract, and any data product the contract names are never marked "
    "removed.",
)
class ODCSSource(StatefulIngestionSourceBase):
    """Ingest Open Data Contract Standard (ODCS) v3.x YAML documents as logical models.

    ODCS v3 describes a producer-published dataset specification, so each
    `schema[]` entry is materialized as a **logical dataset** on the `odcs`
    platform (DatasetProperties / SchemaMetadata / GlobalTags / Ownership /
    InstitutionalMemory), with one Assertion per `quality[]` rule and one
    schema-compliance assertion — all targeting the logical dataset. When a
    physical dataset can be resolved from the contract's `servers[]`, the
    source also links it with `logicalParent` (the `PhysicalInstanceOf`
    relationship); propagation of the assertions onto physical datasets is
    handled by DataHub, not by this source.
    """

    platform = ODCS_PLATFORM

    def __init__(self, config: ODCSSourceConfig, ctx: PipelineContext):
        super().__init__(config, ctx)  # type: ignore[arg-type]
        self.config = config
        self.report: ODCSSourceReport = ODCSSourceReport()
        self._validators = self._load_validators()
        # Stale-entity removal via standard stateful ingestion. Ownership is
        # scoped per-workunit: aspects emitted onto entities ODCS does not own
        # (the logicalParent link on physical datasets, the platform-info
        # aspect) are marked is_primary_source=False and are never removed.
        self.stale_entity_removal_handler = StaleEntityRemovalHandler(
            state_provider=self.state_provider,
            report=self.report,
            config=self.config,
            state_type_class=GenericCheckpointState,
            pipeline_name=ctx.pipeline_name,
            run_id=ctx.run_id,
            platform=self.platform,
        )
        # Logical `odcs` dataset URNs emitted this run, to detect collisions when
        # two contracts resolve to the same {contract_id}.{schema_name}.
        self._seen_logical_urns: Set[str] = set()
        self._ai_context_unmerged_reported = False
        # Logical dataset -> the active contracts that may lift an ODCS-set
        # deprecation on it, checked in batches at the end of the run.
        self._deprecations_to_check: Dict[str, List[ODCSContract]] = {}
        # Logical datasets a schema entry marks `deprecated: true` this run,
        # whatever its contract's status: no other contract's clear undoes that.
        self._deprecated_by_flag: Set[str] = set()
        # Logical datasets a deprecated or retired contract deprecated this run.
        self._deprecated_this_run: Set[str] = set()
        # Contract urns of retired contracts -> context, soft-deleted at the end
        # of the run unless a contract in force wrote the urn.
        self._retired_contracts: Dict[str, str] = {}
        self._shared_retired_contracts: Dict[str, str] = {}
        self._emitted_contract_urns: Set[str] = set()
        # Physical URNs already claimed by a logicalParent link this run:
        # logicalParent is single-valued, so a second contract binding the same
        # physical dataset silently overwrites the first (last-writer-wins).
        self._seen_physical_urns: Dict[str, str] = {}
        # Physical URNs a logicalParent link was written to this run.
        self._linked_physical_urns: Set[str] = set()
        # Physical URN -> its columns as DataHub holds them, read once per run.
        self._table_columns_cache: Dict[str, Optional[_PhysicalColumns]] = {}
        # Tables whose schema read failed, already reported.
        self._table_columns_failed: Set[str] = set()
        # Id-keyed contract urn -> the file and schema entry that emitted it this
        # run, and that as reports show it, to warn when two entries collapse
        # onto one contract.
        self._seen_contract_urns: Dict[str, Tuple[str, str]] = {}
        # Contract file -> the configured root it was found under, and the git
        # checkout; then the attribution detail and link of the contract being read.
        self._path_roots: Dict[str, pathlib.Path] = {}
        self._checkout_dir: Optional[pathlib.Path] = None
        self._source_detail: Dict[str, str] = {}
        self._source_link: Optional[str] = None
        self._git_link_ref = self._git_link_reference()
        self._contract_url_supported: Optional[bool] = None
        # Lifecycle stage urns the server accepts on a data contract, read once.
        self._contract_stages: Optional[Set[str]] = None
        self._contract_stages_read = False
        self._unusable_stages_reported: Set[str] = set()
        self._unknown_stage_reported = False
        # Descriptions and AI context this run cleared from an entity itself.
        self._cleared_targets: Set[TermTarget] = set()
        self._dataset_ai_context_supported: Optional[bool] = None
        self._dataset_ai_context_read = False
        # Physical table -> the attribution whose context it got this run.
        self._ai_context_writers: Dict[str, str] = {}
        # Entity URN -> attribution whose AI context this run cleared there.
        self._ai_context_cleared: Dict[str, str] = {}
        # Normalised ODCS id -> the first file that used it this run.
        self._seen_contract_ids: Dict[str, str] = {}
        self._existing_contracts_unchecked_reported = False
        # Physical table urn -> the id-keyed contract urn written to it this run.
        self._physical_contract_claims: Dict[str, str] = {}
        self._held_contracts: Dict[str, _HeldContract] = {}
        # Holds dropped because a later entry with the same urn was written.
        self._superseded_holds: List[Tuple[str, _HeldContract]] = []
        # Id-keyed contracts written this run, and the entity each went on.
        self._contract_entities: Dict[str, str] = {}
        # Contracts kept in the stale-removal state without being written.
        self._kept_contract_urns: Set[str] = set()
        # Id-keyed contract urns of this run's schema entries, and those of
        # them with assertions that weren't written.
        self._entry_contract_urns: Set[str] = set()
        self._unwritten_contract_urns: Set[str] = set()
        self._contracts_without_bindings = 0
        # Paths this run couldn't list; a contract there may still be written.
        self._unread_inputs: List[str] = []
        # Per-run caches of the physical-table contract lookups.
        self._linked_contracts_by_table: Dict[str, List[str]] = {}
        self._contract_is_live: Dict[str, bool] = {}
        # The urns in the previous run's checkpoint, read when first needed, or
        # given by a caller that keeps the state (`use_caller_state`).
        self._previous_run_urns: Optional[Set[str]] = None
        self._caller_keeps_state = False
        self._caller_state_unknown = False
        self._run_started = False
        self._run_finished = False
        # Every urn kept in the stale-removal state without being written.
        self._stale_removal_keeps: Set[str] = set()
        # Every contract id read this run, to report contract-scoped
        # server_overrides that name none of them.
        self._contract_ids_read: Set[str] = set()
        # Per-run cache for graph existence checks (one lookup per unique URN).
        self._urn_exists_cache: Dict[str, bool] = {}
        # Per-run cache of the persisted `logicalParent` target already on each
        # physical URN (one get_aspect per unique URN), for cross-run conflict
        # detection. `None` means "no existing link" (or lookup unavailable, or
        # lookup failed and was already reported).
        self._physical_parent_cache: Dict[str, Optional[str]] = {}
        # URNs whose graph lookup raised and were assumed-present (fail-open),
        # so they are never miscounted as genuinely verified.
        self._urn_verify_failed: Set[str] = set()
        # Owner URNs already warned about (report-only resolution check).
        self._owners_warned: Set[str] = set()
        # Glossary term URNs already warned about (report-only, like owners).
        self._terms_warned: Set[str] = set()
        self._term_state = ODCSTermStateHandler(
            self.state_provider, ctx.pipeline_name, ctx.run_id
        )
        self._data_product_ports: Dict[str, _DataProductMembership] = {}
        # `dataProduct` value -> resolution; cached so a value shared by many
        # contracts resolves and warns once. Whether the product is new is folded
        # into the resolution (and then the membership).
        self._data_product_urns: Dict[str, _EntityResolution] = {}
        # `domain` value -> resolution, cached like `_data_product_urns`.
        self._domain_urns: Dict[str, _EntityResolution] = {}
        # Casefolded name -> urn of each domain created this run. A new domain is
        # not searchable until indexed, so a case variant of its name (`Sales`
        # vs `sales`) would otherwise create a second one.
        self._created_domains_by_name: Dict[str, str] = {}

        if self.config.http_connection and not self.config.http_connection.verify_ssl:
            self.report.warning(
                title="HTTP TLS verification disabled",
                message="http_connection.verify_ssl is false; ODCS files fetched over "
                "https:// will not have their server certificate verified. Only use "
                "this for trusted hosts with self-signed certificates.",
            )

    @classmethod
    def create(cls, config_dict: dict, ctx: PipelineContext) -> "ODCSSource":
        config = ODCSSourceConfig.model_validate(config_dict)
        return cls(config=config, ctx=ctx)

    def use_caller_state(self, previous: Optional[ODCSCallerState]) -> None:
        """Lets a caller that keeps its own checkpoint, and does its own stale
        removal, tell this source what the previous run did. Call it once, before
        the run, with `stateful_ingestion: {"enabled": false}` in this source's
        config, and read `caller_result()` after it.

        `previous` is None when the caller couldn't read its checkpoint: the run
        then reports a failure and isn't complete. It keeps retired contracts and
        replaces none, but still removes the table terms, descriptions and AI
        context that a contract it reads no longer gives."""
        if self._caller_keeps_state or self._run_started:
            raise RuntimeError(
                "Call use_caller_state() once, before the run has started."
            )
        # Asked of the provider: a pipeline with a name and a DataHub connection
        # turns it on when the config doesn't mention it.
        if self.state_provider.is_stateful_ingestion_configured():
            raise ConfigurationError(
                "The odcs source's stateful_ingestion is on, so it keeps its own "
                "state and can't use a caller's. Set stateful_ingestion.enabled to "
                "false (it is on by default in a pipeline with a name and a DataHub "
                "connection), or don't call use_caller_state()."
            )
        stateful = self.config.stateful_ingestion
        ignored = [
            name
            for name, setting in (
                type(stateful).model_fields if stateful else {}
            ).items()
            if name != "enabled" and getattr(stateful, name) != setting.default
        ]
        if ignored:
            raise ConfigurationError(
                f"The odcs source's stateful_ingestion sets {', '.join(ignored)}, "
                "which does nothing when a caller keeps the state and does the stale "
                "removal. Leave it out, or don't call use_caller_state()."
            )
        self._term_state.use_caller_state(previous.written_targets if previous else [])
        self._previous_run_urns = set(previous.urns if previous else [])
        self._caller_state_unknown = previous is None
        self._caller_keeps_state = True

    def caller_result(self) -> ODCSCallerRunResult:
        """What a caller that called `use_caller_state()` saves after the run, or
        after one that raised or that it stopped."""
        if not self._caller_keeps_state:
            raise RuntimeError(
                "caller_result() needs a call to use_caller_state() before the run."
            )
        return ODCSCallerRunResult(
            kept_urns=sorted(self._stale_removal_keeps),
            written_targets=self._term_state.caller_targets(),
            complete=self._run_finished and not self.report.failures,
        )

    def get_workunits(self) -> Iterable[MetadataWorkUnit]:
        self._run_started = True
        yield from super().get_workunits()
        # Not at the end of get_workunits_internal(): the workunit processors
        # hold some back, so a caller may not have taken them all by then.
        self._run_finished = True

    def get_excluded_workunit_processors(self):
        # Stale removal is wired manually below so the handler instance is
        # shared with this source; exclude the framework's automatic processor.
        return [AutoStaleEntityRemovalProcessor]

    def get_workunit_processors(self) -> List[Optional[MetadataWorkUnitProcessor]]:
        return [
            *super().get_workunit_processors(),
            _drop_glossary_term_keys,
            partial(auto_stale_entity_removal, self.stale_entity_removal_handler),
        ]

    def _load_validators(self) -> Dict[str, "jsonschema.Draft202012Validator"]:
        validators: Dict[str, jsonschema.Draft202012Validator] = {}
        for version, filename in _VERSION_TO_SCHEMA.items():
            path = _SCHEMA_DIR / filename
            if not path.exists():
                continue
            # Guard per-file: a corrupt/missing vendored schema must degrade to
            # "this version is unvalidated" (surfaced below), never abort the
            # whole source in __init__.
            try:
                with open(path) as fp:
                    schema = json.load(fp)
            except (OSError, ValueError) as e:
                self.report.warning(
                    title="Could not load ODCS JSON Schema",
                    message="Contracts of this version will not be schema-validated.",
                    context=f"{path} (version {version})",
                    exc=e,
                )
                continue
            validators[version] = jsonschema.Draft202012Validator(schema)
        if not validators:
            # No validators at all: strict_validation becomes a silent no-op and
            # every contract passes with zero checking. Surface it once.
            self.report.warning(
                title="ODCS JSON Schema validators unavailable",
                message=(
                    "No vendored ODCS schemas could be loaded, so contracts will "
                    "not be schema-validated this run (strict_validation has no "
                    "effect). This usually indicates a packaging or checkout "
                    "regression in the odcs_schema/ directory."
                ),
                context=str(_SCHEMA_DIR),
            )
        return validators

    def _glob_root(self, pattern: str) -> pathlib.Path:
        """Return the literal directory prefix of a glob pattern (everything
        before the first wildcard segment). Used to enforce containment of
        symlink-resolved targets when `follow_symlinks=True`.
        """
        parts = pathlib.Path(pattern).parts
        prefix: List[str] = []
        for part in parts:
            if any(ch in part for ch in ("*", "?", "[")):
                break
            prefix.append(part)
        if not prefix:
            return pathlib.Path(".")
        return pathlib.Path(*prefix)

    def _is_within(self, child: pathlib.Path, root: pathlib.Path) -> bool:
        """True if `child` (resolved) is inside `root` (resolved)."""
        try:
            child_resolved = child.resolve()
            root_resolved = root.resolve()
        except (OSError, RuntimeError):
            return False
        try:
            common = os.path.commonpath([str(child_resolved), str(root_resolved)])
        except ValueError:
            return False
        return common == str(root_resolved)

    def _symlinked_directory_between(
        self, candidate: pathlib.Path, root: Optional[pathlib.Path]
    ) -> bool:
        """True if a directory between `root` and the candidate is a symlink.

        A recursive glob descends into symlinked directories, so checking only the
        file would let `follow_symlinks: false` read files outside the root.
        """
        if root is None:
            return False
        try:
            relative = candidate.relative_to(root)
        except ValueError:
            return False
        current = root
        for part in relative.parts[:-1]:
            current = current / part
            if current.is_symlink():
                return True
        return False

    def _accept_symlink_target(
        self, candidate: pathlib.Path, root: Optional[pathlib.Path]
    ) -> bool:
        """Apply the symlink policy to a discovered path.

        Returns True if the candidate should be kept. Emits a SourceReport
        warning and returns False when the candidate is rejected.
        """
        try:
            leaf_symlink = candidate.is_symlink()
            via_directory = self._symlinked_directory_between(candidate, root)
        except OSError as e:
            self._unread_inputs.append(str(candidate))
            self.report.warning(
                title="Could not read an ODCS path",
                message="The path could not be checked, so it was skipped.",
                context=str(candidate),
                exc=e,
            )
            return False
        is_symlink = leaf_symlink or via_directory
        if is_symlink and not self.config.follow_symlinks:
            self.report.warning(
                title="Skipping ODCS symlink",
                message="Symlinks are not followed by default; set follow_symlinks=true to opt in.",
                context=str(candidate),
            )
            self._hold_newly_skipped(candidate, leaf_symlink)
            return False
        if (
            self.config.follow_symlinks
            and is_symlink
            and root is not None
            and not self._is_within(candidate, root)
        ):
            self.report.warning(
                title="ODCS symlink escapes configured root",
                message="Symlink target resolves outside the configured root; skipping.",
                context=str(candidate),
            )
            self._hold_newly_skipped(candidate, leaf_symlink)
            return False
        return True

    def _hold_newly_skipped(self, path: pathlib.Path, leaf_symlink: bool) -> None:
        """Count a path skipped only through a symlinked directory as unread.

        A symlinked file was always skipped, so it wrote nothing an earlier run
        could be holding. Releases before the directory check read files under a
        symlinked directory, so stale removal must not delete what they wrote.
        """
        if not leaf_symlink:
            self._unread_inputs.append(str(path))

    def _resolve_paths(
        self, root_dir: Optional[pathlib.Path] = None
    ) -> Iterable[pathlib.Path]:
        seen: Set[str] = set()
        for raw in self.config.path_entries:
            if _is_remote_uri(raw):
                continue
            expanded = os.path.expanduser(raw)
            # When cloning a git repo, non-absolute path entries scope the scan
            # to a subtree of the checkout.
            if root_dir is not None and not os.path.isabs(expanded):
                expanded = os.path.join(str(root_dir), expanded)
            if any(ch in expanded for ch in ("*", "?", "[")):
                glob_root = self._glob_root(expanded)
                if glob_root.is_symlink() and not self.config.follow_symlinks:
                    self.report.warning(
                        title="Skipping ODCS symlink",
                        message="The directory this glob starts from is a symlink; set follow_symlinks=true to opt in.",
                        context=str(glob_root),
                    )
                    self._hold_newly_skipped(glob_root, leaf_symlink=False)
                    continue
                matches = sorted(glob.glob(expanded, recursive=True))
                for m in matches:
                    p = pathlib.Path(m)
                    if not (p.is_file() and self._matches_extension(p)):
                        continue
                    if str(p) in seen:
                        continue
                    if not self._accept_symlink_target(p, glob_root):
                        continue
                    seen.add(str(p))
                    self._path_roots[str(p)] = glob_root
                    yield p
                continue
            p = pathlib.Path(expanded)
            if p.is_symlink() and not self.config.follow_symlinks:
                self.report.warning(
                    title="Skipping ODCS symlink",
                    message="Configured path is a symlink; set follow_symlinks=true to opt in.",
                    context=str(p),
                )
                continue
            if p.is_file():
                if str(p) not in seen:
                    seen.add(str(p))
                    self._path_roots[str(p)] = p.parent
                    yield p
            elif p.is_dir():
                root = p
                for child in sorted(p.rglob("*")):
                    if not (child.is_file() and self._matches_extension(child)):
                        continue
                    if str(child) in seen:
                        continue
                    if not self._accept_symlink_target(child, root):
                        continue
                    seen.add(str(child))
                    self._path_roots[str(child)] = root
                    yield child
            else:
                self._unread_inputs.append(str(p))
                self.report.warning(
                    title="ODCS path does not exist",
                    message="Configured path was not found",
                    context=str(p),
                )

    def _resolve_remote_uris(self) -> List[str]:
        uris: List[str] = []
        seen: Set[str] = set()
        for raw in self.config.path_entries:
            if not _is_remote_uri(raw):
                continue
            for uri in self._expand_remote_entry(raw):
                if uri not in seen:
                    seen.add(uri)
                    uris.append(uri)
        return uris

    def _expand_remote_entry(self, raw: str) -> List[str]:
        if not has_glob_characters(raw):
            return [raw]
        if is_http_uri(raw):
            self._unread_inputs.append(_reportable_url(raw))
            self.report.warning(
                title="Glob patterns not supported for HTTP(S) URIs",
                message="Provide an explicit http(s) URL to a single ODCS file.",
                context=_reportable_url(raw),
            )
            return []
        if is_s3_uri(raw):
            connection = self.config.aws_connection
            scheme = "s3"
        else:
            gcs = self.config.gcs_connection
            connection = gcs.s3_compatible_connection if gcs else None
            scheme = "gs"
        if connection is None:
            # The config validator normally blocks this; guard defensively.
            self._unread_inputs.append(str(raw))
            self.report.warning(
                title="Missing object-store connection for glob",
                message="No credentials configured to list the object-store glob pattern.",
                context=raw,
            )
            return []
        try:
            matched = expand_object_store_glob(raw, connection, scheme)
        except Exception as e:
            self._unread_inputs.append(str(raw))
            self.report.warning(
                title="Object-store glob expansion failed",
                message="Could not list objects for the glob pattern; skipping.",
                context=raw,
                exc=e,
            )
            return []
        return [m for m in matched if self._matches_extension_name(m)]

    def _matches_extension(self, path: pathlib.Path) -> bool:
        return self._matches_extension_name(path.name)

    def _matches_extension_name(self, name: str) -> bool:
        lowered = name.lower()
        return any(lowered.endswith(ext.lower()) for ext in self.config.file_extensions)

    def _validate(self, raw_dict: dict, source_uri: str) -> bool:
        api_version = (raw_dict.get("apiVersion") or "").lstrip("v")
        if api_version and api_version not in self.config.odcs_versions:
            self.report.warning(
                title="Unsupported ODCS apiVersion",
                message="Contract apiVersion is not in the configured supported versions",
                context=f"{_reportable_url(source_uri)}: apiVersion={api_version}, supported={self.config.odcs_versions}",
            )
            return False
        validator = self._validators.get(api_version)
        if validator is None:
            validator = self._validators.get(_DEFAULT_VERSION)
        if validator is None:
            # No validator resolved: the contract is passed through unchecked.
            # Counted so a zero-validation run is visible in the report even
            # when the one-time load warning scrolled past.
            self.report.contracts_validation_skipped += 1
            return True
        # `err.path` mixes str property names and int array indices in one
        # deque; sorting deques compares elements pairwise, so a str-vs-int
        # comparison raises TypeError on already-invalid contracts. Sort by the
        # stringified path instead so validation feedback is never lost to an
        # opaque "unhandled error" skip.
        errors = sorted(
            validator.iter_errors(raw_dict),
            key=lambda e: [str(p) for p in e.absolute_path],
        )
        if not errors:
            return True
        self.report.validation_errors += len(errors)
        message = "; ".join(
            f"{'/'.join(str(p) for p in err.absolute_path) or '<root>'}: {err.message}"
            for err in errors[:5]
        )
        if self.config.strict_validation:
            self.report.warning(
                title="ODCS contract failed JSON Schema validation",
                message="Skipping contract due to schema validation errors",
                context=f"{_reportable_url(source_uri)}: {message}",
            )
            return False
        self.report.warning(
            title="ODCS contract has JSON Schema validation issues",
            message="Proceeding with parse despite validation errors (strict_validation=False)",
            context=f"{_reportable_url(source_uri)}: {message}",
        )
        return True

    def _load_yaml(self, file_path: pathlib.Path) -> Optional[tuple]:
        try:
            file_size = os.stat(file_path).st_size
        except OSError as e:
            self.report.warning(
                title="Failed to stat ODCS file",
                message="Could not stat file; skipping",
                context=str(file_path),
                exc=e,
            )
            self.report.files_skipped.append(str(file_path))
            return None
        if file_size > self.config.max_input_file_bytes:
            self.report.warning(
                title="ODCS file exceeds max_input_file_bytes",
                message=(
                    "File size exceeds configured limit; skipping. "
                    "Raise max_input_file_bytes to ingest larger files."
                ),
                context=f"{file_path} (size={file_size}, limit={self.config.max_input_file_bytes})",
            )
            self.report.files_skipped.append(str(file_path))
            return None
        try:
            raw_text = file_path.read_text(encoding="utf-8")
            raw_dict = _load_contract_yaml(raw_text)
        except (OSError, yaml.YAMLError) as e:
            self.report.warning(
                title="Failed to read ODCS file",
                message="Could not parse YAML; skipping",
                context=str(file_path),
                exc=e,
            )
            self.report.files_skipped.append(str(file_path))
            return None
        if not isinstance(raw_dict, dict):
            self.report.warning(
                title="ODCS file is not a YAML object",
                message="Top-level YAML must be a mapping; skipping",
                context=str(file_path),
            )
            self.report.files_skipped.append(str(file_path))
            return None
        return raw_text, raw_dict

    def _load_remote_yaml(self, uri: str) -> Optional[tuple]:
        try:
            # max_bytes lets the reader bound the download (Content-Length /
            # bounded read / mid-stream abort) so an oversized remote object is
            # never fully buffered into memory before we check its size.
            raw_bytes = read_file_as_bytes(
                uri,
                self.config.aws_connection,
                self.config.gcs_connection,
                max_bytes=self.config.max_input_file_bytes,
                http_connection=self.config.http_connection,
            )
        except FileSizeExceededError as e:
            self._skip_remote_file(
                uri,
                title="ODCS file exceeds max_input_file_bytes",
                message="Remote file exceeds the configured limit; skipping. "
                "Raise max_input_file_bytes to ingest larger files.",
                read_error=e,
                detail=f" (limit={self.config.max_input_file_bytes})",
            )
            return None
        except Exception as e:
            self._skip_remote_file(
                uri,
                title="Failed to read remote ODCS file",
                message="Could not fetch file from the object store / URL; skipping",
                read_error=e,
            )
            return None
        try:
            raw_text = raw_bytes.decode("utf-8")
            raw_dict = _load_contract_yaml(raw_text)
        except (UnicodeDecodeError, yaml.YAMLError) as e:
            self._skip_remote_file(
                uri,
                title="Failed to read ODCS file",
                message="Could not parse YAML; skipping",
                parse_error=e,
            )
            return None
        if not isinstance(raw_dict, dict):
            self._skip_remote_file(
                uri,
                title="ODCS file is not a YAML object",
                message="Top-level YAML must be a mapping; skipping",
            )
            return None
        return raw_text, raw_dict

    def _skip_remote_file(
        self,
        uri: str,
        title: str,
        message: str,
        *,
        read_error: Optional[BaseException] = None,
        parse_error: Optional[BaseException] = None,
        detail: str = "",
        with_frames: bool = False,
    ) -> None:
        """Reports a remote contract file as skipped, under its URL as it can
        be shown. A `read_error` came from fetching or processing the file and
        may repeat the URL, so `_read_failure` decides what of it is kept; a
        `parse_error` is about the file's content and is kept whole."""
        if read_error is not None:
            context, exc = _read_failure(uri, read_error, detail, with_frames)
        else:
            context, exc = _reportable_url(uri) + detail, parse_error
        self.report.warning(title=title, message=message, context=context, exc=exc)
        self.report.files_skipped.append(_reportable_url(uri))

    def _warn_unknown_fields(self, raw_dict: dict, source_uri: str) -> None:
        """Walk the raw YAML dict and classify keys not declared on the model.

        Three-way classification per key:
          1. Declared on the model — parsed; recurse into known list shapes.
          2. Spec-valid but unmapped (`KNOWN_UNMAPPED_*`) — collected and
             reported once per file as an info, NOT a warning: the field is
             legitimate ODCS that this source deliberately does not map. Keys
             the model reads but no mapping uses (`READ_BUT_UNMAPPED_*`) are
             reported the same way.
          3. Genuinely unknown — a per-field warning. Pydantic's
             `extra="ignore"` silently drops these, and a silent drop of a
             typo'd field is a footgun.
        """
        spec_ignored: List[str] = []

        def walk(node: object, model_cls: type[BaseModel], path_hint: str) -> None:
            if not isinstance(node, dict):
                return
            allowed = _model_field_keys(model_cls)
            known_unmapped = _KNOWN_UNMAPPED_BY_MODEL.get(model_cls, frozenset())
            read_unmapped = _READ_BUT_UNMAPPED_BY_MODEL.get(model_cls, frozenset())
            child_models = _CHILD_MODEL_BY_KEY.get(model_cls, {})
            for key, value in node.items():
                if key not in allowed:
                    if key in known_unmapped:
                        spec_ignored.append(f"{path_hint}.{key}")
                        continue
                    self.report.unknown_fields_count += 1
                    self.report.warning(
                        title="Unknown ODCS field",
                        message="Field is not recognized; check spelling or version compatibility",
                        context=f"{_reportable_url(source_uri)}: {path_hint}.{key} (model={model_cls.__name__})",
                    )
                    continue
                if key in read_unmapped or (
                    model_cls is ODCSSchemaObject
                    and key == "id"
                    and not self._schema_entry_id_used
                ):
                    spec_ignored.append(f"{path_hint}.{key}")
                if (
                    model_cls is ODCSContract
                    and key == "team"
                    and isinstance(value, dict)
                ):
                    # v3.1 canonical team object; the list form is handled by
                    # the generic recursion below.
                    walk(value, ODCSTeam, f"{path_hint}.team")
                    continue
                child_cls = (
                    ODCSAuthoritativeDefinition
                    if key == "authoritativeDefinitions"
                    else child_models.get(key)
                )
                if child_cls is not None and isinstance(value, list):
                    for i, item in enumerate(value):
                        walk(item, child_cls, f"{path_hint}.{key}[{i}]")
                elif key == "context" and isinstance(value, dict):
                    # `context` is the one child object; a child list given as
                    # a map is already reported by schema validation.
                    walk(value, ODCSContext, f"{path_hint}.{key}")

        walk(raw_dict, ODCSContract, "<root>")
        # One entry per field, not per column: `properties[3].unique` and
        # `properties[7].unique` are the same unmapped field.
        spec_ignored = list(
            dict.fromkeys(re.sub(r"\[\d+\]", "[*]", path) for path in spec_ignored)
        )
        if spec_ignored:
            self.report.spec_fields_ignored.extend(spec_ignored)
            self.report.info(
                title="ODCS contract uses spec fields DataHub does not map",
                message=(
                    "These fields are valid ODCS but are not mapped to DataHub "
                    "aspects by this source (e.g. pricing, relationships). They "
                    "are ignored."
                ),
                context=f"{_reportable_url(source_uri)}: {', '.join(spec_ignored)}",
            )

    def _urn_exists_in_graph(self, urn: str) -> Optional[bool]:
        """Best-effort, cached existence check for any URN.

        Returns None when no graph is attached (file sink). Lookup errors fail
        OPEN (return True) so a flaky GMS never changes emission behavior.
        One lookup per unique URN per run.
        """
        graph = self.ctx.graph
        if graph is None:
            return None
        cached = self._urn_exists_cache.get(urn)
        if cached is not None:
            return cached
        try:
            exists = bool(graph.exists(urn))
        except Exception as e:
            self.report.warning(
                title="Could not verify URN existence",
                message="Graph lookup failed; assuming the entity exists (fail-open).",
                context=urn,
                exc=e,
            )
            # Record the fail-open so callers never tally it as verified.
            self._urn_verify_failed.add(urn)
            exists = True
        self._urn_exists_cache[urn] = exists
        return exists

    def _physical_urn_exists(self, urn: str) -> bool:
        exists = self._urn_exists_in_graph(urn)
        if exists is None:
            # No graph: emit without verification.
            return True
        if urn in self._urn_verify_failed:
            # Assumed-present due to a lookup error, not actually confirmed.
            self.report.physical_urns_verify_failed += 1
        elif exists:
            self.report.physical_urns_verified += 1
        return exists

    def _existing_logical_parent(self, physical_urn: str) -> Optional[str]:
        """The logical URN a physical dataset is *already* linked to, if any.

        Best-effort, cached graph read of the persisted `logicalParent` aspect.
        Returns None when no graph is attached, when there is no existing link,
        or when the lookup fails — conflict detection is advisory and must
        never abort or alter emission. A failed lookup is reported, since it
        means a conflicting link could be overwritten unnoticed.
        """
        graph = self.ctx.graph
        if graph is None:
            return None
        if physical_urn in self._physical_parent_cache:
            return self._physical_parent_cache[physical_urn]
        if physical_urn in self._urn_verify_failed:
            # The existence check on the same endpoint already failed and
            # warned; skip a second call and a duplicate warning.
            self.report.physical_urns_link_check_failed += 1
            self._physical_parent_cache[physical_urn] = None
            return None
        target: Optional[str] = None
        try:
            existing = graph.get_aspect(physical_urn, LogicalParentClass)
        except Exception as e:
            # Reported once per URN: the result is cached.
            self.report.physical_urns_link_check_failed += 1
            self.report.warning(
                title="Could not read existing logicalParent link",
                message=(
                    "Graph lookup failed; the link is emitted without checking "
                    "whether it overwrites one to a different ODCS contract."
                ),
                context=physical_urn,
                exc=e,
            )
            existing = None
        if isinstance(existing, LogicalParentClass) and existing.parent is not None:
            target = existing.parent.destinationUrn
        self._physical_parent_cache[physical_urn] = target
        return target

    def _check_owner_resolution(
        self, mcps: List[MetadataChangeProposalWrapper], source_uri: str
    ) -> None:
        """Report-only: warn once per owner URN that does not resolve to an
        existing DataHub user/group. Owners are never dropped — contracts are
        routinely ingested before identity sync, and the reference becomes
        functional as soon as the user is provisioned.
        """
        for mcp in mcps:
            aspect = mcp.aspect
            if not isinstance(aspect, OwnershipClass):
                continue
            for owner in aspect.owners:
                if owner.owner in self._owners_warned:
                    continue
                if self._urn_exists_in_graph(owner.owner) is False:
                    self._owners_warned.add(owner.owner)
                    self.report.owners_unresolved += 1
                    self.report.warning(
                        title="Contract owner not found in DataHub",
                        message=(
                            "The ownership reference was emitted anyway and will "
                            "resolve once the user is provisioned. If your "
                            "identity source keys users differently, see "
                            "strip_owner_email_domain / owner_email_domain."
                        ),
                        context=f"file={_reportable_url(source_uri)} owner={owner.owner}",
                    )

    def _check_term_resolution(
        self, mcps: List[MetadataChangeProposalWrapper], source_uri: str
    ) -> None:
        """Report-only: warn once per field glossary term that does not exist.

        ODCS never creates terms; the reference resolves once the term exists.
        """
        for mcp in mcps:
            if not isinstance(mcp.aspect, SchemaMetadataClass):
                continue
            for schema_field in mcp.aspect.fields:
                terms = schema_field.glossaryTerms
                for term in terms.terms if terms else []:
                    if term.urn in self._terms_warned:
                        continue
                    if self._urn_exists_in_graph(term.urn) is False:
                        self._terms_warned.add(term.urn)
                        self.report.warning(
                            title="Glossary term not found in DataHub",
                            message=(
                                "The field's term reference was emitted anyway and "
                                "will resolve once the term exists; ODCS does not "
                                "create terms."
                            ),
                            context=(
                                f"file={_reportable_url(source_uri)} field={schema_field.fieldPath} "
                                f"term={term.urn}"
                            ),
                        )

    def _process_file(self, file_path: pathlib.Path) -> Iterable[MetadataWorkUnit]:
        self.report.contracts_scanned += 1
        loaded = self._load_yaml(file_path)
        if loaded is None:
            self.report.contracts_skipped += 1
            return
        raw_text, raw_dict = loaded
        yield from self._process_document(
            raw_dict,
            raw_text,
            source_uri=str(file_path),
            source_file=file_path.name,
            odcs_file=self._odcs_file(file_path),
            from_checkout=self._in_checkout(file_path),
        )

    def _process_uri(self, uri: str) -> Iterable[MetadataWorkUnit]:
        self.report.contracts_scanned += 1
        self.report.remote_files_scanned += 1
        if is_http_uri(uri) and _has_ambiguous_userinfo(uri):
            # Not fetched: the host it would go to, and the link written for
            # it, could be part of the password.
            self._skip_remote_file(
                uri,
                title="Skipped ODCS contract URLs whose host can't be told safely",
                message=_AMBIGUOUS_URL_MESSAGE,
            )
            self.report.contracts_skipped += 1
            return
        loaded = self._load_remote_yaml(uri)
        if loaded is None:
            self.report.contracts_skipped += 1
            return
        raw_text, raw_dict = loaded
        yield from self._process_document(
            raw_dict,
            raw_text,
            source_uri=uri,
            source_file=_uri_basename(uri),
            odcs_file=_public_url(uri),
            from_checkout=False,
        )

    def _in_checkout(self, file_path: pathlib.Path) -> bool:
        return self._checkout_dir is not None and file_path.is_relative_to(
            self._checkout_dir
        )

    def _odcs_file(self, file_path: pathlib.Path) -> str:
        """The contract file as people know it: relative to the repository for a
        file in the git checkout, else to the configured path it was found
        under, never an absolute path on the machine that ran ingestion."""
        root = (
            self._checkout_dir
            if self._in_checkout(file_path)
            else self._path_roots.get(str(file_path))
        )
        if root is None:
            return file_path.name
        relative = pathlib.Path(os.path.relpath(file_path, root))
        return file_path.name if ".." in relative.parts else relative.as_posix()

    def _git_link_reference(self) -> Optional[GitInfo]:
        """`git_info` as the file links are built from: the repo without its
        credentials, query or fragment, and the branch percent-encoded like
        the file path. None, with a warning, when the repo URL can't be
        cleaned safely."""
        git_info = self.config.git_info
        if git_info is None:
            return None
        # url_subdir is cleared: the file path is already relative to the
        # repository, so a subdir copied from a dbt or LookML recipe would
        # appear twice.
        link_ref = git_info.model_copy(
            update={
                "repo": _public_url(git_info.repo),
                "branch": quote(git_info.branch, safe="/"),
                "url_subdir": None,
            }
        )
        for setting, url in (
            ("git_info.repo", git_info.repo),
            ("git_info.url_template", git_info.url_template or ""),
        ):
            if _git_url_may_hide_credentials(url):
                self.report.warning(
                    title="Could not link ODCS contracts to their files on the git host",
                    message=_AMBIGUOUS_URL_MESSAGE,
                    context=f"{setting}={_masked_url(url)}",
                )
                return None
        return link_ref

    def _link_to_checkout_branch(self, checkout_dir: pathlib.Path) -> None:
        """Without `git_info.branch`, the clone checks out the repository's
        default branch, which may not be `main`: links then use that branch."""
        git_info = self.config.git_info
        if (
            self._git_link_ref is None
            or git_info is None
            or git_info.branch_for_clone is not None
        ):
            return
        branch = _checkout_branch(checkout_dir)
        if branch is None:
            self.report.warning(
                title="ODCS contract links may point at the wrong branch",
                message="git_info.branch isn't set and the checkout's branch "
                f"couldn't be read, so links use `{git_info.branch}`. Set "
                "git_info.branch to the branch the contracts live on.",
                context=_reportable_url(git_info.repo),
            )
            return
        self._git_link_ref = self._git_link_ref.model_copy(
            update={"branch": quote(branch, safe="/")}
        )

    def _contract_source_link(
        self, file: str, source_uri: str, from_checkout: bool
    ) -> Optional[str]:
        """Where people can open the contract file: on the git host for a file
        in the checkout, as `git_info` builds the link (its branch, so the link
        doesn't change with every commit), or the URL of a remote contract."""
        if from_checkout:
            if self._git_link_ref is None:
                return None
            # Only credentials are removed from the built link: a url_template
            # may put the path or branch in the query or fragment.
            return _without_userinfo(
                self._git_link_ref.get_url_for_file_path(quote(file, safe="/"))
            )
        if is_http_uri(source_uri):
            return _public_url(source_uri)
        return None

    def _contract_source_detail(
        self, contract: ODCSContract, file: str, link: Optional[str]
    ) -> Dict[str, str]:
        """The contract's attribution `sourceDetail` on terms and descriptions.
        Nothing in it changes with a commit, so an unchanged contract rewrites
        nothing on the tables it touches."""
        detail = {"odcs.id": contract.id, "odcs.file": file}
        if contract.version:
            detail["odcs.version"] = contract.version
        if link:
            detail["odcs.url"] = link
        return detail

    def _link_to_source(
        self, wu: MetadataWorkUnit, link: Optional[str]
    ) -> MetadataWorkUnit:
        """Sets `externalUrl` to the contract file's link on the aspects this
        source owns (assertions, logical datasets and data contracts) when it
        is not already set, such as by a rule's `authoritativeDefinitions`."""
        mcp = wu.metadata
        if link is None or not isinstance(mcp, MetadataChangeProposalWrapper):
            return wu
        aspect = mcp.aspect
        if isinstance(aspect, AssertionInfoClass) or (
            isinstance(aspect, DatasetPropertiesClass)
            and (mcp.entityUrn or "").startswith(_LOGICAL_DATASET_URN_PREFIX)
        ):
            if not aspect.externalUrl:
                aspect.externalUrl = link
        elif (
            isinstance(aspect, DataContractPropertiesClass)
            and not aspect.externalUrl
            and self._server_has_contract_url()
        ):
            aspect.externalUrl = link
        return wu

    def _server_has_contract_url(self) -> bool:
        """Whether the DataHub server stores a data contract's `externalUrl`.
        Older servers reject the field, so it is only sent once the server's
        schema lists it; the contract's assertions carry the link either way."""
        if self._contract_url_supported is None:
            supported = False
            probed = True
            graph = self.ctx.graph
            if graph is not None:
                try:
                    supported = _schema_has(graph, _CONTRACT_URL_PROBE)
                except Exception as e:
                    # Not known whether the server has the field, so the info
                    # below, which says it hasn't, isn't given.
                    probed = False
                    self.report.warning(
                        title="Could not read DataHub's data contract fields",
                        message="Data contracts are written without a link to their "
                        "file this run; their assertions still have it.",
                        exc=e,
                    )
            if not supported and probed:
                self.report.info(
                    title="ODCS data contracts written without a link to their file",
                    message="The DataHub server (or a run without one) has no data "
                    "contract externalUrl, so it is left out; the contract's "
                    "assertions still link to the file.",
                )
            self._contract_url_supported = supported
        return self._contract_url_supported

    def _server_has_dataset_ai_context(self) -> Optional[bool]:
        """Whether the DataHub server stores AI context on datasets. Older
        servers reject the aspect there, so v3.2 `context` stays in the
        descriptions until the server's schema lists it. None when this run
        couldn't find out (no server, or the read failed): the context then
        goes into the descriptions too, since the file may be loaded into an
        older server, and AI context an earlier run wrote is left alone."""
        if not self._dataset_ai_context_read:
            self._dataset_ai_context_read = True
            graph = self.ctx.graph
            if graph is not None:
                try:
                    self._dataset_ai_context_supported = _schema_has(
                        graph, _DATASET_AI_CONTEXT_PROBE
                    )
                except Exception as e:
                    self.report.warning(
                        title="Could not read DataHub's dataset fields",
                        message="ODCS context is written into dataset "
                        "descriptions this run instead of their AI context, and "
                        "AI context an earlier run wrote is left as it is.",
                        exc=e,
                    )
        return self._dataset_ai_context_supported

    def _keep_earlier_ai_context(self, target: TermTarget) -> None:
        """Keeps the AI context an earlier run wrote when this run couldn't
        find out whether the server stores AI context on datasets, rather than
        clearing it, so it doesn't flip with connectivity; reported."""
        if (
            self._server_has_dataset_ai_context() is None
            and target in self._term_state.previous_targets()
        ):
            self._term_state.record(target)
            self.report.info(
                title="ODCS AI context left as it is",
                message="This run couldn't find out whether the DataHub server "
                "stores AI context on datasets, so the AI context an earlier run "
                "wrote stays until a run can.",
                context=f"entity={target.entity_urn} attribution={target.attribution}",
                log=False,
            )

    def _clears_ai_context_without_state(self) -> bool:
        """Whether AI context a contract stops giving is looked up to clear it,
        since no run state says where an earlier run wrote it: without stateful
        ingestion, or when its state couldn't be read. Always for a caller, whose
        checkpoint may be older than the targets in it. Only on a server this run
        found stores AI context on datasets."""
        self._term_state.previous_targets()  # Sets read_error when it fails.
        if (
            self._term_state.is_checkpointing_enabled()
            and self._term_state.read_error is None
        ):
            return False
        return bool(self._server_has_dataset_ai_context())

    def _context_kept_in_description(self, dataset_urn: str) -> None:
        self.report.ai_context_in_descriptions += 1
        self.report.info(
            title="ODCS context kept in descriptions",
            message="The DataHub server (or a run without one) has no AI context "
            "on datasets, so the contract's v3.2 `context` is written into the "
            "dataset's description.",
            context=dataset_urn,
            log=False,
        )

    def _usable_contract_stages(self) -> Optional[Set[str]]:
        """The lifecycle stage urns the DataHub server accepts on a data
        contract: those it lists whose entity types are unset (every type) or
        include dataContract. The server rejects any other stage, so none is
        sent; empty on a server without lifecycle stages. None when this run
        couldn't find out (no server, or the read failed)."""
        if not self._contract_stages_read:
            self._contract_stages_read = True
            graph = self.ctx.graph
            if graph is not None:
                stages: Set[str] = set()
                try:
                    result = graph.execute_graphql(
                        "{ listLifecycleStages { urn entityTypes } }"
                    )
                    for stage in (result or {}).get("listLifecycleStages") or []:
                        types = stage.get("entityTypes")
                        if types is None or "dataContract" in types:
                            stages.add(stage.get("urn"))
                    self._contract_stages = stages
                except Exception as e:
                    # A server without lifecycle stages has no such query.
                    if _is_unknown_field(e):
                        self._contract_stages = stages
                    else:
                        self.report.warning(
                            title="Could not read DataHub's lifecycle stages",
                            message="Lifecycle stages an earlier run set on ODCS "
                            "data contracts are left as they are this run, and "
                            "retired contracts' data contracts are kept.",
                            exc=e,
                        )
        return self._contract_stages

    def _contract_stages_unknown(self, context: str) -> bool:
        """Whether this run couldn't read the server's lifecycle stages (no
        server, or the read failed). Then a stage an earlier run set is left
        alone rather than cleared, so the metadata doesn't flip with
        connectivity; reported once."""
        if self._usable_contract_stages() is not None:
            return False
        if not self._unknown_stage_reported:
            self._unknown_stage_reported = True
            self.report.info(
                title="ODCS contracts' lifecycle stages left as they are",
                message="This run couldn't read DataHub's lifecycle stages (no "
                "DataHub connection, or the read failed), so it doesn't write the "
                "status of contracts whose ODCS status maps to a stage, and keeps "
                "retired contracts' data contracts. A run that can read them "
                "updates both.",
                context=f"first={context}",
                log=False,
            )
        return True

    def _contract_stage(self, contract: ODCSContract, context: str) -> Optional[str]:
        """The lifecycle stage to write for `contract`: the one its ODCS status
        maps to, if the server accepts it on data contracts."""
        wanted = contract_lifecycle_stage(contract)
        if wanted is None or not self._stage_usable(wanted, context):
            return None
        return wanted

    def _stage_usable(self, stage: str, context: str) -> bool:
        """Whether the server accepts `stage` on data contracts; reported once
        per stage when it doesn't."""
        if stage in (self._usable_contract_stages() or set()):
            return True
        if stage not in self._unusable_stages_reported:
            self._unusable_stages_reported.add(stage)
            fallback = (
                "retired contracts are soft-deleted instead"
                if stage == LIFECYCLE_STAGE_ARCHIVED
                else "these contracts get only their contract state"
            )
            self.report.info(
                title="ODCS contracts written without a lifecycle stage",
                message="The DataHub server doesn't accept this lifecycle stage on "
                "data contracts: it has no lifecycle stages, doesn't list this one, "
                "or the stage's entity types leave out dataContract. Add "
                "dataContract to the stage's entity types to use it.",
                context=f"stage={stage} fallback={fallback} first={context}",
                log=False,
            )
        return False

    def _process_document(
        self,
        raw_dict: dict,
        raw_text: str,
        *,
        source_uri: str,
        source_file: str,
        odcs_file: str,
        from_checkout: bool,
    ) -> Iterable[MetadataWorkUnit]:
        # Recorded before validation, so a skipped contract's server_overrides
        # aren't reported as naming no contract.
        raw_id = raw_dict.get("id")
        if isinstance(raw_id, int) and not isinstance(raw_id, bool):
            raw_id = str(raw_id)
        if isinstance(raw_id, str):
            self._contract_ids_read.add(raw_id.strip())
        if not self._validate(raw_dict, source_uri):
            self.report.contracts_skipped += 1
            return

        self._warn_unknown_fields(raw_dict, source_uri)

        try:
            contract = ODCSContract.model_validate(raw_dict)
        except ValidationError as e:
            self.report.warning(
                title="ODCS contract failed Pydantic validation",
                message="Could not coerce ODCS document into the expected model; skipping",
                context=f"{_reportable_url(source_uri)}: {e}",
            )
            self.report.contracts_skipped += 1
            return

        defaulted_roles = unmapped_owner_roles(contract)
        if defaulted_roles:
            self.report.owners_role_defaulted.extend(
                f"{contract.id}: {role_key}" for role_key in defaulted_roles
            )
            self.report.info(
                title="ODCS team roles mapped to Technical Owner",
                message=(
                    "These team roles have no DataHub ownership type mapping, so "
                    "their members were added as Technical Owners."
                ),
                context=f"{_reportable_url(source_uri)}: {', '.join(defaulted_roles)}",
            )
        unstorable_urls = unstorable_authoritative_definition_urls(contract)
        if unstorable_urls:
            self.report.warning(
                title="ODCS authoritativeDefinitions URLs skipped",
                message=(
                    "DataHub only stores absolute http, https, ftp or mailto links "
                    'that are valid URIs (no spaces or characters like | { } " < >), '
                    "so these authoritativeDefinitions URLs were not added as links."
                ),
                context=f"{_reportable_url(source_uri)}: {', '.join(unstorable_urls)}",
            )
        self._report_sla_and_support(contract, source_uri)
        self._report_lossy_mappings(raw_dict, contract, source_uri)

        self._contract_ids_read.add(contract.id.strip())
        overrides = physical_urn_overrides_for(contract, self.config)
        if overrides:
            schema_names = {entry.name for entry in contract.schema_ or []}
            unmatched = sorted(set(overrides) - schema_names)
            if unmatched:
                self.report.warning(
                    title="physical_urn_overrides keys match no schema entry",
                    message=(
                        "These override keys do not name any schema[] entry in "
                        "the contract — check for typos or renamed entries."
                    ),
                    context=f"file={_reportable_url(source_uri)} contract={contract.id} keys={unmatched}",
                )

        bindings = odcs_to_physical_bindings(contract, self.config)
        if not bindings:
            # No schema[] entries — nothing to emit.
            self.report.contracts_skipped += 1
            self.report.contracts_without_schema += 1
            self._contracts_without_bindings += 1
            return

        self.report.contracts_parsed += 1
        self._source_link = self._contract_source_link(
            odcs_file, source_uri, from_checkout
        )
        self._source_detail = self._contract_source_detail(
            contract, odcs_file, self._source_link
        )
        for wu in self._emit_bindings(
            contract, bindings, raw_text, source_uri, source_file
        ):
            yield self._link_to_source(wu, self._source_link)

    def _emit_bindings(
        self,
        contract: ODCSContract,
        bindings: List[PhysicalBinding],
        raw_text: str,
        source_uri: str,
        source_file: str,
    ) -> Iterable[MetadataWorkUnit]:
        # One binding == one ODCS schema entry.
        for binding in bindings:
            logical_name = odcs_to_logical_dataset_name(
                contract, binding.schema_entry, self.config
            )
            if not self.config.dataset_pattern.allowed(logical_name):
                self.report.report_dropped(logical_name)
                continue
            # Checked once, before the assertions, so a table the run reports
            # as missing is not written into their SQL. True without a check
            # when verify_physical_urns_exist is off.
            physical_usable = binding.physical_urn is not None and (
                not self.config.verify_physical_urns_exist
                or self._physical_urn_exists(binding.physical_urn)
            )
            bound_urn = (
                binding.physical_urn
                if self.config.bind_to_physical_dataset and physical_usable
                else None
            )
            target_urn = bound_urn or binding.logical_urn
            # A one-server contract describes exactly that table, so a logical
            # copy of it would be a dataset nobody browses. A failed lookup keeps
            # the assertions on the table, so their urns don't flip, but is not
            # proof the table exists, so the logical dataset stays too.
            emit_logical = (
                bound_urn is None
                or len(contract.servers or []) != 1
                or bound_urn in self._urn_verify_failed
            )
            column_paths = (
                self._physical_column_paths(binding, bound_urn, source_uri)
                if bound_urn is not None
                else None
            )
            if emit_logical:
                yield from self._emit_logical_dataset(
                    contract, binding, source_uri, source_file
                )
            if bound_urn is not None:
                self.report.physical_first_bindings += 1
                self._report_rules_without_id(contract, binding, source_uri)
            assertions = _ContractAssertions()
            # A retired contract checks nothing any more, so its assertions are
            # left for stale removal.
            retired = is_contract_retired(contract)
            if self.config.emit_assertions and not retired:
                assertions.quality_urns = yield from self._emit_assertions(
                    contract,
                    binding,
                    target_urn,
                    source_uri,
                    physical_usable,
                    column_paths,
                )
                assertions.freshness_urns = yield from self._emit_freshness_assertions(
                    contract, binding, target_urn
                )
            if self.config.emit_schema_assertion and not retired:
                assertions.schema_urn = yield from self._emit_schema_assertion(
                    contract, binding, target_urn, column_paths
                )
            # A retired contract gives no terms, so the end of the run removes
            # the ones an earlier run wrote.
            if not is_contract_retired(contract):
                yield from self._emit_governance_terms(
                    contract, binding, target_urn, bound_urn is not None, source_uri
                )
                if bound_urn is not None:
                    yield from self._emit_physical_description(
                        contract, binding, bound_urn
                    )
                if (
                    self.config.bind_to_physical_dataset
                    and binding.physical_urn in self._urn_verify_failed
                ):
                    # The table could not be checked, so terms an earlier run
                    # wrote on it stay until a run can see it again.
                    self._keep_physical_terms(
                        self._terms_attribution_urn(contract, binding),
                        binding.physical_urn,
                    )
            physical_urn = yield from self._emit_logical_parent(
                contract, binding, source_uri, physical_usable, emit_link=emit_logical
            )
            yield from self._emit_contracts(
                contract,
                binding,
                physical_urn,
                bound_urn is not None,
                raw_text,
                source_uri,
                assertions,
            )
            self._record_data_product_asset(contract, binding, source_uri)
            if not emit_logical:
                if is_contract_deprecated_or_retired(contract):
                    self.report.info(
                        title="ODCS contract status not shown for a physically bound contract",
                        message="Deprecated and retired contracts mark their logical "
                        "dataset deprecated, and a one-server contract bound to its "
                        "physical table has none; DataHub never deprecates the "
                        "physical table itself.",
                        context=f"file={_reportable_url(source_uri)} contract={contract.id} "
                        f"status={contract.status}",
                        log=False,
                    )
                if self.config.emit_domain_association and contract.domain:
                    self.report.info(
                        title="ODCS domain not set for a physically bound contract",
                        message="Domains are only set on logical datasets, and a "
                        "one-server contract bound to its physical table has none.",
                        context=f"file={_reportable_url(source_uri)} contract={contract.id}",
                        log=False,
                    )
                continue
            # Best-effort, opt-in feature: a failure here must not drop the rest
            # of the file, whose skipped datasets stale-removal would then delete.
            try:
                yield from self._emit_domain_association(
                    contract, binding.logical_urn, source_uri
                )
            except Exception as e:
                self.report.warning(
                    title="Failed to set Domain on ODCS dataset",
                    message="The dataset's domain was left unchanged; the rest of "
                    "the run is unaffected.",
                    context=f"file={_reportable_url(source_uri)} contract={contract.id} "
                    f"dataset={binding.logical_urn}",
                    exc=e,
                )

    def _report_rules_without_id(
        self, contract: ODCSContract, binding: PhysicalBinding, source_uri: str
    ) -> None:
        unnamed = [
            rule.name or f"{scope}:{column or binding.schema_entry.name}"
            for rule, column, scope in iter_schema_rules(binding.schema_entry)
            if not rule.id
        ]
        if unnamed:
            self.report.warning(
                title="ODCS quality rules without an id on a physically bound contract",
                message="These assertions are keyed on what each rule checks, so a "
                "rename or reorder keeps their history but changing the check "
                "starts a new one. Give each rule an `id` to keep one history "
                "through any edit.",
                context=f"file={_reportable_url(source_uri)} contract={contract.id} "
                f"schema={binding.schema_entry.name} rules={', '.join(unnamed)}",
            )

    def _emit_logical_dataset(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        source_uri: str,
        source_file: str,
    ) -> Iterable[MetadataWorkUnit]:
        schema_entry = binding.schema_entry
        logical_urn = binding.logical_urn
        self.report.logical_datasets_emitted += 1

        if logical_urn in self._seen_logical_urns:
            self.report.warning(
                title="Duplicate logical ODCS dataset URN",
                message=(
                    "Two ODCS schema entries resolved to the same logical "
                    "dataset URN; their aspects collide (last-writer-wins). "
                    "Use distinct contract `id`/schema names or set "
                    "logical_dataset_name_template to include {contract_version}."
                ),
                context=f"file={_reportable_url(source_uri)} urn={logical_urn}",
            )
        self._seen_logical_urns.add(logical_urn)

        ai_context = dataset_ai_context(contract, schema_entry)
        use_ai_context = ai_context is not None and bool(
            self._server_has_dataset_ai_context()
        )
        if ai_context is not None and not use_ai_context:
            self._context_kept_in_description(logical_urn)
        logical_mcps, unmapped_types = odcs_to_logical_dataset_mcps(
            contract=contract,
            schema_entry=schema_entry,
            logical_urn=logical_urn,
            source_file=source_file,
            tag_prefix=self.config.tag_prefix,
            replicate_contract_metadata=self.config.replicate_contract_metadata,
            strip_owner_email_domain=self.config.strip_owner_email_domain,
            owner_email_domain=self.config.owner_email_domain,
            classification_terms=self.config.classification_glossary_term_mapping,
            context_in_description=not use_ai_context,
        )
        self._check_owner_resolution(logical_mcps, source_uri)
        self._check_term_resolution(logical_mcps, source_uri)
        # Only an active contract lifts the deprecation an earlier deprecated or
        # retired version set; a draft, a typo or no status at all does not.
        deprecation = dataset_deprecation(contract, schema_entry)
        # Only a deprecated or retired contract's deprecation can be lifted by
        # an active one; a schema entry's own `deprecated: true` stands.
        if is_contract_deprecated_or_retired(contract):
            self._deprecated_this_run.add(logical_urn)
        elif deprecation is not None and deprecation.deprecated:
            self._deprecated_by_flag.add(logical_urn)
        elif is_contract_active(contract):
            self._deprecations_to_check.setdefault(logical_urn, []).append(contract)
        attribution = self._terms_attribution_urn(contract, binding)
        # Field URN -> synonyms written into the field's description instead.
        synonyms_in_descriptions: Dict[str, List[str]] = {}
        resolved: List[MetadataChangeProposalWrapper] = []
        for mcp in logical_mcps:
            is_field = guess_entity_type(mcp.entityUrn or "") == "schemaField"
            if is_field and isinstance(mcp.aspect, AiContextClass):
                field_ai, in_description = self._field_ai_context(
                    mcp.entityUrn or "", mcp.aspect, attribution, source_uri
                )
                if in_description:
                    synonyms_in_descriptions[mcp.entityUrn or ""] = list(
                        mcp.aspect.synonyms or []
                    )
                if field_ai is None:
                    continue
                mcp.aspect = field_ai
            resolved.append(mcp)
        for mcp in resolved:
            is_field = guess_entity_type(mcp.entityUrn or "") == "schemaField"
            if synonyms_in_descriptions and isinstance(mcp.aspect, SchemaMetadataClass):
                for field in mcp.aspect.fields:
                    synonyms = synonyms_in_descriptions.get(
                        make_schema_field_urn(logical_urn, field.fieldPath)
                    )
                    if synonyms:
                        field.description = field_description_with_synonyms(
                            field.description, synonyms
                        )
                        self.report.column_synonyms_in_descriptions += 1
            # Field-level aspects (v3.2 deprecation/aiContext) are not
            # primary-source: a schemaField URN in the checkpoint would be
            # soft-deleted once a later contract drops the flag.
            yield mcp.as_workunit(is_primary_source=not is_field)
        yield from self._emit_logical_ai_context(
            contract, binding, ai_context, use_ai_context
        )
        for unmapped in unmapped_types:
            self.report.schema_type_fallbacks.append(
                f"{contract.id}/{schema_entry.name}: {unmapped}"
            )

    def _report_sla_and_support(self, contract: ODCSContract, source_uri: str) -> None:
        unmapped_slas = unmapped_sla_properties(
            contract, retention_mapped=bool(self.config.retention_glossary_terms)
        )
        if unmapped_slas:
            self.report.spec_fields_ignored.extend(
                f"<root>.slaProperties[property={p}]" for p in unmapped_slas
            )
            self.report.info(
                title="ODCS SLA properties DataHub does not map",
                message=(
                    "Only `latency` SLAs (to freshness assertions) and, with "
                    "`retention_glossary_terms`, `retention` SLAs are mapped; these SLA "
                    "properties are ignored."
                ),
                context=f"{_reportable_url(source_uri)}: {', '.join(unmapped_slas)}",
            )
        if self.config.emit_assertions:
            self._report_latency_slas(contract, source_uri)
        unresolved_terms = unresolved_term_references(
            contract, self.config.classification_glossary_term_mapping
        )
        if unresolved_terms:
            self.report.warning(
                title="ODCS glossary term references skipped",
                message=(
                    "A term reference may hold only letters, digits, whitespace, "
                    "`_`, `-`, `.` and `:` (with text on both sides of each `:`), "
                    "so these were not mapped to glossary terms."
                ),
                context=f"{_reportable_url(source_uri)}: {', '.join(unresolved_terms)}",
            )
        self._report_governance_term_gaps(contract, source_uri)
        unlinked = unlinked_support_channels(contract)
        if unlinked:
            self.report.info(
                title="ODCS support channels without a link",
                message=(
                    "Support channels are added as links; these have no URL DataHub "
                    "can store, so they were not added."
                ),
                context=f"{_reportable_url(source_uri)}: {', '.join(unlinked)}",
            )

    def _report_governance_term_gaps(
        self, contract: ODCSContract, source_uri: str
    ) -> None:
        if self.config.classification_glossary_term_mapping:
            unmapped = unmapped_classifications(
                contract, self.config.classification_glossary_term_mapping
            )
            if unmapped:
                self.report.warning(
                    title="ODCS classifications missing from the glossary term mapping",
                    message="These values were mapped to `classification-<value>` "
                    "terms instead.",
                    context=f"{_reportable_url(source_uri)}: {', '.join(unmapped)}",
                )
        if self.config.retention_glossary_terms:
            unmapped = unmapped_retention_slas(
                contract, self.config.retention_glossary_terms
            )
            if unmapped:
                self.report.warning(
                    title="ODCS retention SLAs without a retention term",
                    message="Each needs a value in days, weeks, months or years "
                    "at least as large as the smallest `retention_glossary_terms` "
                    "entry, on a table of the contract.",
                    context=f"{_reportable_url(source_uri)}: {', '.join(unmapped)}",
                )

    def _report_latency_slas(self, contract: ODCSContract, source_uri: str) -> None:
        # Once per contract: a contract-wide SLA applies to every table.
        unconvertible = unconvertible_latency_slas(contract)
        if unconvertible:
            self.report.warning(
                title="ODCS latency SLA not converted to a freshness assertion",
                message=(
                    "A freshness assertion needs a whole, positive `value` and a "
                    "`unit` of min, h, d, w, mo or y (or their spelled-out forms)."
                ),
                context=f"{_reportable_url(source_uri)}: {'; '.join(unconvertible)}",
            )
        duplicates = duplicate_latency_slas(contract)
        if duplicates:
            self.report.warning(
                title="Duplicate ODCS latency SLA skipped",
                message=(
                    "These latency SLAs share an `id`, or an element and driver, "
                    "with an earlier one on the same table; only the first became an assertion there."
                ),
                context=f"{_reportable_url(source_uri)}: {'; '.join(duplicates)}",
            )
        unplaced = unplaced_sla_entries(contract)
        if unplaced:
            self.report.warning(
                title="ODCS latency SLA matches no table",
                message=(
                    "The SLA's element names no table or column of the contract, "
                    "so no freshness assertion was created for it."
                ),
                context=f"{_reportable_url(source_uri)}: {'; '.join(unplaced)}",
            )

    def _report_lossy_mappings(
        self, raw_dict: dict, contract: ODCSContract, source_uri: str
    ) -> None:
        """Report contract content that parses but does not reach DataHub as written."""
        self._report_dropped_values(raw_dict, contract, source_uri)
        self._report_variables_in_rules(contract, source_uri)

    def _report_dropped_values(
        self, raw_dict: dict, contract: ODCSContract, source_uri: str
    ) -> None:
        dropped: List[str] = []

        def check(raw: object, parsed: BaseModel, path: str) -> None:
            if not isinstance(raw, dict):
                return
            for key in LENIENT_FIELDS_BY_MODEL.get(type(parsed), ()):
                raw_value = raw.get(key)
                if raw_value is None:
                    continue
                value = getattr(parsed, key)
                if value is None:
                    dropped.append(f"{path}.{key}")
                elif isinstance(value, BaseModel):
                    check(raw_value, value, f"{path}.{key}")
                elif isinstance(raw_value, list) and isinstance(value, list):
                    if len(value) < len(raw_value):
                        dropped.append(
                            f"{path}.{key} ({len(raw_value) - len(value)} of "
                            f"{len(raw_value)} entries)"
                        )
                    for i, item in enumerate(raw_value):
                        # Each entry is re-validated alone so it lines up with
                        # what the list validator kept from it. That holds while
                        # the lenient list validators judge each entry on its own.
                        single = getattr(
                            type(parsed).__pydantic_validator__.validate_assignment(
                                parsed.model_copy(), key, [item]
                            ),
                            key,
                        )
                        if single and isinstance(single[0], BaseModel):
                            check(item, single[0], f"{path}.{key}[{i}]")
            raw_props = raw.get("properties")
            props = getattr(parsed, "properties", None) or []
            if isinstance(raw_props, list):
                for i, (raw_prop, prop) in enumerate(
                    zip(raw_props, props, strict=False)
                ):
                    check(raw_prop, prop, f"{path}.properties[{i}]")

        check(raw_dict, contract, "<root>")
        raw_schema = raw_dict.get("schema")
        if isinstance(raw_schema, list):
            for i, (raw_entry, entry) in enumerate(
                zip(raw_schema, contract.schema_ or [], strict=False)
            ):
                check(raw_entry, entry, f"<root>.schema[{i}]")
        if dropped:
            self.report.warning(
                title="ODCS values dropped as off-spec",
                message=(
                    "These values do not match the spec's type and were not "
                    "mapped; the rest of the contract was ingested."
                ),
                context=f"{_reportable_url(source_uri)}: {', '.join(dropped)}",
            )

    def _report_unreplaced_object_placeholder(
        self, binding: PhysicalBinding, source_uri: str, reason: str
    ) -> None:
        if binding.refusal_kind is RefusalKind.EXPLICITLY_UNBOUND:
            return
        schema_entry = binding.schema_entry
        if any(
            rule.query and has_object_placeholder(rule.query)
            for rule, _, _ in iter_schema_rules(schema_entry)
        ):
            self.report.warning(
                title="ODCS quality rule table placeholder not replaced",
                message=(
                    "{object} in the schema entry's SQL rules stays as written "
                    "because the entry has no usable physical table."
                ),
                context=f"{_reportable_url(source_uri)}: {schema_entry.name}: {reason}",
            )

    def _report_variables_in_rules(
        self, contract: ODCSContract, source_uri: str
    ) -> None:
        found: List[str] = []
        for entry in contract.schema_ or []:
            for rule, column, _ in iter_schema_rules(entry):
                body = rule.query or rule.implementation
                text = body if isinstance(body, str) else json.dumps(body)
                # `${object}` in a query is the table placeholder, replaced
                # once bound (or reported as unbound), not a variable to
                # resolve. Only queries are substituted, so either placeholder
                # in `implementation` stays as written and is reported here, as
                # is a mistyped one such as `{object}}` that is never replaced.
                left = substitute_object_placeholder(text, "") if rule.query else text
                unresolved = VARIABLE_MARKER in left or has_object_reference(left)
                if body is not None and unresolved:
                    location = f"{entry.name}.{column}" if column else entry.name
                    found.append(f"{location}: {text}")
        if found:
            self.report.warning(
                title="ODCS quality rule contains an unresolved variable",
                message=(
                    "The rule is copied into its assertion as written; resolve the "
                    "variables before ingestion or the assertion cannot run."
                ),
                context=f"{_reportable_url(source_uri)}: {'; '.join(found)}",
            )

    def _field_ai_context(
        self,
        field_urn: str,
        contract_ai: AiContextClass,
        attribution: str,
        source_uri: str,
    ) -> Tuple[Optional[AiContextClass], bool]:
        """The column's AI context to write, if any, and whether the contract's
        synonyms go into the column's description instead.

        A column's AI context has one author, like a table's. The contract
        writes its synonyms there, attributed to it, when the column has none
        or only what this contract wrote: attributed to it, or unattributed
        synonyms alone, which earlier versions wrote and replaced every run.
        Context another source wrote is left as is, and the synonyms go into
        the column's description, which the contract writes; so do they when
        the column's AI context can't be read. Without a graph the aspect is
        written whole, unless it would be empty: loaded later, an empty aspect
        would erase that context.
        """
        synonyms = list(contract_ai.synonyms or [])
        graph = self.ctx.graph
        if graph is None:
            if not self._ai_context_unmerged_reported:
                self._ai_context_unmerged_reported = True
                self.report.info(
                    title="ODCS synonyms written as whole AI context aspects",
                    message=(
                        "No DataHub connection, so a field's existing AI context "
                        "cannot be read; the aspect is written with only the "
                        "contract's synonyms, replacing instructions and examples."
                    ),
                    context=source_uri,
                )
            if not synonyms:
                return None, False
            return (
                AiContextClass(
                    synonyms=synonyms,
                    attribution=self._ai_context_attribution(attribution),
                ),
                False,
            )
        context = f"entity={field_urn} attribution={attribution}"
        try:
            existing = graph.get_aspect(field_urn, AiContextClass)
        except Exception as e:
            self.report.ai_context_merge_skipped += 1
            self.report.warning(
                title="Could not read a column's AI context; ODCS synonyms kept in "
                "its description",
                message="The contract's synonyms were written into the column's "
                "description instead, so AI context from other sources is not "
                "overwritten. Synonyms an earlier run wrote there stay until a run "
                "can read it.",
                context=context,
                exc=e,
            )
            return None, bool(synonyms)
        if existing is None or _ai_context_is_empty(existing):
            if not synonyms:
                # Nothing to clear: skip writing an empty aspect.
                return None, False
            return (
                AiContextClass(
                    synonyms=synonyms,
                    attribution=self._ai_context_attribution(attribution),
                ),
                False,
            )
        stated_by = _ai_context_stated_by(existing)
        if stated_by == attribution or (
            stated_by is None and not _has_contract_context(existing)
        ):
            if stated_by is None and existing.synonyms != synonyms:
                self.report.info(
                    title="ODCS replaced a column's unattributed synonyms",
                    message="Earlier versions of this source wrote a column's "
                    "synonyms without attribution, so they are taken as the "
                    "contract's: replaced by its synonyms and attributed to it.",
                    context=f"{context} replaced={existing.synonyms}",
                    log=False,
                )
            existing.synonyms = synonyms
            existing.attribution = (
                None
                if _ai_context_is_empty(existing)
                else self._ai_context_attribution(attribution)
            )
            return existing, False
        if synonyms and stated_by is None:
            # Likely written before attribution existed, possibly with synonyms
            # earlier versions of this source merged in; it stays that way on
            # every run, so it is reported, not warned about.
            self.report.info(
                title="Column has unattributed AI context; ODCS synonyms kept in "
                "its description",
                message="The column's AI context has instructions or examples and "
                "no attribution, as AI context written before attribution existed "
                "does, so it was left as is and the contract's synonyms went into "
                "the column's description. Synonyms an earlier version of this "
                "source merged into it stay there until it is removed.",
                context=context,
                log=False,
            )
        elif synonyms:
            self.report.warning(
                title="Column already has AI context from another source",
                message="The contract's synonyms were written into the column's "
                "description instead of its AI context, which another source "
                "stated. Remove that AI context to let the contract's synonyms "
                "take its place.",
                context=f"{context} stated_by={stated_by or 'unattributed'}",
            )
        elif existing.synonyms:
            self.report.info(
                title="ODCS synonyms not cleared from AI context another source wrote",
                message="The contract has no synonyms for the column now, and its "
                "AI context was stated by another source, so the synonyms in it "
                "were left as is.",
                context=f"{context} stated_by={stated_by or 'unattributed'}",
                log=False,
            )
        return None, bool(synonyms)

    def _terms_attribution_urn(
        self, contract: ODCSContract, binding: PhysicalBinding
    ) -> str:
        # Unique per contract and table, so each run replaces only the terms
        # this contract gave that table. Physical binding requires ID mode.
        if self.config.data_contract_urn is DataContractUrnMode.ID:
            return odcs_data_contract_id_urn(
                contract,
                binding.schema_entry,
                self.config.data_contract_urn_prefix,
            )
        return odcs_data_contract_urn(binding.logical_urn)

    def _emit_governance_terms(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        target_urn: str,
        on_physical: bool,
        source_uri: str,
    ) -> Iterable[MetadataWorkUnit]:
        # Patched under the contract's attribution, so terms from people or
        # other sources are never touched.
        if not self.config.retention_glossary_terms and not on_physical:
            return
        attribution = self._terms_attribution_urn(contract, binding)
        if self.config.retention_glossary_terms:
            term = retention_term_urn(
                contract, binding.schema_entry, self.config.retention_glossary_terms
            )
            yield from self._term_workunits(
                target_urn,
                [term] if term else [],
                attribution,
                source_uri,
                # The logical dataset is ODCS's own, so its patch counts toward
                # its status and stale removal like its other aspects.
                primary=not on_physical,
            )
        if on_physical:
            yield from self._physical_field_terms(
                contract, binding, target_urn, attribution, source_uri
            )

    def _emit_physical_description(
        self, contract: ODCSContract, binding: PhysicalBinding, physical_urn: str
    ) -> Iterable[MetadataWorkUnit]:
        """The contract's description on the table it binds, as an entry
        attributed to the contract in `documentation`: descriptions from people
        or other sources, and the table's own, stay as they are."""
        attribution = self._terms_attribution_urn(contract, binding)
        context_in_description = yield from self._emit_physical_ai_context(
            contract, binding, physical_urn, attribution
        )
        description = dataset_description(
            contract, binding.schema_entry, include_context=context_in_description
        )
        patch = HasDocumentationPatch(physical_urn)
        if description:
            patch.add_documentation(
                DocumentationAssociationClass(
                    documentation=description,
                    attribution=MetadataAttributionClass(
                        time=0,
                        actor=ODCS_ACTOR,
                        source=attribution,
                        sourceDetail=dict(self._source_detail),
                    ),
                )
            )
            self._term_state.record(
                TermTarget(
                    entity_urn=physical_urn,
                    attribution=attribution,
                    aspect=DocumentationClass.ASPECT_NAME,
                )
            )
            self.report.physical_descriptions_written += 1
        else:
            # Removing an entry that is not there is a no-op on the server.
            patch.remove_documentation(attribution)
            written = TermTarget(
                entity_urn=physical_urn,
                attribution=attribution,
                aspect=DocumentationClass.ASPECT_NAME,
            )
            if written in self._term_state.previous_targets():
                # Removed here, so the end of the run doesn't remove it again.
                self._cleared_targets.add(written)
                self.report.info(
                    title="ODCS description removed",
                    message="The contract has no description now, so the one an "
                    "earlier run wrote to the table was removed.",
                    context=f"entity={physical_urn} attribution={attribution}",
                    log=False,
                )
        yield from self._patch_workunits(patch)

    def _emit_logical_ai_context(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        ai_context: Optional[AiContextClass],
        supported: bool,
    ) -> Iterable[MetadataWorkUnit]:
        """The contract's context as the logical dataset's AI context. ODCS owns
        that dataset, so the aspect is written whole; context an earlier run
        wrote is cleared once the contract has none."""
        target = TermTarget(
            entity_urn=binding.logical_urn,
            attribution=self._terms_attribution_urn(contract, binding),
            aspect=_AI_CONTEXT,
        )
        if ai_context is not None:
            if supported:
                ai_context.attribution = self._ai_context_attribution(
                    target.attribution
                )
                self._term_state.record(target)
                self.report.ai_context_written += 1
                yield MetadataChangeProposalWrapper(
                    entityUrn=binding.logical_urn, aspect=ai_context
                ).as_workunit()
            else:
                self._keep_earlier_ai_context(target)
        elif target in self._term_state.previous_targets():
            yield from self._clear_ai_context(
                target,
                primary=True,
                reason="The contract has no context now, so the AI context an "
                "earlier run wrote was cleared.",
            )
        elif self._clears_ai_context_without_state():
            yield from self._clear_ai_context(
                target,
                primary=True,
                reason="The contract has no context now, so the AI context "
                "attributed to it was cleared.",
                attributed_only=True,
            )

    def _emit_physical_ai_context(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        physical_urn: str,
        attribution: str,
    ) -> Generator[MetadataWorkUnit, None, bool]:
        """Writes the contract's context as the bound table's AI context, when
        the table has none, or only what this contract wrote. Returns whether
        the context goes into the contract's description entry instead: it is
        attributed to the contract there, so nothing is lost or unattributed."""
        ai_context = dataset_ai_context(contract, binding.schema_entry)
        target = TermTarget(
            entity_urn=physical_urn, attribution=attribution, aspect=_AI_CONTEXT
        )
        written_before = target in self._term_state.previous_targets()
        if ai_context is None:
            if written_before:
                yield from self._clear_ai_context(
                    target,
                    primary=False,
                    reason="The contract has no context now, so the AI context an "
                    "earlier run wrote was cleared.",
                )
            elif self._clears_ai_context_without_state():
                yield from self._clear_ai_context(
                    target,
                    primary=False,
                    reason="The contract has no context now, so the AI context "
                    "attributed to it was cleared.",
                    attributed_only=True,
                )
            return False
        if not self._server_has_dataset_ai_context():
            self._keep_earlier_ai_context(target)
            self._context_kept_in_description(physical_urn)
            return True
        context = f"entity={physical_urn} attribution={attribution}"
        writer = self._ai_context_writers.get(physical_urn)
        if writer is not None and writer != attribution:
            # Another contract wrote it this run, before the server has it.
            self._report_ai_context_conflict(physical_urn, context)
            return True
        graph = self.ctx.graph
        assert graph is not None  # The server was probed through it.
        try:
            existing = graph.get_aspect(physical_urn, AiContextClass)
        except Exception as e:
            self.report.ai_context_merge_skipped += 1
            self.report.ai_context_in_descriptions += 1
            self.report.warning(
                title="Could not read a table's AI context; ODCS context kept in "
                "its description",
                message="The contract's context was written into its description "
                "entry instead, so AI context from other sources is not "
                "overwritten.",
                context=context,
                exc=e,
            )
            if written_before:
                # The earlier context stays on the table until a run can read it.
                self._term_state.record(target)
            return True
        stated_by = _ai_context_stated_by(existing) if existing is not None else None
        if (
            existing is not None
            and stated_by is not None
            and self._ai_context_cleared.get(physical_urn) == stated_by
        ):
            # This run cleared that contract's context here, which the server
            # may not show yet: decide on the AI context as the clear leaves it.
            existing = _without_contract_context(existing)
            stated_by = None
        # Unattributed context is someone else's: every ODCS write of a table's
        # AI context is attributed. Unless it is the contract's, unchanged.
        own = stated_by == attribution or (
            stated_by is None
            and existing is not None
            and _contract_context_fields(existing)
            == _contract_context_fields(ai_context)
        )
        if (
            writer is None
            and existing is not None
            and not _ai_context_is_empty(existing)
            and not own
        ):
            self._report_ai_context_conflict(
                physical_urn, f"{context} stated_by={stated_by or 'unattributed'}"
            )
            return True
        merged = existing if existing is not None else AiContextClass()
        merged.instructions = ai_context.instructions
        merged.customInstructions = ai_context.customInstructions
        merged.examples = ai_context.examples
        merged.attribution = self._ai_context_attribution(attribution)
        self._term_state.record(target)
        self._ai_context_writers[physical_urn] = attribution
        self.report.ai_context_written += 1
        yield MetadataChangeProposalWrapper(
            entityUrn=physical_urn, aspect=merged
        ).as_workunit(is_primary_source=False)
        return False

    def _ai_context_attribution(self, attribution: str) -> MetadataAttributionClass:
        return MetadataAttributionClass(
            time=0,
            actor=ODCS_ACTOR,
            source=attribution,
            sourceDetail=dict(self._source_detail),
        )

    def _report_ai_context_conflict(self, physical_urn: str, context: str) -> None:
        self.report.ai_context_conflicts += 1
        self.report.ai_context_in_descriptions += 1
        self.report.warning(
            title="Table already has AI context from another source",
            message="The contract's context was written into its description entry "
            "instead of the table's AI context, which another source (or another "
            "contract) stated. Remove that AI context to let the contract's take its "
            "place.",
            context=context,
        )

    def _clear_ai_context(
        self,
        target: TermTarget,
        primary: bool,
        reason: str,
        attributed_only: bool = False,
    ) -> Iterable[MetadataWorkUnit]:
        """Clears the contract's context from an entity's AI context, keeping
        what other sources wrote there (synonyms). A target whose AI context
        can't be read stays in the state, so a later run clears it. With
        `attributed_only`, when no run state says the contract wrote it, only
        AI context attributed to the contract is cleared, and AI context that
        isn't goes unreported: most entities have none of the contract's. One
        that can't be read isn't recorded then, as ODCS may never have written it."""
        context = f"entity={target.entity_urn} attribution={target.attribution}"
        writer = self._ai_context_writers.get(target.entity_urn)
        if writer is not None and writer != target.attribution:
            # That write replaced this contract's context; clearing after it
            # would erase the other contract's.
            self._cleared_targets.add(target)
            self.report.info(
                title="ODCS AI context left to the contract that wrote it this run",
                message="Another contract wrote this table's AI context this run, "
                "replacing the earlier contract's, so nothing was cleared and the "
                "target is no longer tracked.",
                context=f"{context} writer={writer}",
                log=False,
            )
            return
        graph = self.ctx.graph
        if graph is None:
            self._term_state.record(target)
            self.report.info(
                title="ODCS AI context not cleared: no DataHub connection",
                message="The entity's AI context can't be read without one, so the "
                "context an earlier run wrote stays until a run with a connection "
                "clears it.",
                context=context,
                log=False,
            )
            return
        try:
            existing = graph.get_aspect(target.entity_urn, AiContextClass)
        except Exception as e:
            if attributed_only:
                # Read on every table whose contract has no context, most of
                # which never had any: one warning, counted, not one per table.
                first = self.report.ai_context_unread_to_clear == 0
                self.report.ai_context_unread_to_clear += 1
                self.report.warning(
                    title="Could not read AI context to check whether to clear it",
                    message="When a contract has no context, and no run state says "
                    "whether it once wrote its table's AI context, that is read, "
                    "and cleared if it is attributed to the contract. These "
                    "tables' couldn't be read, so AI context the contract wrote "
                    "there, if any, stays until a later run can read it. "
                    "ai_context_unread_to_clear counts them.",
                    context=context,
                    exc=e if first else None,
                    log=first,
                )
                return
            self._term_state.record(target)
            self.report.warning(
                title="Could not read AI context to clear it",
                message="AI context an earlier ODCS run wrote there stays until a "
                "later run can read and clear it.",
                context=context,
                exc=e,
            )
            return
        self._cleared_targets.add(target)
        if existing is None or not _has_contract_context(existing):
            return
        stated_by = _ai_context_stated_by(existing)
        if attributed_only and stated_by != target.attribution:
            return
        if stated_by is None:
            # Every ODCS write of it is attributed, so whoever rewrote it
            # dropped the attribution; it may still hold the contract's old
            # context, but it can't be told apart from another source's.
            self.report.warning(
                title="ODCS AI context not cleared: it has no attribution now",
                message="The entity's AI context lost its attribution after this "
                "contract wrote it, so it was left as is and the target is no "
                "longer tracked. If it still holds the contract's old context, "
                "remove that by hand.",
                context=context,
            )
            return
        if stated_by != target.attribution:
            self.report.info(
                title="ODCS AI context not cleared: another source states it now",
                message="The entity's AI context was restated by another source "
                "after this contract wrote it, so it was left as is and the target "
                "is no longer tracked.",
                context=f"{context} stated_by={stated_by}",
                log=False,
            )
            return
        existing = _without_contract_context(existing)
        self._ai_context_cleared[target.entity_urn] = target.attribution
        self.report.ai_context_cleared += 1
        self.report.info(
            title="ODCS AI context cleared",
            message=reason,
            context=context,
            log=False,
        )
        yield MetadataChangeProposalWrapper(
            entityUrn=target.entity_urn, aspect=existing
        ).as_workunit(is_primary_source=primary)

    @staticmethod
    def _patch_workunits(patch: MetadataPatchProposal) -> Iterable[MetadataWorkUnit]:
        # Non-primary: these are patches onto entities other sources own.
        for mcp in patch.build():
            yield MetadataWorkUnit(
                id=MetadataWorkUnit.generate_workunit_id(mcp),
                mcp_raw=mcp,
                is_primary_source=False,
            )

    def _term_workunits(
        self,
        entity_urn: str,
        term_urns: List[str],
        attribution: str,
        source_uri: str,
        primary: bool = False,
    ) -> Iterable[MetadataWorkUnit]:
        # An empty list removes the terms this contract gave the entity before.
        self._warn_missing_terms(term_urns, entity_urn, source_uri)
        detail = dict(self._source_detail)
        self._term_state.record(
            TermTarget(entity_urn=entity_urn, attribution=attribution)
        )
        self.report.governance_terms_entities_patched += 1
        yield from self._term_patch_workunits(
            entity_urn, term_urns, attribution, detail, primary
        )

    @staticmethod
    def _term_patch_workunits(
        entity_urn: str,
        term_urns: List[str],
        attribution: str,
        detail: Optional[Dict[str, str]] = None,
        primary: bool = False,
    ) -> Iterable[MetadataWorkUnit]:
        # Non-primary unless on ODCS's own logical dataset: patches onto
        # entities other sources own must never mark them for stale removal.
        patch = HasTermsPatch(entity_urn).set_terms_for_source(
            term_urns, attribution, actor=ODCS_ACTOR, source_detail=detail
        )
        for mcp in patch.build():
            yield MetadataWorkUnit(
                id=MetadataWorkUnit.generate_workunit_id(mcp),
                mcp_raw=mcp,
                is_primary_source=primary,
            )

    def _warn_missing_terms(
        self, term_urns: List[str], entity_urn: str, source_uri: str
    ) -> None:
        for term_urn in term_urns:
            if term_urn in self._terms_warned:
                continue
            if self._urn_exists_in_graph(term_urn) is False:
                self._terms_warned.add(term_urn)
                self.report.warning(
                    title="Glossary term not found in DataHub",
                    message="The term was added anyway and will resolve once it "
                    "exists; ODCS does not create terms.",
                    context=f"file={_reportable_url(source_uri)} entity={entity_urn} term={term_urn}",
                )

    def _physical_field_terms(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        physical_urn: str,
        attribution: str,
        source_uri: str,
    ) -> Iterable[MetadataWorkUnit]:
        mapping = self.config.classification_glossary_term_mapping
        measures = measures_with_terms(binding.schema_entry, mapping)
        if measures:
            self.report.info(
                title="ODCS measure glossary terms not added to the physical table",
                message="A measure is an aggregate, not a column of the table, so "
                "the table gets none of its terms. The logical dataset's field "
                "carries them when the logical dataset is emitted.",
                context=f"file={_reportable_url(source_uri)} urn={physical_urn} "
                f"measures={', '.join(measures)}",
                log=False,
            )
        terms_by_path = physical_field_term_urns(binding.schema_entry, mapping)
        if not terms_by_path:
            return
        columns = self._physical_columns(physical_urn, source_uri)
        if columns is None:
            # Unread columns are not dropped ones: keep what an earlier run wrote.
            self._keep_physical_terms(attribution, physical_urn, columns_only=True)
            return
        unmatched = []
        # One patch per column: a second patch under the same attribution
        # would replace the first.
        terms_by_field: Dict[str, List[str]] = {}
        paths_by_field: Dict[str, List[str]] = {}
        for path, terms in terms_by_path.items():
            field_path = columns.match(path)
            if field_path is None:
                unmatched.append(path)
                continue
            merged = terms_by_field.setdefault(field_path, [])
            merged.extend(t for t in terms if t not in merged)
            paths_by_field.setdefault(field_path, []).append(path)
        for field_path, paths in paths_by_field.items():
            if len(paths) > 1:
                self.report.warning(
                    title="Several ODCS properties matched one physical column",
                    message="Their glossary terms were merged onto that column.",
                    context=f"file={_reportable_url(source_uri)} urn={physical_urn} "
                    f"column={field_path} properties={', '.join(paths)}",
                )
        for field_path, terms in terms_by_field.items():
            yield from self._term_workunits(
                make_schema_field_urn(physical_urn, field_path),
                terms,
                attribution,
                source_uri,
            )
        if unmatched:
            # An unmatched column may still be the one an earlier run wrote to;
            # the others' targets are decided as usual.
            self._keep_unmatched_column_terms(attribution, physical_urn, unmatched)
            self.report.warning(
                title="ODCS columns not matched on the physical table",
                message="Their glossary terms were not added. A column is matched "
                "by its physical name, exactly or else ignoring case when only one "
                "column fits.",
                context=f"file={_reportable_url(source_uri)} urn={physical_urn} "
                f"columns={', '.join(unmatched)}",
            )

    def _keep_unmatched_column_terms(
        self, attribution: str, physical_urn: str, unmatched: List[str]
    ) -> None:
        """Carries over the earlier targets on columns named like an unmatched
        path, ignoring case: one of them may be the column it matched before."""
        owner = _contract_urn_owner_prefix(attribution)
        column_prefix = f"urn:li:schemaField:({physical_urn},"
        folded = {path.casefold() for path in unmatched}
        for target in self._term_state.previous_targets():
            if not (
                target.attribution.startswith(owner)
                and target.entity_urn.startswith(column_prefix)
            ):
                continue
            try:
                field_path = SchemaFieldUrn.from_string(target.entity_urn).field_path
            except InvalidUrnError:
                continue
            simple = get_simple_field_path_from_v2_field_path(field_path)
            if simple.casefold() in folded:
                self._term_state.record(target)

    def _keep_physical_terms(
        self, attribution: str, physical_urn: str, columns_only: bool = False
    ) -> None:
        # Under any of this ODCS contract's keys: an entry that gained or
        # changed its id has its earlier terms under its old key.
        owner = _contract_urn_owner_prefix(attribution)
        self._term_state.keep_previous(owner, f"urn:li:schemaField:({physical_urn},")
        if not columns_only:
            self._term_state.keep_previous(owner, physical_urn)

    def _physical_columns(
        self, physical_urn: str, source_uri: str
    ) -> Optional["_PhysicalColumns"]:
        """The physical table's columns, or None when they cannot be read."""
        graph = self.ctx.graph
        if graph is None:
            self.report.warning(
                title="ODCS column terms need a DataHub connection",
                message="The physical table's columns cannot be read without one, "
                "so column glossary terms were not added to it.",
                context=f"file={_reportable_url(source_uri)} urn={physical_urn}",
            )
            return None
        columns = self._table_columns(physical_urn, source_uri)
        if physical_urn in self._table_columns_failed:
            # Already reported by the read.
            return None
        if columns is None:
            self.report.warning(
                title="Physical table has no schema in DataHub",
                message="Column glossary terms were not added to it. Ingest the "
                "table's schema first.",
                context=f"file={_reportable_url(source_uri)} urn={physical_urn}",
            )
        return columns

    def _remove_dropped_terms(self) -> Iterable[MetadataWorkUnit]:
        """Removes the terms and descriptions an earlier run wrote to targets
        this run did not write to: a dropped column or contract, a retired
        contract, or a table no longer bound."""
        # A description this run cleared is gone already, so no keep of the
        # table it was on (a check that failed, a skipped file) records it again.
        for target in self._cleared_targets:
            self._term_state.forget(target)
        if not self._term_state.tracks_targets():
            if (
                self.report.governance_terms_entities_patched
                or self.report.physical_descriptions_written
                or self.report.ai_context_written
            ):
                self.report.info(
                    title="ODCS glossary terms and descriptions are only removed with "
                    "stateful ingestion",
                    message="Terms, descriptions and AI context a contract stops "
                    "giving are replaced or cleared on each run, but those on a "
                    "column, table or contract the run no longer reads stay until "
                    "stateful ingestion is enabled.",
                )
            return
        previous = self._term_state.previous_targets()
        if self._term_state.read_error is not None:
            # What an earlier run wrote is unknown, so none of it is removed.
            self.report.failure(
                title="Could not read the previous ODCS run's glossary terms",
                message="No glossary term, description or AI context an earlier run "
                "wrote was cleaned up at the end of this run. A description or AI "
                "context the contract cleared in this run was still removed.",
                context=str(self._term_state.job_id),
                exc=self._term_state.read_error,
            )
            self._term_state.discard_current()
            return
        if not previous and not (
            self.report.governance_terms_entities_patched
            or self.report.physical_descriptions_written
            or self.report.ai_context_written
        ):
            # Nothing to track, so no checkpoint is written for this job.
            return
        current = self._term_state.recorded_targets()
        # A description cleared this run is removed already, so it is neither
        # removed again nor carried over.
        dropped = [
            target
            for target in previous
            if target not in current and target not in self._cleared_targets
        ]
        if not dropped:
            return
        if not self._term_state.saves_state():
            # With ignore_new_state this run's targets are not kept, so
            # removing the earlier ones would repeat on every run.
            self.report.info(
                title="ODCS glossary terms and descriptions not removed with "
                "ignore_new_state",
                message="This run keeps no state, so no glossary term or "
                "description an earlier run wrote was removed.",
                context=f"targets={len(dropped)}",
                log=False,
            )
            return
        stateful = self.config.stateful_ingestion
        if stateful is not None and not stateful.remove_stale_metadata:
            # Kept in the state, so turning removal on later removes them.
            for target in dropped:
                self._term_state.record(target)
            self.report.info(
                title="ODCS glossary terms and descriptions not removed: "
                "remove_stale_metadata is off",
                message="Glossary terms and descriptions on a column, table or "
                "contract this run no longer writes stay; they are removed once "
                "stateful_ingestion.remove_stale_metadata is on.",
                context=f"targets={len(dropped)}",
                log=False,
            )
            return
        # Files, paths or contracts this run couldn't read, as for held and
        # retired contracts; a contract without schema entries isn't one.
        unread = self._unread_input_names()
        # Only a run that read no contract at all is suspect.
        if not self._read_any_contract():
            unread.append("no contract read")
        if unread:
            # What this run couldn't read may still give these terms and
            # descriptions, and a run that read none is more likely misconfigured.
            for target in dropped:
                self._term_state.record(target)
            self.report.info(
                title="ODCS glossary terms and descriptions not removed: part of "
                "the run unread",
                message="Part of this run couldn't be read, or it read no contract, "
                "so no glossary term or description an earlier run wrote was "
                "removed.",
                context=f"targets={len(dropped)} unread={', '.join(unread[:5])}",
                log=False,
            )
            return
        self._check_tables_exist(
            urn
            for urn in (_term_target_dataset(t.entity_urn) for t in dropped)
            if urn is not None and not urn.startswith(_LOGICAL_DATASET_URN_PREFIX)
        )
        for target in dropped:
            dataset_urn = _term_target_dataset(target.entity_urn)
            context = f"entity={target.entity_urn} attribution={target.attribution}"
            is_description = target.aspect == DocumentationClass.ASPECT_NAME
            if dataset_urn is not None and dataset_urn.startswith(
                _LOGICAL_DATASET_URN_PREFIX
            ):
                if dataset_urn not in self._seen_logical_urns:
                    # A patch would keep stale removal from soft-deleting it.
                    self.report.info(
                        title=f"ODCS {_target_what(target)} left on a logical "
                        "dataset this run no longer writes",
                        message="Stale removal soft-deletes the dataset with "
                        "everything on it, so nothing was written and the target "
                        "is no longer tracked.",
                        context=context,
                        log=False,
                    )
                    continue
                primary = True
            elif dataset_urn is not None and not self._table_exists_for_removal(
                target, dataset_urn, context
            ):
                continue
            else:
                primary = False
            if target.aspect == _AI_CONTEXT:
                yield from self._clear_ai_context(
                    target,
                    primary=primary,
                    reason="This run no longer writes the contract's context to "
                    "this entity under this attribution (a dropped contract, a "
                    "retired contract, a table no longer bound, or a changed "
                    "contract urn), so the AI context an earlier run wrote was "
                    "cleared.",
                )
                continue
            if is_description:
                # Descriptions are only written to bound tables, never to a
                # logical dataset, so the patch is never primary.
                self.report.physical_descriptions_removed += 1
                self.report.info(
                    title="ODCS description removed",
                    message="This run no longer writes the contract's description "
                    "to this entity under this attribution (a dropped contract, a "
                    "retired contract, a table no longer bound, or a changed "
                    "contract urn), so the one an earlier run wrote was removed.",
                    context=context,
                    log=False,
                )
                yield from self._patch_workunits(
                    HasDocumentationPatch(target.entity_urn).remove_documentation(
                        target.attribution
                    )
                )
                continue
            self.report.governance_terms_removed += 1
            self.report.info(
                title="ODCS glossary terms removed",
                message="This run no longer writes terms to this entity under "
                "this attribution (a dropped column or contract, a retired "
                "contract, a table no longer bound, or a changed contract urn), "
                "so the terms an earlier run gave it there were removed.",
                context=context,
                log=False,
            )
            yield from self._term_patch_workunits(
                target.entity_urn, [], target.attribution, primary=primary
            )

    def _check_tables_exist(self, dataset_urns: Iterable[str]) -> None:
        """Reads whether these tables exist into the per-run existence cache, in
        batches. A failed batch is cached as present but unverified, as a failed
        single lookup is."""
        graph = self.ctx.graph
        unread = sorted({u for u in dataset_urns if u not in self._urn_exists_cache})
        if graph is None or not unread:
            return
        for start in range(0, len(unread), GMS_READ_BATCH_SIZE):
            batch = unread[start : start + GMS_READ_BATCH_SIZE]
            try:
                found = graph.get_entities(
                    "dataset", batch, aspects=[DatasetKeyClass.ASPECT_NAME]
                )
            except Exception as e:
                self.report.warning(
                    title="Could not check the tables of glossary terms or "
                    "descriptions to remove",
                    message="They stay until a run can check the tables.",
                    context=f"tables={len(batch)}",
                    exc=e,
                )
                self._urn_verify_failed.update(batch)
                self._urn_exists_cache.update(dict.fromkeys(batch, True))
                continue
            for urn in batch:
                self._urn_exists_cache[urn] = DatasetKeyClass.ASPECT_NAME in found.get(
                    urn, {}
                )

    def _table_exists_for_removal(
        self, target: TermTarget, dataset_urn: str, context: str
    ) -> bool:
        """Whether a removal patch may be written to a target on this table: a
        patch would bring a missing table back as a bare entity. Read from the
        per-run cache; without a connection the patch is written."""
        what = _target_what(target)
        exists = self._urn_exists_in_graph(dataset_urn)
        if dataset_urn in self._urn_verify_failed:
            # Unchecked, so kept for a run that can check it.
            self._term_state.record(target)
            self.report.info(
                title=f"ODCS {what} not removed: the table could not be checked",
                message="Whether the table exists is unknown, and a patch would "
                "bring a missing one back as a bare entity. A run that can check "
                "it removes them.",
                context=context,
                log=False,
            )
            return False
        if exists is False:
            self.report.info(
                title=f"ODCS {what} not removed: the table is not in DataHub",
                message="The table is missing, so no patch was written and the "
                "target is no longer tracked.",
                context=context,
                log=False,
            )
            return False
        return True

    def _clear_odcs_deprecations(self) -> Iterable[MetadataWorkUnit]:
        """Un-deprecates the logical datasets an earlier run deprecated from a
        contract that is active again, reading their deprecation in batches. A
        deprecation someone set in DataHub is left alone."""
        for urn in self._deprecated_by_flag:
            self._deprecations_to_check.pop(urn, None)
        if not self._deprecations_to_check:
            return
        # An active contract sharing a logical dataset with a deprecated or
        # retired one wins, including over a deprecation written earlier this
        # run, which DataHub may not hold yet.
        for urn in [
            u for u in self._deprecations_to_check if u in self._deprecated_this_run
        ]:
            del self._deprecations_to_check[urn]
            yield MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=DeprecationClass(deprecated=False, note="", actor=ODCS_ACTOR),
            ).as_workunit()
        if not self._deprecations_to_check:
            return
        graph = self.ctx.graph
        if graph is None:
            self.report.info(
                title="ODCS deprecations not checked without a DataHub connection",
                message="A logical dataset an earlier run deprecated from its "
                "contract stays deprecated after the contract is active again.",
            )
            return
        urns = list(self._deprecations_to_check)
        for start in range(0, len(urns), GMS_READ_BATCH_SIZE):
            batch = urns[start : start + GMS_READ_BATCH_SIZE]
            try:
                entities = graph.get_entities(
                    "dataset", batch, aspects=[DeprecationClass.ASPECT_NAME]
                )
            except Exception as e:
                self.report.warning(
                    title="Could not read the deprecation of ODCS datasets",
                    message="If an earlier run deprecated these datasets from their "
                    "contract, they stay deprecated until a later run can check.",
                    context=f"{len(batch)} datasets starting with {batch[0]}",
                    exc=e,
                )
                continue
            for urn in batch:
                found = entities.get(urn, {}).get(DeprecationClass.ASPECT_NAME)
                existing = found[0] if found else None
                if isinstance(existing, DeprecationClass) and is_odcs_deprecation(
                    self._deprecations_to_check[urn], existing
                ):
                    yield MetadataChangeProposalWrapper(
                        entityUrn=urn,
                        aspect=DeprecationClass(
                            deprecated=False, note="", actor=existing.actor
                        ),
                    ).as_workunit()

    def _emit_assertions(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        target_urn: str,
        source_uri: str,
        physical_usable: bool,
        column_paths: Optional[Dict[str, str]],
    ) -> Generator[MetadataWorkUnit, None, List[str]]:
        # Emitted whether or not a physical binding resolved. The URNs are
        # returned so a native contract can reference them.
        schema_entry = binding.schema_entry
        bound_table = binding.table_name if physical_usable else None
        if bound_table is None:
            if binding.physical_urn is None:
                reason = binding.unmapped_reason or "the entry is not bound"
            elif not physical_usable:
                reason = "the bound physical table was not found in DataHub"
            else:
                reason = (
                    "the override URN's name may start with a platform instance, "
                    "so the table's SQL name is unknown"
                )
            self._report_unreplaced_object_placeholder(binding, source_uri, reason)
        assertion_urns, assertion_mcps, trace = odcs_to_assertion_mcps(
            contract=contract,
            schema_entry=schema_entry,
            entity_urn=target_urn,
            bound_table=bound_table,
            column_paths=column_paths,
        )
        self.report.rules_routed_to_custom.extend(trace.routed_to_custom)
        if trace.repeated_rule_checks:
            self.report.warning(
                title="ODCS quality rules without an id that repeat a check",
                message="These rules check the same thing as an earlier rule in the "
                "same schema entry, so each gets its own assertion numbered by its "
                "order among them. Reordering them can swap their histories; give "
                "each an `id`, or remove the duplicate.",
                context=(
                    f"file={_reportable_url(source_uri)} contract={contract.id} "
                    f"schema={schema_entry.name} "
                    f"rules={', '.join(trace.repeated_rule_checks)}"
                ),
            )
        if trace.deprecated_rule_key:
            self.report.info(
                title="ODCS quality rules use the deprecated `rule` key",
                message=(
                    "This v3.1 contract names library rules via the "
                    "deprecated `rule` key; use `metric` instead."
                ),
                context=(
                    f"file={_reportable_url(source_uri)} schema={schema_entry.name} "
                    f"rules={', '.join(trace.deprecated_rule_key)}"
                ),
            )
        if trace.skipped_no_column:
            self.report.info(
                title="ODCS quality rules on measures not bound to the physical table",
                message="A measure is an aggregate, not a column of the table, so "
                "its rules have no column to check there.",
                context=f"file={_reportable_url(source_uri)} schema={schema_entry.name} "
                f"rules={', '.join(trace.skipped_no_column)}",
                log=False,
            )
        for skipped in trace.skipped_no_body:
            self.report.rules_skipped_no_threshold.append(skipped)
            self.report.warning(
                title="ODCS quality rule skipped — no modelable body",
                message=(
                    "Rule has no operator/threshold and no query / "
                    "implementation / description / name to use as "
                    "custom assertion logic; skipping."
                ),
                context=(
                    f"file={_reportable_url(source_uri)} schema={schema_entry.name} rule={skipped}"
                ),
            )
        self.report.assertions_emitted += len(assertion_urns)
        for mcp in assertion_mcps:
            yield mcp.as_workunit()
        return assertion_urns

    def _emit_freshness_assertions(
        self, contract: ODCSContract, binding: PhysicalBinding, target_urn: str
    ) -> Generator[MetadataWorkUnit, None, List[str]]:
        result = odcs_to_sla_freshness_assertion_mcps(
            contract, binding.schema_entry, target_urn
        )
        self.report.assertions_emitted += len(result.assertion_urns)
        for mcp in result.mcps:
            yield mcp.as_workunit()
        return result.assertion_urns

    def _emit_schema_assertion(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        target_urn: str,
        column_paths: Optional[Dict[str, str]],
    ) -> Generator[MetadataWorkUnit, None, Optional[str]]:
        schema_assertion_urn, schema_assertion_mcps = odcs_to_schema_assertion_mcps(
            contract=contract,
            schema_entry=binding.schema_entry,
            entity_urn=target_urn,
            compatibility=self.config.schema_assertion_compatibility,
            classification_terms=self.config.classification_glossary_term_mapping,
            column_paths=column_paths,
            tag_prefix=self.config.tag_prefix,
        )
        if schema_assertion_urn is not None:
            self.report.schema_assertions_emitted += 1
            for mcp in schema_assertion_mcps:
                yield mcp.as_workunit()
        return schema_assertion_urn

    def _emit_logical_parent(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        source_uri: str,
        physical_usable: bool,
        emit_link: bool = True,
    ) -> Generator[MetadataWorkUnit, None, Optional[str]]:
        # Returns the bound physical URN (or None) so the caller can attach an
        # optional native contract to the physical dataset. Without `emit_link`
        # (no logical dataset to point at), a link an earlier run wrote to this
        # entry's logical dataset is cleared instead.
        schema_entry = binding.schema_entry
        if binding.physical_urn is None:
            # No binding costs only the logicalParent link — never the
            # assertions. The unmapped reason is informational.
            message = (
                "Emitted the logical dataset and its assertions; no logicalParent link."
            )
            context = (
                f"file={_reportable_url(source_uri)} schema_index={binding.index} "
                f"schema_name={schema_entry.name}: {binding.unmapped_reason}"
            )
            kind = binding.refusal_kind
            if kind is RefusalKind.UNRESOLVED_VARIABLE:
                self.report.unresolved_variable_bindings += 1
                self.report.warning(
                    title="ODCS physical binding refused: unresolved variable",
                    message=message,
                    context=context,
                )
            elif kind is RefusalKind.INVALID_OVERRIDE:
                self.report.invalid_physical_urn_overrides += 1
                self.report.warning(
                    title="ODCS physical_urn_overrides entry is not a usable dataset URN",
                    message=message,
                    context=context,
                )
            elif kind is not None:
                if kind is RefusalKind.UNMAPPABLE:
                    self.report.unmappable_servers += 1
                self.report.info(
                    title="ODCS schema entry has no physical binding",
                    message=message,
                    context=context,
                )
            return None

        physical_urn = binding.physical_urn
        if binding.name_passthrough:
            self.report.physical_names_passthrough += 1

        if not physical_usable:
            self.report.physical_urns_unverified += 1
            self.report.warning(
                title="Physical dataset not found in DataHub",
                message=(
                    "The physical URN, derived from the contract's servers[] "
                    "or given in physical_urn_overrides, does not exist in "
                    "DataHub, so no logicalParent link was emitted (this "
                    "avoids creating a stub dataset). Ingest the physical "
                    "platform first, correct the URN via physical_urn_overrides, "
                    "or set verify_physical_urns_exist=false to emit "
                    "optimistically."
                ),
                context=(
                    f"file={_reportable_url(source_uri)} schema_name={schema_entry.name} "
                    f"urn={physical_urn}"
                ),
            )
            return None

        self.report.physical_bindings_resolved += 1

        prior_claim = self._seen_physical_urns.get(physical_urn)
        if prior_claim is not None:
            self.report.warning(
                title="Physical dataset bound by multiple ODCS schema entries",
                message="logicalParent is single-valued; the last writer wins",
                context=f"file={_reportable_url(source_uri)} urn={physical_urn} prior_claim={prior_claim}",
            )
        self._seen_physical_urns[physical_urn] = f"{contract.id}/{schema_entry.name}"

        if not emit_link:
            # Another contract may link this table in the same run, and its link wins.
            if (
                self.config.emit_logical_parent
                and physical_urn not in self._linked_physical_urns
                and self._existing_logical_parent(physical_urn) == binding.logical_urn
            ):
                yield MetadataChangeProposalWrapper(
                    entityUrn=physical_urn, aspect=LogicalParentClass(parent=None)
                ).as_workunit(is_primary_source=False)
            return physical_urn

        if self.config.emit_logical_parent:
            # `logicalParent` is single-valued and physical URNs are kept out of
            # the stateful checkpoint, so an in-run collision (last-writer-wins)
            # is caught above via _seen_physical_urns, but a link written by a
            # *prior* run to a different contract would otherwise be overwritten
            # with no signal. Read the persisted link and warn on a genuine
            # cross-run conflict.
            existing_parent = self._existing_logical_parent(physical_urn)
            if existing_parent is not None and existing_parent != binding.logical_urn:
                self.report.physical_urns_link_conflicts += 1
                self.report.warning(
                    title="Physical dataset already linked to a different ODCS contract",
                    message=(
                        "logicalParent is single-valued, so this run's link "
                        "overwrites one written by a previous run for a "
                        "different logical ODCS dataset. In DataHub a physical "
                        "table carries exactly one ODCS contract link; if "
                        "multiple contracts legitimately describe this table, "
                        "keep only one bound (e.g. via physical_urn_overrides) "
                        "until multi-contract support lands."
                    ),
                    context=(
                        f"file={_reportable_url(source_uri)} urn={physical_urn} "
                        f"existing={existing_parent} new={binding.logical_urn}"
                    ),
                )
            # is_primary_source=False: the physical dataset belongs to its
            # platform-of-record source. This keeps the URN out of ODCS's
            # stateful-ingestion checkpoint so stale-entity removal can
            # never soft-delete a physical dataset.
            yield odcs_to_logical_parent_mcp(
                physical_urn, binding.logical_urn
            ).as_workunit(is_primary_source=False)
            self._linked_physical_urns.add(physical_urn)
            self.report.logical_parents_emitted += 1

        return physical_urn

    def _physical_column_paths(
        self, binding: PhysicalBinding, physical_urn: str, source_uri: str
    ) -> Dict[str, str]:
        """Logical field path -> the table's own column for it. With a DataHub
        connection, the table's columns are read and matched by physical name,
        exactly or else ignoring case when only one column fits, so connector
        settings such as Snowflake's `preserve_column_case` don't matter.
        Otherwise, and for columns not found, the platform's casing rule."""
        paths = physical_column_paths(
            binding.schema_entry, self._lowercases_columns(physical_urn)
        )
        columns = self._table_columns(physical_urn, source_uri)
        if columns is None:
            return paths
        unmatched = []
        for logical, physical in physical_column_paths(
            binding.schema_entry, lowercase=False
        ).items():
            field_path = columns.match(physical)
            if field_path is None:
                unmatched.append(physical)
            else:
                paths[logical] = get_simple_field_path_from_v2_field_path(field_path)
        if unmatched:
            self.report.info(
                title="ODCS columns not matched on the physical table",
                message="Their assertions use the platform's usual column casing, "
                "since the table has no single column of that name.",
                context=f"file={_reportable_url(source_uri)} urn={physical_urn} "
                f"columns={', '.join(unmatched)}",
                log=False,
            )
        return paths

    def _table_columns(
        self, physical_urn: str, source_uri: str
    ) -> Optional["_PhysicalColumns"]:
        if physical_urn in self._table_columns_cache:
            return self._table_columns_cache[physical_urn]
        columns: Optional[_PhysicalColumns] = None
        graph = self.ctx.graph
        if graph is not None:
            try:
                schema = graph.get_aspect(physical_urn, SchemaMetadataClass)
                if schema is not None:
                    columns = _PhysicalColumns([f.fieldPath for f in schema.fields])
            except Exception as e:
                self._table_columns_failed.add(physical_urn)
                self.report.warning(
                    title="Could not read the physical table's columns",
                    message="Its columns are unknown this run: column assertions "
                    "use the platform's usual column casing, and no column "
                    "glossary term is added to it or removed from it.",
                    context=f"file={_reportable_url(source_uri)} urn={physical_urn}",
                    exc=e,
                )
        self._table_columns_cache[physical_urn] = columns
        return columns

    def _lowercases_columns(self, physical_urn: str) -> bool:
        """Whether the physical table's own connector lowercases its columns."""
        return (
            self.config.lowercase_physical_urns
            and DataPlatformUrn.from_string(
                DatasetUrn.from_string(physical_urn).platform
            ).platform_name
            in LOWERCASE_BY_DEFAULT_PLATFORMS
        )

    @property
    def _physical_contract_enabled(self) -> bool:
        # emit_logical_parent is the master switch for writes onto physical datasets.
        return (
            self.config.emit_physical_data_contract and self.config.emit_logical_parent
        )

    def _report_unmatched_contract_overrides(self) -> None:
        unmatched = sorted(
            {
                m.contract
                for m in self.config.server_overrides
                if m.contract is not None
                and m.contract.strip() not in self._contract_ids_read
            }
        )
        if unmatched:
            self.report.warning(
                title="server_overrides contracts match no contract",
                message="These server_overrides entries name a contract id that no "
                "contract read in this run has, so they applied to nothing. Check for "
                "typos or renamed ids.",
                context=f"contracts={unmatched}",
            )

    def _emit_contracts(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        physical_urn: Optional[str],
        on_physical: bool,
        raw_text: str,
        source_uri: str,
        assertions: _ContractAssertions,
    ) -> Iterable[MetadataWorkUnit]:
        if not self.config.emit_data_contract:
            return
        if is_contract_retired(contract):
            self.report.data_contracts_skipped_retired += 1
            self._collect_retired_contracts(contract, binding, physical_urn, source_uri)
            return
        if self.config.data_contract_urn is DataContractUrnMode.ID:
            yield from self._emit_id_keyed_contract(
                contract,
                binding,
                physical_urn,
                on_physical,
                raw_text,
                source_uri,
                assertions,
            )
            return
        # The logical contract is ODCS's own (primary). The physical one shares
        # its urn with a hand-written contract on that table, so it is never
        # stale-removed.
        yield from self._emit_data_contract(
            contract, binding.logical_urn, assertions, is_primary_source=True
        )
        if physical_urn is not None and self._physical_contract_enabled:
            yield from self._emit_data_contract(
                contract, physical_urn, assertions, is_primary_source=False
            )

    def _collect_retired_contracts(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        physical_urn: Optional[str],
        source_uri: str,
    ) -> None:
        """Notes the contract an earlier run emitted for a now retired ODCS
        contract. It is soft-deleted at the end of the run, unless a contract in
        force writes the same urn in this run (urns carry no version, so an
        active replacement can share it)."""
        context = f"file={_reportable_url(source_uri)} contract={contract.id}"
        if self.config.data_contract_urn is DataContractUrnMode.ID:
            owned_urn = odcs_data_contract_id_urn(
                contract,
                binding.schema_entry,
                self.config.data_contract_urn_prefix,
            )
            if (
                not contract_urn_part(contract.id)
                or not contract_urn_part(schema_entry_key(binding.schema_entry))
                or urn_encoded_length(owned_urn) > MAX_URN_BYTES
            ):
                self.report.info(
                    title="Retired ODCS contract has no data contract to remove",
                    message="Its data contract urn has an empty part or is over 512 "
                    "bytes, so no run could have written it.",
                    context=f"{context} urn={owned_urn}",
                    log=False,
                )
                return
        else:
            owned_urn = odcs_data_contract_urn(binding.logical_urn)
            if physical_urn is not None and self._physical_contract_enabled:
                self._shared_retired_contracts.setdefault(
                    odcs_data_contract_urn(physical_urn), context
                )
        self._retired_contracts.setdefault(owned_urn, context)

    def _finish_retired_contracts(self) -> Iterable[MetadataWorkUnit]:
        unread = self._unread_input_names()
        to_delete: Dict[str, str] = {}
        for urn, context in self._retired_contracts.items():
            if urn in self._emitted_contract_urns:
                self.report.info(
                    title="Retired ODCS contract shares its urn with one in force",
                    message="The contract in force was kept.",
                    context=f"{context} urn={urn}",
                    log=False,
                )
            elif (
                urn in self._kept_contract_urns
                or urn in self._held_contracts
                or urn in self._unwritten_contract_urns
            ):
                # A contract this run couldn't write keeps the urn where an
                # earlier run left it, so it isn't deleted here either.
                self.report.info(
                    title="Retired ODCS contract's urn kept by a contract not written",
                    message="Another schema entry with this urn wasn't written in "
                    "this run, so the data contract an earlier run wrote is kept.",
                    context=f"{context} urn={urn}",
                    log=False,
                )
            elif unread:
                # A file or contract this run couldn't read may still put this
                # urn in force, so nothing is deleted until a complete run,
                # by this or by stale removal (which an unbound run only pauses for
                # a caller).
                self._keep_contract(urn)
                self.report.info(
                    title="Retired ODCS contract's data contract kept: part of the run unread",
                    message="Part of this run couldn't be read, and it may still use "
                    "this urn, so the data contract an earlier run wrote is kept.",
                    context=f"{context} urn={urn} unread={', '.join(unread[:5])}",
                    log=False,
                )
            else:
                to_delete[urn] = context
        shared = {
            urn: context
            for urn, context in self._shared_retired_contracts.items()
            if urn not in self._emitted_contract_urns
        }
        stored = self._stored_data_contracts([*to_delete, *shared])
        existing = [urn for urn in to_delete if urn in stored]
        if existing and self._contract_stages_unknown(
            f"{to_delete[existing[0]]} urn={existing[0]}"
        ):
            # Archiving or soft-deleting would each clear what the other set.
            for urn in existing:
                self._keep_contract(urn)
            existing = []
        archive = bool(existing) and self._stage_usable(
            LIFECYCLE_STAGE_ARCHIVED, f"{to_delete[existing[0]]} urn={existing[0]}"
        )
        for urn in existing:
            context = to_delete[urn]
            removed = stored[urn].removed
            if archive:
                # Tracked while its file says retired, so stale removal
                # soft-deletes it, like the rest of the file, once the file goes.
                self._keep_from_stale_removal(urn)
                if (
                    not removed
                    and stored[urn].lifecycleStage == LIFECYCLE_STAGE_ARCHIVED
                ):
                    continue
                self.report.data_contracts_archived += 1
                self.report.info(
                    title="Retired ODCS contract's data contract archived",
                    message="The ODCS contract's status is retired, so the data "
                    "contract an earlier run wrote was moved to DataHub's Archived "
                    "lifecycle stage: hidden from search and from its dataset, but "
                    "kept. A stage changed in DataHub lasts until the next run; set "
                    "the status to active to bring it back.",
                    context=f"{context} urn={urn}"
                    + (" was=soft-deleted" if removed else ""),
                    log=False,
                )
                yield MetadataChangeProposalWrapper(
                    entityUrn=urn,
                    aspect=StatusClass(
                        removed=False, lifecycleStage=LIFECYCLE_STAGE_ARCHIVED
                    ),
                ).as_workunit(is_primary_source=False)
                continue
            # Only a live contract is deleted: none is created just to be
            # removed, one already deleted isn't sent again, and a failed read
            # deletes nothing.
            if removed:
                continue
            self.report.info(
                title="Retired ODCS contract's data contract soft-deleted",
                message="The ODCS contract's status is retired, so the data "
                "contract an earlier run wrote was soft-deleted. Restoring it in "
                "DataHub lasts until the next run; set the status to active to "
                "bring it back.",
                context=f"{context} urn={urn}",
                log=False,
            )
            # Not primary, so the deleted urn leaves the run's stale-removal state.
            yield MetadataChangeProposalWrapper(
                entityUrn=urn, aspect=StatusClass(removed=True)
            ).as_workunit(is_primary_source=False)
        for urn, context in shared.items():
            if urn in stored and not _is_removed_or_archived(stored[urn]):
                self.report.warning(
                    title="Retired ODCS contract still has a data contract on its table",
                    message="The contract on the physical table uses the urn a "
                    "hand-written contract would, so ODCS does not delete it. "
                    "Delete it in DataHub if no one else maintains it.",
                    context=f"{context} urn={urn}",
                )

    def _stored_data_contracts(self, urns: List[str]) -> Dict[str, StatusClass]:
        """The data contracts among `urns` that exist, with their status, read
        in batches. A batch that can't be read counts as none existing."""
        if not urns:
            return {}
        graph = self.ctx.graph
        if graph is None:
            self.report.info(
                title="Retired ODCS contracts not checked without a DataHub connection",
                message="The data contracts an earlier run wrote for retired ODCS "
                "contracts are left to stale removal.",
                context=f"{len(urns)} urns starting with {urns[0]}",
                log=False,
            )
            return {}
        stored: Dict[str, StatusClass] = {}
        for start in range(0, len(urns), GMS_READ_BATCH_SIZE):
            batch = urns[start : start + GMS_READ_BATCH_SIZE]
            try:
                entities = graph.get_entities(
                    "dataContract",
                    batch,
                    aspects=[
                        DataContractPropertiesClass.ASPECT_NAME,
                        StatusClass.ASPECT_NAME,
                    ],
                )
            except Exception as e:
                # Kept in the stale-removal state, so stale removal doesn't
                # soft-delete what a later run archives. Only urns the previous
                # run tracked: a shared contract may be hand-written.
                previous = self._previous_run_contract_urns()
                kept = [urn for urn in batch if urn in previous]
                for urn in kept:
                    self._keep_from_stale_removal(urn)
                self.report.warning(
                    title="Could not read the data contracts of retired ODCS contracts",
                    message="None of these was archived or soft-deleted; a later "
                    "run retries.",
                    context=f"{len(batch)} urns starting with {batch[0]} "
                    f"kept_for_retry={len(kept)}",
                    exc=e,
                )
                continue
            for urn in batch:
                aspects = entities.get(urn, {})
                if DataContractPropertiesClass.ASPECT_NAME not in aspects:
                    continue
                found = aspects.get(StatusClass.ASPECT_NAME)
                status = found[0] if found else None
                stored[urn] = (
                    status
                    if isinstance(status, StatusClass)
                    else StatusClass(removed=False)
                )
        return stored

    def _emit_id_keyed_contract(
        self,
        contract: ODCSContract,
        binding: PhysicalBinding,
        physical_urn: Optional[str],
        on_physical: bool,
        raw_text: str,
        source_uri: str,
        assertions: _ContractAssertions,
    ) -> Iterable[MetadataWorkUnit]:
        # No hand-written contract shares an id-keyed urn, so ODCS owns it
        # wherever it points.
        contract_urn = odcs_data_contract_id_urn(
            contract, binding.schema_entry, self.config.data_contract_urn_prefix
        )
        self._entry_contract_urns.add(contract_urn)
        if not contract_urn_part(contract.id) or not contract_urn_part(
            schema_entry_key(binding.schema_entry)
        ):
            self.report.data_contracts_skipped_empty_urn_part += 1
            self.report.warning(
                title="ODCS data contract urn has an empty part",
                message="The contract id, or the schema entry's id and name, are empty, "
                "so no data contract was emitted for this schema entry. Its dataset "
                "and assertions were.",
                context=f"file={_reportable_url(source_uri)} contract={contract.id!r} "
                f"schema_index={binding.index}",
            )
            if contract_urn_part(contract.id):
                # Its key may have been its name before: the contracts an
                # earlier run wrote for this contract id stay, as for any key
                # that isn't written.
                self._unwritten_contract_urns.add(contract_urn)
            return
        if assertions.is_empty:
            self.report.data_contracts_skipped_no_assertions += 1
            if contract_urn in self._previous_run_contract_urns():
                self.report.info(
                    title="ODCS data contract left to stale removal",
                    message="Its schema entry has no assertions now, so this run did "
                    "not write the data contract an earlier run wrote, and stale "
                    "removal soft-deletes it. It comes back once the entry has a "
                    "quality rule or schema again.",
                    context=f"file={_reportable_url(source_uri)} urn={contract_urn}",
                    log=False,
                )
            return
        # Claimed by the first file with assertions, before its tables are
        # checked: a file without assertions can't keep another's off a table.
        id_file = self._seen_contract_ids.setdefault(
            contract_urn_part(contract.id), source_uri
        )
        shared_id = id_file != source_uri
        if shared_id and self.config.bind_to_physical_dataset:
            # Physical binding treats a contract id's urns as one contract's (an
            # entry's old keys), so a second file with the id can't share them.
            self.report.data_contracts_skipped_shared_id += 1
            self.report.warning(
                title="ODCS contract id used by more than one file",
                message="With bind_to_physical_dataset a contract's id keys its data "
                "contracts, so only the first file read with it gets them; the "
                "contracts an earlier run wrote for the others are kept. Their "
                "datasets and assertions were emitted. Give each contract a unique id.",
                context=f"id={contract.id} files={_reportable_url(id_file)}, {_reportable_url(source_uri)} "
                f"urn={contract_urn}",
            )
            self._keep_unwritten(contract_urn, set())
            return
        where = f"#{binding.index}:{binding.schema_entry.name}"
        entry = (source_uri + where, _reportable_url(source_uri) + where)
        prior = self._seen_contract_urns.setdefault(contract_urn, entry)
        collides = prior[0] != entry[0]
        if collides:
            self.report.warning(
                title="ODCS schema entries share a data contract urn",
                message="Only one of them gets the data contract, and the table the "
                "other is bound to may be left without one. Give each contract a "
                "unique id and each schema entry a unique id or name.",
                context=f"urn={contract_urn} entries={prior[1]}, {entry[1]}",
            )
        elif shared_id:
            self.report.info(
                title="ODCS contract id used by more than one file",
                message="Their schema entries keep separate data contracts while "
                "their ids or names differ.",
                context=f"id={contract.id} files={_reportable_url(id_file)}, {_reportable_url(source_uri)}",
                log=False,
            )
        if urn_encoded_length(contract_urn) > MAX_URN_BYTES:
            self.report.warning(
                title="ODCS data contract urn too long",
                message="DataHub limits urns to 512 bytes once URL-encoded, so no data "
                "contract was emitted for this schema entry. Its dataset and "
                "assertions were. Shorten the contract id, schema entry id or name, "
                "or prefix.",
                context=f"file={_reportable_url(source_uri)} urn={contract_urn}",
            )
            self._unwritten_contract_urns.add(contract_urn)
            return
        raw_contract: Optional[str] = redact_url_credentials(raw_text)
        # Measured as the JSON string it is sent as, where quotes and newlines grow.
        raw_bytes = len(json.dumps(raw_contract).encode())
        if raw_bytes > MAX_RAW_CONTRACT_BYTES:
            self.report.warning(
                title="ODCS contract too large to store in full",
                message="The data contract was emitted without its `rawContract` "
                "text, which would exceed the size DataHub accepts for one aspect.",
                context=f"file={_reportable_url(source_uri)} bytes={raw_bytes}",
            )
            raw_contract = None
        # The contract stays with its assertions: on the physical table when
        # bind_to_physical_dataset bound them there, else on the logical dataset.
        entity_urn = binding.logical_urn
        replaced: Optional[Set[str]] = None
        if physical_urn is not None and on_physical:
            prefix = self.config.data_contract_urn_prefix
            name_urn = odcs_data_contract_id_urn(
                contract, binding.schema_entry.model_copy(update={"id": None}), prefix
            )
            current_urns = {
                odcs_data_contract_id_urn(contract, entry, prefix)
                for entry in contract.schema_ or []
            } | {
                # Another entry's key before it gained an id: its old contract,
                # not this entry's to replace.
                odcs_data_contract_id_urn(
                    contract, entry.model_copy(update={"id": None}), prefix
                )
                for entry in contract.schema_ or []
                if entry is not binding.schema_entry
                and schema_entry_key(entry) != entry.name
            }
            replaced = self._physical_table_takes_contract(
                physical_urn,
                contract_urn,
                current_urns,
                source_uri,
                _HeldContract(
                    table_urn=physical_urn,
                    blockers=set(),
                    source_uri=source_uri,
                    linked=False,
                    replacing=set(),
                    contract=contract,
                    assertions=assertions,
                    raw_contract=raw_contract,
                    name_urn=name_urn,
                    source_link=self._source_link,
                ),
            )
            if replaced is None:
                return
            entity_urn = physical_urn
        try:
            # Built before anything is recorded or removed, so an error leaves
            # the table as an earlier run left it.
            workunits = list(
                self._emit_data_contract(
                    contract,
                    entity_urn,
                    assertions,
                    is_primary_source=True,
                    contract_urn=contract_urn,
                    raw_contract=raw_contract,
                )
            )
        except Exception as e:
            if self._physical_contract_claims.get(entity_urn) == contract_urn:
                del self._physical_contract_claims[entity_urn]
            self._keep_unwritten(
                contract_urn,
                replaced or set(),
                contract_urn in self._linked_contracts_by_table.get(entity_urn, []),
            )
            self.report.data_contracts_skipped_build_failed += 1
            self.report.warning(
                title="Could not write an ODCS data contract",
                message="The table keeps the contracts an earlier run wrote. Its "
                "assertions were written.",
                context=f"file={_reportable_url(source_uri)} table={entity_urn} urn={contract_urn} "
                f"kept={', '.join(sorted(replaced or ())) or 'none'}",
                exc=e,
            )
            return
        if replaced:
            # Removed here rather than left to stale removal, which a failure or
            # the fail-safe threshold can skip, leaving two live contracts.
            self.report.info(
                title="Replaced ODCS data contract soft-deleted",
                message="A schema entry's key changed (it gained or changed its "
                "id), so its data contract under the old key was soft-deleted "
                "and the new one written on the table in its place. A "
                "soft-deleted contract can be restored.",
                context=f"file={_reportable_url(source_uri)} table={entity_urn} "
                f"new={contract_urn} removed={', '.join(sorted(replaced))}",
                log=False,
            )
            for urn in sorted(replaced):
                self.report.data_contracts_replaced += 1
                yield MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=StatusClass(removed=True)
                ).as_workunit(is_primary_source=False)
        # Read later than a hold on the same urn: last one read wins, as for
        # any shared urn. The held table keeps what an earlier run wrote.
        superseded = self._held_contracts.pop(contract_urn, None)
        if superseded is not None:
            self._superseded_holds.append((contract_urn, superseded))
        self._contract_entities[contract_urn] = entity_urn
        yield from workunits

    def _physical_table_takes_contract(
        self,
        table_urn: str,
        contract_urn: str,
        current_urns: Set[str],
        source_uri: str,
        pending: _HeldContract,
    ) -> Optional[Set[str]]:
        """None if the contract isn't written now: blocked, or (with a DataHub
        connection) held to the end of the run as `pending`. Without a
        connection, the contracts it replaces there. DataHub shows one contract
        per dataset, so none is
        added beside another live one: a hand-written contract, one made in the
        UI, another source's, or another schema entry's from this run."""
        graph = self.ctx.graph
        linked: List[str] = []
        live: List[str] = []
        replacing: Set[str] = set()
        if graph is None:
            if not self._existing_contracts_unchecked_reported:
                self._existing_contracts_unchecked_reported = True
                self.report.info(
                    title="Existing data contracts on physical tables not checked",
                    message="No DataHub graph is available (e.g. file sink), so data "
                    "contracts were written to physical tables without checking for "
                    "one already there.",
                    log=False,
                )
        else:
            try:
                linked = self._linked_contracts(graph, table_urn)
                replacing = self._replaced_contracts(contract_urn, current_urns, linked)
                live = self._other_live_contracts(
                    graph, {contract_urn} | replacing, linked
                )
            except Exception as e:
                # Not a failure, which would skip stale removal for the whole
                # source on every run while the error lasts.
                self.report.data_contracts_skipped_lookup_failed += 1
                self._unwritten_contract_urns.add(contract_urn)
                # Unread: what's on the table is unknown, so stale removal pauses.
                self._unread_inputs.append(f"data contracts on {table_urn}")
                self._keep_earlier_contracts(contract_urn, table_urn, source_uri, e)
                return None
        claimed = self._physical_contract_claims.get(table_urn)
        if claimed is not None and claimed != contract_urn:
            message = (
                "Another ODCS schema entry bound to this table wrote its data "
                "contract earlier in this run, and DataHub shows one per dataset, so "
                "this one was not written. Its assertions were."
            )
            existing = [claimed]
        elif graph is not None and set(live) <= self._previous_run_contract_urns():
            # The table is free, or each contract on it is this source's own from
            # the previous run, which this run may stop writing or move to another
            # table. Every such contract is decided at the end, together, so none
            # is written before the run knows where the others go.
            pending.blockers = set(live)
            pending.linked = contract_urn in linked
            pending.replacing = replacing
            if (
                contract_urn in self._contract_entities
                or contract_urn in self._held_contracts
            ):
                # Another entry with this urn was written or held first; this
                # one's table keeps what an earlier run wrote, decided at the end.
                self._superseded_holds.append((contract_urn, pending))
                return None
            self._held_contracts[contract_urn] = pending
            return None
        elif live:
            message = (
                "DataHub shows one data contract per dataset, so this one was not "
                "written. Its assertions were. Remove the other contract to let this "
                "one be written."
            )
            if odcs_data_contract_urn(table_urn) in live:
                message += (
                    " The dataset-keyed one may be the contract an earlier run wrote "
                    "with emit_physical_data_contract, or one written with the SDK."
                )
            existing = live
        else:
            self._physical_contract_claims[table_urn] = contract_urn
            return replacing
        self._warn_table_has_contract(
            message, source_uri, table_urn, contract_urn, existing
        )
        self._keep_unwritten(contract_urn, replacing, contract_urn in linked)
        return None

    def _warn_table_has_contract(
        self,
        message: str,
        source_uri: str,
        table_urn: str,
        contract_urn: str,
        existing: Iterable[str],
        extra: str = "",
    ) -> None:
        self.report.data_contracts_skipped_existing_contract += 1
        self.report.warning(
            title="Physical table already has a data contract",
            message=message,
            context=f"file={_reportable_url(source_uri)} table={table_urn} urn={contract_urn} "
            f"existing={', '.join(sorted(existing))}{extra}",
        )

    def _keep_unwritten(
        self, contract_urn: str, replacing: Set[str], linked: bool = False
    ) -> None:
        """A contract not written this run, and the old-key ones it would have
        replaced, stay as an earlier run wrote them, not stale-removed."""
        self._unwritten_contract_urns.add(contract_urn)
        if linked or contract_urn in self._previous_run_contract_urns():
            self._keep_contract(contract_urn)
        for urn in replacing:
            self._keep_contract(urn)

    def _keep_contract(self, urn: str) -> None:
        self._kept_contract_urns.add(urn)
        self._keep_from_stale_removal(urn)

    def _keep_from_stale_removal(self, urn: str) -> None:
        self._stale_removal_keeps.add(urn)
        self.stale_entity_removal_handler.add_entity_to_state("", urn)

    def _finish_held_contracts(self) -> Iterable[MetadataWorkUnit]:
        """Writes the held contracts whose tables this run freed, soft-deleting
        the contracts they replace; the rest stay blocked, as they would have
        been when read. All are decided together, so holds that depend on each
        other (two contracts trading tables) don't hinge on read order."""
        unread = self._unread_input_names()
        if self._caller_keeps_state and not self._read_any_contract():
            # The source's own stale removal has a fail-safe threshold for this.
            unread.append("no contract read")
        if not self.config.bind_to_physical_dataset:
            # Nothing is held, and stale removal works as it always has. A caller
            # doing its own only learns from kept_urns that part is unread.
            if self._caller_keeps_state and unread:
                self._pause_stale_removal(unread, set())
            return
        writing, built, failed = self._build_held_contracts(bool(unread))
        held_back = self._held_back_by(failed) - failed
        removed: Set[str] = set()
        for contract_urn in [u for u in self._held_contracts if u in writing]:
            held = self._held_contracts[contract_urn]
            stale = self._unwritten_blockers(held)
            workunits = built[contract_urn]
            self._physical_contract_claims[held.table_urn] = contract_urn
            self._contract_entities[contract_urn] = held.table_urn
            gone = (stale | held.replacing) - removed
            if not held.blockers and gone:
                # Removed here rather than left to stale removal, which a failure
                # or the fail-safe threshold can skip, leaving two live contracts.
                self.report.info(
                    title="Replaced ODCS data contract soft-deleted",
                    message="A schema entry's key changed (it gained or changed its "
                    "id), so its data contract under the old key was soft-deleted "
                    "and the new one written on the table in its place. A "
                    "soft-deleted contract can be restored.",
                    context=f"file={_reportable_url(held.source_uri)} table={held.table_urn} "
                    f"new={contract_urn} removed={', '.join(sorted(gone))}",
                    log=False,
                )
            elif held.blockers:
                self._report_written_once_free(contract_urn, held, stale, gone)
            for wu in workunits:
                yield self._link_to_source(wu, held.source_link)
            for urn in sorted(gone):
                removed.add(urn)
                self.report.data_contracts_replaced += 1
                yield MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=StatusClass(removed=True)
                ).as_workunit(is_primary_source=False)
        yield from self._finish_unwritten(writing, failed, held_back, unread, removed)

    def _report_written_once_free(
        self, contract_urn: str, held: _HeldContract, stale: Set[str], gone: Set[str]
    ) -> None:
        self.report.info(
            title="ODCS data contract written once its table was free",
            message="Contracts this source wrote to the table in the previous run "
            "held it while this run was read. This run moved them elsewhere or "
            "stopped writing them (a contract id or prefix change, a removed or "
            "re-keyed entry), so this contract was written, and the ones no "
            "longer written were soft-deleted. A soft-deleted contract can be "
            "restored.",
            context=f"file={_reportable_url(held.source_uri)} table={held.table_urn} "
            f"new={contract_urn} "
            f"moved={', '.join(sorted(held.blockers - stale)) or 'none'} "
            f"removed={', '.join(sorted(gone)) or 'none'}",
            log=False,
        )

    def _finish_unwritten(
        self,
        writing: Set[str],
        failed: Set[str],
        held_back: Set[str],
        unread: List[str],
        removed: Set[str],
    ) -> Iterable[MetadataWorkUnit]:
        """Reports and keeps the held contracts not written, and the tables of
        entries dropped for a shared urn; with part of the run unread, keeps
        everything the previous run wrote, so stale removal removes nothing."""
        for contract_urn, held in self._held_contracts.items():
            if contract_urn not in writing and contract_urn not in failed:
                self._report_still_held(
                    contract_urn, held, unread, removed, contract_urn in held_back
                )
        for contract_urn, held in self._superseded_holds:
            # Its old-key contracts too: the entry written elsewhere replaced
            # only those linked to its own table.
            kept = (
                self._unwritten_blockers(held)
                | (held.replacing - set(self._contract_entities))
            ) - removed
            for urn in kept:
                self._keep_contract(urn)
            self._warn_table_has_contract(
                "Another schema entry with the same data contract urn took it, or "
                "holds it if it wasn't written either (see its warning), so this "
                "table keeps the contracts an earlier run wrote. Its assertions were "
                "written. Give each schema entry a unique id or name.",
                held.source_uri,
                held.table_urn,
                contract_urn,
                held.blockers,
                f" kept={', '.join(sorted(kept)) or 'none'} holder="
                + (
                    "written"
                    if contract_urn in self._contract_entities
                    else "unwritten"
                ),
            )
        self._keep_contracts_for_new_keys(removed)
        if unread:
            self._pause_stale_removal(unread, removed)
        yield from ()

    def _pause_stale_removal(self, unread: List[str], removed: Set[str]) -> None:
        previous = self._previous_run_contract_urns() - removed
        if not previous:
            return
        # Anything the previous run wrote may come from what couldn't be read.
        for urn in previous:
            self._keep_from_stale_removal(urn)
        context = f"unread={', '.join(unread[:5])}"
        if len(unread) > 5:
            context += f" (+{len(unread) - 5} more)"
        self.report.warning(
            title="Stale removal paused: part of the ODCS run couldn't be read",
            message="Nothing an earlier run wrote is soft-deleted in this run, since "
            "what couldn't be read may still write it. Fix or remove what couldn't "
            "be read to resume stale removal.",
            context=context,
        )

    def _build_held_contracts(
        self, unread: bool
    ) -> Tuple[Set[str], Dict[str, List[MetadataWorkUnit]], Set[str]]:
        """Builds the contracts to write before anything is written or removed.
        One that fails stays where an earlier run left it, and the others are
        decided again, so none is written to a table it was expected to leave."""
        failed: Set[str] = set()
        built: Dict[str, List[MetadataWorkUnit]] = {}
        while True:
            writing = self._tables_freed_this_run(unread, failed)
            failed_now = False
            for contract_urn in [u for u in self._held_contracts if u in writing]:
                if contract_urn in built:
                    continue
                held = self._held_contracts[contract_urn]
                try:
                    built[contract_urn] = list(
                        self._emit_data_contract(
                            held.contract,
                            held.table_urn,
                            held.assertions,
                            is_primary_source=True,
                            contract_urn=contract_urn,
                            raw_contract=held.raw_contract,
                        )
                    )
                except Exception as e:
                    failed.add(contract_urn)
                    failed_now = True
                    self.report.data_contracts_skipped_build_failed += 1
                    self.report.warning(
                        title="Could not write a held ODCS data contract",
                        message="The table keeps the contracts an earlier run wrote. "
                        "Its assertions were written.",
                        context=f"file={_reportable_url(held.source_uri)} table={held.table_urn} "
                        f"urn={contract_urn} "
                        f"existing={', '.join(sorted(held.blockers)) or 'none'}",
                        exc=e,
                    )
                    self._keep_unwritten(
                        contract_urn,
                        held.replacing | self._unwritten_blockers(held),
                        held.linked,
                    )
            if not failed_now:
                break
        for contract_urn in set(built) - writing:
            # Built, then held back by another's failure: not written after all.
            self.report.data_contracts_emitted -= 1
            self._emitted_contract_urns.discard(contract_urn)
            del built[contract_urn]
        return writing, built, failed

    def _held_back_by(self, failed: Set[str]) -> Set[str]:
        """Held contracts that stay where an earlier run left them: those that
        failed to write, and the held ones on their tables, transitively, so a
        failed write never leaves its table without the contract it had."""
        stay = set(failed)
        frontier = list(failed)
        while frontier:
            for urn in self._held_contracts[frontier.pop()].blockers:
                if urn in self._held_contracts and urn not in stay:
                    stay.add(urn)
                    frontier.append(urn)
        return stay

    def _unread_input_names(self) -> List[str]:
        """Files, contracts and paths this run couldn't read, or a reason the
        run is incomplete: any of them may still write a blocker."""
        unread = [*self.report.files_skipped, *self._unread_inputs]
        if self.report.contracts_skipped > self._contracts_without_bindings + len(
            self.report.files_skipped
        ):
            unread.append("a contract that failed to load or validate")
        if self.report.failures:
            unread.append("a failure reported in this run")
        return unread

    def _read_any_contract(self) -> bool:
        return bool(
            self.report.contracts_parsed or self.report.contracts_without_schema
        )

    def _unwritten_blockers(self, held: _HeldContract) -> Set[str]:
        """Blockers this run neither wrote, kept, nor holds."""
        return {
            urn
            for urn in held.blockers
            if urn not in self._contract_entities
            and urn not in self._kept_contract_urns
            and urn not in self._held_contracts
        }

    def _tables_freed_this_run(
        self, unread: bool, failed: Optional[Set[str]] = None
    ) -> Set[str]:
        """The held contracts to write. Starts from all of them and drops those
        whose table isn't free, then all but one for each table, until none
        changes: a blocker leaves the table if this run wrote it elsewhere, will
        write it elsewhere (a held contract still in the set), or no longer
        writes it. Of several on one table, one replacing its own old-key
        contract there goes first, then the first read. A contract that failed
        to write stays put."""
        stay = self._held_back_by(failed or set())
        writing = [u for u in self._held_contracts if u not in stay]
        while True:
            candidates = set(writing)
            freed = [
                urn
                for urn in writing
                if self._held_reason(urn, candidates, unread) is None
            ]
            first_for_table: Dict[str, str] = {}
            # Its old-key contract there blocks the others, so it goes first.
            for urn in sorted(
                freed, key=lambda u: not self._held_contracts[u].replacing
            ):
                first_for_table.setdefault(self._held_contracts[urn].table_urn, urn)
            kept = [
                urn
                for urn in freed
                if first_for_table[self._held_contracts[urn].table_urn] == urn
            ]
            if kept == writing:
                return set(writing)
            writing = kept

    def _held_reason(
        self, contract_urn: str, writing: Set[str], unread: bool
    ) -> Optional[str]:
        """Why a held contract can't be written, or None if its table is free."""
        held = self._held_contracts[contract_urn]
        claimed = self._physical_contract_claims.get(held.table_urn)
        if claimed not in (None, contract_urn):
            return "claimed"
        if contract_urn in self._kept_contract_urns:
            # Kept where an earlier run wrote it (a failed lookup there).
            return "kept"
        if (
            unread
            and not held.linked
            and contract_urn in self._previous_run_contract_urns()
        ):
            # It lives on another table, which what couldn't be read may still
            # need: contracts don't move between tables until all is read.
            return "not-moved"
        for urn in sorted(held.blockers):
            if urn in self._contract_entities:
                if self._contract_entities[urn] == held.table_urn:
                    return "still-written"
            elif urn in self._held_contracts:
                if urn not in writing:
                    return "kept"
                if self._held_contracts[urn].table_urn == held.table_urn:
                    return "claimed"
            elif urn in self._kept_contract_urns or self._kept_for_a_new_key(
                urn, writing
            ):
                return "kept"
            elif unread:
                return "unread"
        for urn in sorted(held.replacing):
            # Kept for another reason (a second file with the contract id, a
            # failed lookup), so it isn't replaced as an old key either.
            if urn in self._kept_contract_urns:
                return "kept"
        for urn in sorted(held.replacing - {held.name_urn}):
            # An old key not surely its own (an id changed or was dropped) may be
            # another entry's whose new key isn't written: it stays for that one.
            if self._kept_for_a_new_key(urn, writing):
                return "kept"
        return None

    def _kept_for_a_new_key(self, urn: str, writing: Set[str]) -> bool:
        """A contract no schema entry has any more, from an ODCS contract with
        an entry whose new key isn't written (still held and not in `writing`,
        or already unwritten). It may be that entry's contract under its old
        key, possibly on another table, so it stays until the new one is
        written."""
        if urn in self._entry_contract_urns:
            return False
        prefix = _contract_urn_owner_prefix(urn)
        previous = self._previous_run_contract_urns()
        unwritten = self._unwritten_contract_urns | {
            u for u in self._held_contracts if u not in writing
        }
        return any(u.startswith(prefix) and u not in previous for u in unwritten)

    def _keep_contracts_for_new_keys(self, removed: Set[str]) -> None:
        """Keeps, and reports, what `_kept_for_a_new_key` held in place."""
        previous = self._previous_run_contract_urns()
        new_keys: Dict[str, List[str]] = {}
        for urn in sorted(self._unwritten_contract_urns - previous):
            new_keys.setdefault(_contract_urn_owner_prefix(urn), []).append(urn)
        for prefix, urns in sorted(new_keys.items()):
            kept = {
                urn
                for urn in previous
                if urn.startswith(prefix) and urn not in self._entry_contract_urns
            } - removed
            if not kept:
                continue
            for urn in kept:
                self._keep_contract(urn)
            self.report.warning(
                title="ODCS data contracts kept for a schema entry's new key",
                message="A schema entry of this ODCS contract has a new key (it "
                "gained or changed its id, or is new) and its data contract under "
                "that key wasn't written in this run, so the contracts an earlier "
                "run wrote for this ODCS contract that no entry has now are kept, "
                "not stale-removed: one may be that entry's contract under its old "
                "key. They are removed in the first run that writes the new one.",
                context=f"new={', '.join(urns)} kept={', '.join(sorted(kept))}",
            )

    def _report_still_held(
        self,
        contract_urn: str,
        held: _HeldContract,
        unread: List[str],
        removed: Set[str],
        held_back: bool = False,
    ) -> None:
        reason = self._held_reason(contract_urn, set(), bool(unread))
        claimed = self._physical_contract_claims.get(held.table_urn)
        existing = sorted(held.blockers)
        if reason == "claimed" and claimed not in (None, contract_urn):
            existing = [str(claimed)]
        messages = {
            "claimed": "Another ODCS schema entry wrote its data contract to this "
            "table in this run, and DataHub shows one per dataset, so this one was "
            "not written. Its assertions were.",
            "still-written": "Another schema entry of this source still writes its "
            "data contract to this table, and DataHub shows one per dataset, so this "
            "one was not written. Its assertions were. Bind one entry per table.",
            "kept": "The contract this source wrote to the table earlier was kept in "
            "this run (a failed lookup, or a move that couldn't be made), so this one "
            "was not written. Its assertions were. It is decided again next run; "
            "don't delete the kept contract.",
            "not-moved": "Part of this run couldn't be read, so data contracts don't "
            "move between tables in this run: this one stays on the table an "
            "earlier run wrote it to. Its assertions were. Fix what couldn't be "
            "read to let it move.",
            "unread": "Part of this run couldn't be read, and it may still write the "
            "contracts this source put on the table earlier, so those were kept and "
            "this one was not written. Its assertions were. Fix what couldn't be "
            "read; don't delete the kept contracts.",
        }
        message = messages.get(reason or "kept", messages["kept"])
        extra = ""
        if unread or held_back:
            # Whatever the reported reason, part of the run may still write
            # these, or a failed write left this contract where it was.
            for urn in self._unwritten_blockers(held) - removed:
                self._keep_contract(urn)
        if reason in ("unread", "not-moved"):
            extra = f" unread={', '.join(unread[:5])}"
            if len(unread) > 5:
                extra += f" (+{len(unread) - 5} more)"
        self._warn_table_has_contract(
            message, held.source_uri, held.table_urn, contract_urn, existing, extra
        )
        self._keep_unwritten(contract_urn, held.replacing - removed, held.linked)

    def _replaced_contracts(
        self, contract_urn: str, current_urns: Set[str], linked: List[str]
    ) -> Set[str]:
        """Linked contracts of this ODCS contract under a schema entry key it no
        longer has (an entry that gained or changed its id), which this run
        replaces: written by the previous run, with remove_stale_metadata on."""
        own_prefix = _contract_urn_owner_prefix(contract_urn)
        old_keys = {
            urn
            for urn in linked
            if urn.startswith(own_prefix) and urn not in current_urns
        }
        if not old_keys:
            return set()
        return old_keys & self._previous_run_contract_urns()

    def _keep_earlier_contracts(
        self, contract_urn: str, table_urn: str, source_uri: str, error: Exception
    ) -> None:
        """After a failed lookup, keeps every contract this ODCS contract's
        previous run wrote, including an entry's old-key one, so stale removal
        can't leave the table without its contract."""
        own_prefix = _contract_urn_owner_prefix(contract_urn)
        earlier = {
            urn
            for urn in self._previous_run_contract_urns()
            if urn.startswith(own_prefix)
        }
        self.report.warning(
            title="Could not read the physical table's data contracts",
            message="No data contract was written to the table in this run, and those "
            "an earlier run wrote are kept. Its assertions were.",
            context=f"file={_reportable_url(source_uri)} table={table_urn} "
            f"kept={', '.join(sorted(earlier)) or 'none'}",
            exc=error,
        )
        for urn in earlier:
            self._keep_contract(urn)

    def _previous_run_contract_urns(self) -> Set[str]:
        """Urns the previous run wrote, when stale removal is on, here or in a
        caller that gave them; else none."""
        if self._caller_keeps_state:
            return self._previous_run_urns or set()
        stateful = self.config.stateful_ingestion
        if not (stateful and stateful.enabled and stateful.remove_stale_metadata):
            return set()
        if self._previous_run_urns is None:
            try:
                last = self.state_provider.get_last_checkpoint(
                    self.stale_entity_removal_handler.job_id, GenericCheckpointState
                )
                self._previous_run_urns = set(last.state.urns) if last else set()
            except Exception as e:
                # A failure, so stale removal removes nothing; with no previous
                # urns, no contract is held, replaced or soft-deleted either.
                self._previous_run_urns = set()
                self.report.failure(
                    title="Could not read the previous ODCS run's state",
                    message="Stale removal is skipped in this run, and no data "
                    "contract an earlier run wrote was replaced or moved.",
                    context=self.stale_entity_removal_handler.job_id,
                    exc=e,
                )
        return self._previous_run_urns

    @property
    def _schema_entry_id_used(self) -> bool:
        """A schema entry's id keys id-keyed urns: the data contract's, and the
        attribution of the glossary terms a contract puts on a table."""
        return self.config.data_contract_urn is DataContractUrnMode.ID and (
            self.config.emit_data_contract
            or bool(self.config.retention_glossary_terms)
            or self.config.bind_to_physical_dataset
        )

    def _linked_contracts(self, graph: DataHubGraph, table_urn: str) -> List[str]:
        # Read once per table per run; this run's own writes are tracked by
        # _physical_contract_claims.
        if table_urn not in self._linked_contracts_by_table:
            self._linked_contracts_by_table[table_urn] = [
                related.urn
                for related in graph.get_related_entities(
                    entity_urn=table_urn,
                    relationship_types=[_CONTRACT_FOR_RELATIONSHIP],
                    direction=RelationshipDirection.INCOMING,
                )
            ]
        return self._linked_contracts_by_table[table_urn]

    def _other_live_contracts(
        self, graph: DataHubGraph, own_urns: Set[str], linked: List[str]
    ) -> List[str]:
        others = [urn for urn in linked if urn not in own_urns]
        unread = [urn for urn in others if urn not in self._contract_is_live]
        if unread:
            aspects_by_urn = graph.get_entities(
                entity_name=DataContractUrn.ENTITY_TYPE,
                urns=unread,
                aspects=[
                    DataContractPropertiesClass.ASPECT_NAME,
                    StatusClass.ASPECT_NAME,
                ],
            )
            for urn in unread:
                aspects = aspects_by_urn.get(urn, {})
                entry = aspects.get(StatusClass.ASPECT_NAME)
                status = entry[0] if entry is not None else None
                # No properties: hard-deleted while the relationship index
                # still links it. Archived counts as gone, as it does for the
                # server's contract selection, which skips it.
                self._contract_is_live[urn] = (
                    DataContractPropertiesClass.ASPECT_NAME in aspects
                    and not _is_removed_or_archived(status)
                )
        return [urn for urn in others if self._contract_is_live[urn]]

    def _emit_data_contract(
        self,
        contract: ODCSContract,
        entity_urn: str,
        assertions: _ContractAssertions,
        is_primary_source: bool,
        contract_urn: Optional[str] = None,
        raw_contract: Optional[str] = None,
    ) -> Iterable[MetadataWorkUnit]:
        # A contract only means something if it pins at least one assertion.
        if assertions.is_empty:
            self.report.data_contracts_skipped_no_assertions += 1
            return
        context = f"contract={contract.id} entity={entity_urn}"
        # A status mapping to a stage is left unwritten when this run can't
        # read the stages, rather than written whole without one.
        write_status = contract_lifecycle_stage(
            contract
        ) is None or not self._contract_stages_unknown(context)
        stage = self._contract_stage(contract, context) if write_status else None
        emitted_urn, contract_mcps = odcs_to_data_contract_mcps(
            contract=contract,
            entity_urn=entity_urn,
            schema_assertion_urn=assertions.schema_urn,
            data_quality_assertion_urns=assertions.quality_urns,
            freshness_assertion_urns=assertions.freshness_urns,
            contract_urn=contract_urn,
            raw_contract=raw_contract,
            lifecycle_stage=stage,
            write_status=write_status,
        )
        if emitted_urn is None:
            return
        # Built before it is counted, so a failure leaves it uncounted.
        workunits = [
            mcp.as_workunit(is_primary_source=is_primary_source)
            for mcp in contract_mcps
        ]
        self.report.data_contracts_emitted += 1
        if stage is not None:
            stages = self.report.data_contract_lifecycle_stages
            stages[stage] = stages.get(stage, 0) + 1
        self._emitted_contract_urns.add(emitted_urn)
        yield from workunits

    def _record_data_product_asset(
        self, contract: ODCSContract, binding: PhysicalBinding, source_uri: str
    ) -> None:
        if not self.config.emit_data_product_association:
            return
        raw = (contract.dataProduct or "").strip()
        if not raw:
            return
        if is_contract_retired(contract):
            self.report.info(
                title="Retired ODCS contract not added to its data product",
                message="A retired contract adds nothing to its data product; a "
                "membership an earlier run added is kept.",
                context=f"file={_reportable_url(source_uri)} contract={contract.id} product={raw}",
                log=False,
            )
            return
        # Use the intended physical target (binding.physical_urn), not the
        # verification-gated physical_urn: membership is additive and never
        # stale-removed, so a target that flips between runs (logical on a verify
        # miss, physical once it resolves) would leave the product with both
        # ports. Fall back to logical only when there is no physical binding.
        asset_urn = binding.physical_urn or binding.logical_urn
        if raw not in self._data_product_urns:
            resolution = self._resolve_data_product(raw, contract, source_uri)
            self._data_product_urns[raw] = resolution
            if resolution.urn is None:
                self.report.data_products_unresolved += 1
        resolution = self._data_product_urns[raw]
        if resolution.urn is None:
            return
        membership = self._data_product_ports.setdefault(
            resolution.urn, _DataProductMembership()
        )
        membership.add(asset_urn)
        if resolution.created_name is not None:
            membership.created_name = resolution.created_name

    def _resolve_data_product(
        self, raw: str, contract: ODCSContract, source_uri: str
    ) -> _EntityResolution:
        """Resolve a `dataProduct` value to a product urn, if resolvable.

        Tried as an id first, then matched against product display names. A value
        matching neither is reported rather than invented, unless
        `verify_data_product_exists` is off. The unresolved counter is bumped once
        by the caller; this only emits the diagnostic warning per case.
        """
        context = f"file={_reportable_url(source_uri)} contract={contract.id} dataProduct={raw}"
        try:
            by_id: Optional[str] = odcs_to_data_product_urn(raw)
        except InvalidUrnError:
            by_id = None
        # `is not False` also covers the no-graph case (file sink), where the
        # id-derived urn is emitted unverified.
        if by_id is not None and self._urn_exists_in_graph(by_id) is not False:
            self.report.data_products_resolved_by_id += 1
            return _EntityResolution(urn=by_id)

        by_name = self._resolve_by_name(
            raw,
            context,
            DataProductUrn.ENTITY_TYPE,
            DataProductPropertiesClass,
            label="Data Product",
            field_name="dataProduct",
        )
        if by_name is not None:
            if by_name.urn is not None:
                self.report.data_products_resolved_by_name += 1
            return by_name

        if not self.config.verify_data_product_exists and by_id is not None:
            # The graph was definitive that no product exists at this id (a
            # missing graph returned above), so seeding it overwrites nothing.
            # Name the new product after the urn's id, never the raw value, which
            # may be a full `urn:li:dataProduct:...` string.
            created_name = DataProductUrn.from_string(by_id).id
            self.report.data_products_created += 1
            self.report.info(
                title="Created new Data Product",
                message=(
                    "No product matched this `dataProduct` value, so a new one was "
                    "created (verify_data_product_exists is off)."
                ),
                context=f"{context} created={by_id}",
            )
            return _EntityResolution(urn=by_id, created_name=created_name)

        no_id_message = (
            "No Data Product matches this value by id or by name, so the "
            "contract's datasets were not added to one. Create the product "
            "first, or set `verify_data_product_exists: false` to have ODCS "
            "create it."
            if by_id is not None
            else "No Data Product matches this value by name, and the value "
            "cannot be an id. Rename the product to match, or set "
            "`dataProduct` to the product's id or full urn."
        )
        self.report.warning(
            title="ODCS dataProduct not found in DataHub",
            message=no_id_message,
            context=context,
        )
        return _EntityResolution()

    def _resolve_by_name(
        self,
        raw: str,
        context: str,
        entity_type: str,
        properties_cls: Union[
            Type[DataProductPropertiesClass], Type[DomainPropertiesClass]
        ],
        label: str,
        field_name: str,
    ) -> Optional[_EntityResolution]:
        """The name-match step shared by `dataProduct` and `domain` resolution.

        Returns None when nothing carries this name, leaving the caller's own
        missing-entity policy (create or report). Otherwise returns the single
        match, or an unresolved result when the search was uncertain or matched
        several entities.
        """
        by_name = self._entities_named(raw, entity_type, properties_cls, label)
        if by_name is None:
            # The search failed rather than coming back empty. A failure is not
            # proof the entity is absent, so leave the contract unresolved instead
            # of seeding a duplicate at the id-derived urn. Already warned about
            # in `_entities_named`.
            return _EntityResolution()
        if len(by_name) == 1:
            return _EntityResolution(urn=by_name[0])
        if len(by_name) > 1:
            self.report.warning(
                title=f"ODCS {field_name} matches several {label}s",
                message=(
                    f"More than one {label} carries this name, so the contract's "
                    f"datasets were linked to none of them. Set `{field_name}` to "
                    "the id of the intended one, or to its full urn."
                ),
                context=f"{context} matches={', '.join(sorted(by_name))}",
            )
            return _EntityResolution()
        return None

    def _entities_named(
        self,
        name: str,
        entity_type: str,
        properties_cls: Union[
            Type[DataProductPropertiesClass], Type[DomainPropertiesClass]
        ],
        label: str,
    ) -> Optional[List[str]]:
        """Urns of every `entity_type` entity whose display name equals `name`.

        Returns None whenever the result is uncertain rather than definitive, so
        the caller can distinguish that from a genuine empty result and never
        seed an entity off the back of it. That covers both a failed search (a
        graph error) and a candidate whose aspect read failed while fewer than
        two matches were confirmed — an unreadable candidate could be a
        same-named duplicate, so the partial view is neither a trustworthy miss
        nor a trustworthy unique match. The server-side filter is a prefilter;
        each candidate is confirmed against the persisted
        `name` of its `properties_cls` aspect.
        """
        graph = self.ctx.graph
        if graph is None:
            return []
        wanted = name.casefold()
        try:
            # Case-insensitive exact name match (IEQUAL). A relevance-ranked
            # full-text `query=name` searches every field and, once capped, can
            # rank the true `name` match past the cap and
            # miss it; a plain EQUAL is case-sensitive, but the match is
            # documented as case-insensitive. Materialize here: the filter
            # scrolls lazily, so the search's network calls happen as the
            # iterator is drained and belong inside this try, not the confirm
            # loop below.
            candidates = list(
                graph.get_urns_by_filter(
                    entity_types=[entity_type],
                    extraFilters=[
                        {"field": "name", "condition": "IEQUAL", "values": [name]}
                    ],
                )
            )
        except Exception as e:
            self.report.warning(
                title=f"Could not search {label}s by name",
                message=(
                    f"Graph lookup failed, so a value that names a {label} rather "
                    "than identifying it could not be resolved."
                ),
                context=f"{label}={name}",
                exc=e,
            )
            return None
        matches: List[str] = []
        had_read_error = False
        for urn in candidates:
            try:
                props = graph.get_aspect(urn, properties_cls)
            except Exception as e:
                # A single unreadable candidate must not abort the loop; keep
                # confirming the rest, but remember the view is now incomplete.
                had_read_error = True
                self.report.warning(
                    title=f"Could not read a {label} while matching by name",
                    message=(
                        f"A candidate {label}'s properties could not be read, so "
                        "it was skipped while matching by name."
                    ),
                    context=f"{label}={name} candidate={urn}",
                    exc=e,
                )
                continue
            if props is not None and (props.name or "").strip().casefold() == wanted:
                matches.append(urn)
        # An unreadable candidate might itself be a same-named entity, so a
        # partial view can be trusted as neither a definitive miss (which would
        # seed a stub) nor a unique match (which could mask a duplicate). Only a
        # >=2 result is safe under that uncertainty — it is ambiguous either way;
        # anything less is reported unresolved rather than guessed.
        if had_read_error and len(matches) < 2:
            return None
        return matches

    def _emit_data_product_output_ports(self) -> Iterable[MetadataWorkUnit]:
        for product_urn, membership in self._data_product_ports.items():
            # Best-effort, opt-in feature: a failure on one product must not lose
            # the others or fail the run (this runs after every contract has been
            # sent to the sink), so isolate each product's emission.
            try:
                yield from self._data_product_output_port_workunits(
                    product_urn, membership
                )
            except Exception as e:
                self.report.warning(
                    title="Failed to emit Data Product output ports",
                    message="The contract's datasets were not added to this "
                    "product; the rest of the run is unaffected.",
                    context=product_urn,
                    exc=e,
                )

    def _data_product_output_port_workunits(
        self, product_urn: str, membership: _DataProductMembership
    ) -> Iterable[MetadataWorkUnit]:
        if membership.created_name is not None:
            # AutoStatusAspectProcessor only sets status on primary-source
            # workunits, and these are not, so spell it out for a new product.
            yield MetadataChangeProposalWrapper(
                entityUrn=product_urn, aspect=StatusClass(removed=False)
            ).as_workunit(is_primary_source=False)
        # Non-primary: the product is curated in DataHub, so ODCS must never
        # stale-remove it when a contract stops naming it.
        for mcp in odcs_to_data_product_output_port_mcps(
            product_urn, membership.asset_urns, name=membership.created_name
        ):
            yield MetadataWorkUnit(
                id=MetadataWorkUnit.generate_workunit_id(mcp),
                mcp_raw=mcp,
                is_primary_source=False,
            )
        self.report.data_product_output_ports_emitted += len(membership.asset_urns)

    def _emit_domain_association(
        self, contract: ODCSContract, logical_urn: str, source_uri: str
    ) -> Iterable[MetadataWorkUnit]:
        if not self.config.emit_domain_association:
            return
        raw = (contract.domain or "").strip()
        domains: List[str] = []
        if raw:
            if raw not in self._domain_urns:
                # Cache an unresolved placeholder first: if resolution raises,
                # later datasets naming this value skip it instead of failing again.
                self._domain_urns[raw] = _EntityResolution()
                resolution = self._resolve_domain(raw, contract, source_uri)
                self._domain_urns[raw] = resolution
                if resolution.urn is None:
                    self.report.domains_unresolved += 1
                elif resolution.created_name is not None:
                    # Once per value, and a reused case variant carries no name,
                    # so each created domain is written once.
                    yield from self._created_domain_workunits(
                        resolution.urn, resolution.created_name
                    )
            resolution = self._domain_urns[raw]
            if resolution.urn is None:
                # Leave the dataset's current domain alone: an unresolved value
                # (often a transient lookup failure) is not a request to clear it.
                return
            domains = [resolution.urn]
        # The logical dataset is ODCS-owned, so the contract decides its domain:
        # a contract without `domain` clears it.
        yield MetadataChangeProposalWrapper(
            entityUrn=logical_urn, aspect=DomainsClass(domains=domains)
        ).as_workunit()

    def _created_domain_workunits(
        self, domain_urn: str, name: str
    ) -> Iterable[MetadataWorkUnit]:
        # Non-primary: a domain outlives the contracts that named it, so ODCS
        # must never stale-remove it. Status is spelled out because
        # AutoStatusAspectProcessor only covers primary-source workunits.
        for aspect in (
            DomainPropertiesClass(name=name, description=_CREATED_DOMAIN_DESCRIPTION),
            StatusClass(removed=False),
        ):
            yield MetadataChangeProposalWrapper(
                entityUrn=domain_urn, aspect=aspect
            ).as_workunit(is_primary_source=False)

    def _resolve_domain(
        self, raw: str, contract: ODCSContract, source_uri: str
    ) -> _EntityResolution:
        """Resolve a `domain` value to a Domain urn, creating the domain if allowed.

        Tried as an id first, then matched against domain names. A value matching
        neither is created at its id-derived urn (unless `verify_domain_exists`),
        but only once the graph has definitively shown it is absent.
        """
        context = (
            f"file={_reportable_url(source_uri)} contract={contract.id} domain={raw}"
        )
        try:
            by_id: Optional[str] = odcs_to_domain_urn(raw)
        except InvalidUrnError:
            by_id = None
        if self.ctx.graph is None:
            return self._unverified_domain(by_id, context)
        if by_id is not None:
            exists = self._urn_exists_in_graph(by_id)
            if by_id in self._urn_verify_failed:
                # The existence check failed open. Assigning the id-derived urn
                # would replace the dataset's real domain with one that may not
                # exist.
                self.report.warning(
                    title="ODCS domain could not be verified",
                    message=(
                        "The DataHub lookup failed, so the contract's datasets keep "
                        "their current domain. Rerun when DataHub is reachable."
                    ),
                    context=context,
                )
                return _EntityResolution()
            if exists:
                self.report.domains_resolved_by_id += 1
                return _EntityResolution(urn=by_id)

        by_name = self._resolve_by_name(
            raw,
            context,
            DomainUrn.ENTITY_TYPE,
            DomainPropertiesClass,
            label="Domain",
            field_name="domain",
        )
        if by_name is not None:
            if by_name.urn is not None:
                self.report.domains_resolved_by_name += 1
            return by_name

        if by_id is None:
            self.report.warning(
                title="ODCS domain not found in DataHub",
                message=(
                    "No Domain matches this value by name, and the value cannot be "
                    "an id, so no domain could be created for it. Rename the domain "
                    "to match, or set `domain` to the domain's id or urn."
                ),
                context=context,
            )
            return _EntityResolution()
        # Name the new domain after the urn's id, never the raw value, which may
        # be a full `urn:li:domain:...` string.
        created_name = DomainUrn.from_string(by_id).id
        created_earlier = self._created_domains_by_name.get(created_name.casefold())
        if created_earlier is not None:
            return _EntityResolution(urn=created_earlier)
        if self.config.verify_domain_exists:
            self.report.warning(
                title="ODCS domain not found in DataHub",
                message=(
                    "No Domain matches this value by id or by name, so none was set "
                    "on the contract's datasets. Create the domain first, or set "
                    "`verify_domain_exists: false` to have ODCS create it."
                ),
                context=context,
            )
            return _EntityResolution()
        self._created_domains_by_name[created_name.casefold()] = by_id
        self.report.domains_created += 1
        self.report.info(
            title="Created new Domain",
            message="No Domain matched this `domain` value, so a new one was created.",
            context=f"{context} created={by_id}",
        )
        return _EntityResolution(urn=by_id, created_name=created_name)

    def _unverified_domain(
        self, by_id: Optional[str], context: str
    ) -> _EntityResolution:
        """With no graph (file sink), use the id-derived urn without checking it."""
        if by_id is None:
            self.report.warning(
                title="ODCS domain not resolved: no DataHub graph",
                message=(
                    "The value cannot be an id, and matching it by name needs a "
                    "DataHub graph (datahub-rest sink), so no domain was set."
                ),
                context=context,
            )
            return _EntityResolution()
        self.report.warning(
            title="ODCS domain not verified: no DataHub graph",
            message=(
                "The domain was set by id without checking that it exists. A value "
                "that is a domain's name rather than its id points at no domain; "
                "use a datahub-rest sink to resolve names."
            ),
            context=f"{context} urn={by_id}",
        )
        return _EntityResolution(urn=by_id)

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        # Not started by get_workunits() when a source runs this one inside its own.
        nested = not self._run_started
        self._run_started = True
        yield from self._run_workunits()
        if nested:
            self._run_finished = True

    def _run_workunits(self) -> Iterable[MetadataWorkUnit]:
        if self._caller_state_unknown:
            # A failure, so the run counts as incomplete from the start.
            self.report.failure(
                title="The previous ODCS run's state is unknown",
                message="The pipeline running this source couldn't say what the "
                "previous run wrote, so nothing is cleaned up for a contract, table "
                "or column this run doesn't write. Until a run that knows, retired "
                "contracts' data contracts are kept, and that of a schema entry "
                "whose id changed isn't replaced. Table terms, descriptions and AI "
                "context that a contract read in this run no longer gives are still "
                "removed.",
            )
        with contextlib.ExitStack() as stack:
            checkout_dir: Optional[pathlib.Path] = None
            if self.config.git_info is not None:
                # Shallow-clone into a temp dir that lives for the whole scan;
                # the local walker then handles the checkout like any directory.
                tmp_dir = stack.enter_context(tempfile.TemporaryDirectory("odcs_git"))
                checkout_dir = self.config.git_info.clone(tmp_path=tmp_dir)
                self.report.git_checkout = str(checkout_dir)
                self._checkout_dir = checkout_dir
                self._link_to_checkout_branch(checkout_dir)

            for file_path in self._resolve_paths(checkout_dir):
                try:
                    yield from self._process_file(file_path)
                except Exception as e:
                    # Per spec, one bad file should not crash the whole ingestion.
                    self.report.warning(
                        title="Unhandled error processing ODCS file",
                        message="Skipping file due to unexpected error",
                        context=str(file_path),
                        exc=e,
                    )
                    self.report.files_skipped.append(str(file_path))
                    self.report.contracts_skipped += 1

        for uri in self._resolve_remote_uris():
            try:
                yield from self._process_uri(uri)
            except Exception as e:
                # Per spec, one bad file should not crash the whole ingestion.
                # A bug here must stay findable: where the URL's error text
                # can't be shown, where it was raised is.
                self._skip_remote_file(
                    uri,
                    title="Unhandled error processing ODCS file",
                    message="Skipping file due to unexpected error",
                    read_error=e,
                    with_frames=True,
                )
                self.report.contracts_skipped += 1

        yield from self._finish_held_contracts()
        self._report_unmatched_contract_overrides()
        # After all contracts are read, so a product named by several gets one patch.
        yield from self._emit_data_product_output_ports()
        yield from self._finish_retired_contracts()
        yield from self._clear_odcs_deprecations()
        yield from self._remove_dropped_terms()

        # Surface the silent-by-default case: logical datasets were emitted but
        # nothing bound to a physical dataset. Assertions are unaffected (they
        # target the logical dataset), but no logicalParent links were produced,
        # and the logical `odcs` datasets only render once the
        # LOGICAL_MODELS_ENABLED feature flag is enabled (off by default in OSS),
        # so the run can otherwise look like it did nothing.
        if (
            self.report.logical_datasets_emitted > 0
            and self.report.physical_bindings_resolved == 0
        ):
            self.report.info(
                title="ODCS resolved no physical bindings",
                message=(
                    f"{self.report.logical_datasets_emitted} logical `odcs` dataset(s) "
                    "were emitted (with their assertions), but none bound to a "
                    "physical dataset, so no logicalParent links were produced. "
                    "Logical Models also require the LOGICAL_MODELS_ENABLED feature "
                    "flag (off by default) to render in the UI. Declare typed "
                    "`servers[]` entries in the contract, or configure "
                    "`server_overrides` / `physical_urn_overrides`, to link physical "
                    "datasets."
                ),
            )

    def get_report(self) -> ODCSSourceReport:
        return self.report
