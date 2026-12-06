"""Load structured properties whose search field outlived an earlier delete.

A search index cannot drop a field. When a structured property is deleted, for
example by ``datahub datapack unload``, its field stays in the entity-index
mapping, and GMS rejects re-creating a property that maps to that field until
the indices are rebuilt. The loader then creates the property under a
deterministic new URN, ``<id>_reload<N>``, and rewrites the pack's references
to it. Because the name is deterministic, any later load, from any machine or
caller, finds the renamed property on the server and reuses it.
"""

import copy
import json
import logging
import re
from dataclasses import dataclass, field
from typing import (
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Set,
    TypeVar,
)

import click

from datahub.cli.datapack.time_shift import (
    JSON_CONTENT_TYPE,
    SERIALIZED_CONTENT_TYPE_FIELD,
    SERIALIZED_VALUE_FIELD,
)
from datahub.configuration.common import OperationalError
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    StatusClass,
    StructuredPropertyDefinitionClass,
    StructuredPropertyKeyClass,
    SystemMetadataClass,
)

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

STRUCTURED_PROPERTY_ENTITY_TYPE = "structuredProperty"
_URN_PREFIX = f"urn:li:{STRUCTURED_PROPERTY_ENTITY_TYPE}:"
_DEFINITION_ASPECT = StructuredPropertyDefinitionClass.ASPECT_NAME
_KEY_ASPECT = StructuredPropertyKeyClass.ASPECT_NAME

# Search filters and facets name a property as structuredProperties.<URN id>,
# optionally followed by a search subfield (StructuredPropertyUtils).
_FILTER_FIELD_PREFIX = "structuredProperties."
_FILTER_SUBFIELD_SUFFIXES = ("", ".keyword", ".delimited", ".ngram")

RENAME_SUFFIX = "_reload"
# Each unload and reload cycle uses the next number; this bounds the probing.
_MAX_RENAME_NUMBER = 50

# The rejection PropertyDefinitionValidator issues when the field is already in
# the mapping. The same validator says "Unable to verify Elasticsearch field"
# when the mapping lookup itself failed; that one is not a collision.
_EXISTING_FIELD_PATTERN = re.compile(
    r"Structured property Elasticsearch field '(?P<field>[^']+)' "
    r"\(from qualifiedName='(?P<qualified_name>[^']*)'\) already exists in the "
    r"entity-index mapping"
)
_UNVERIFIED_FIELD_MARKER = "Unable to verify Elasticsearch field"
_VERSIONED_FIELD_PREFIX = "_versioned."
# The logical value types StructuredPropertyUtils names a versioned field by.
_LOGICAL_VALUE_TYPES = frozenset({"string", "date", "number", "urn", "rich_text"})

# URNs per batched definition read when listing the server's properties.
_LIVE_READ_BATCH_SIZE = 100

_REINDEX_REMEDY = (
    "rebuild the entity indices with the SystemUpdate job (reindex) and load again"
)


@dataclass(frozen=True)
class PackPropertyDefinition:
    """A propertyDefinition record of the pack, as read from the pack file."""

    urn: str
    qualified_name: str
    version: Optional[str]
    value_type: Optional[str]
    record: Dict[str, object]

    @property
    def property_id(self) -> str:
        return self.urn[len(_URN_PREFIX) :]


@dataclass(frozen=True)
class PropertyRename:
    old_urn: str
    new_urn: str
    old_qualified_name: str
    new_qualified_name: str
    # With both set, the property has a versioned search field to rewrite too.
    version: Optional[str] = None
    value_type: Optional[str] = None

    @property
    def old_id(self) -> str:
        return self.old_urn[len(_URN_PREFIX) :]

    @property
    def new_id(self) -> str:
        return self.new_urn[len(_URN_PREFIX) :]


def _aspect_body(record: Dict[str, object]) -> object:
    aspect = record.get("aspect")
    if not isinstance(aspect, dict):
        return None
    if "json" in aspect:
        return aspect["json"]
    value = aspect.get(SERIALIZED_VALUE_FIELD)
    if (
        isinstance(value, str)
        and aspect.get(SERIALIZED_CONTENT_TYPE_FIELD) == JSON_CONTENT_TYPE
    ):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return None
    return None


def _set_aspect_body(record: Dict[str, object], body: object) -> None:
    aspect = record.get("aspect")
    if not isinstance(aspect, dict):
        return
    if "json" in aspect:
        aspect["json"] = body
    else:
        aspect[SERIALIZED_VALUE_FIELD] = json.dumps(body)


def pack_property_definition(record: object) -> Optional[PackPropertyDefinition]:
    """The structured property definition a pack record carries, if any."""
    if not isinstance(record, dict) or record.get("aspectName") != _DEFINITION_ASPECT:
        return None
    urn = record.get("entityUrn")
    if not isinstance(urn, str) or not urn.startswith(_URN_PREFIX):
        return None
    body = _aspect_body(record)
    if not isinstance(body, dict):
        return None
    qualified_name = body.get("qualifiedName")
    if not isinstance(qualified_name, str):
        return None
    version = body.get("version")
    value_type = body.get("valueType")
    return PackPropertyDefinition(
        urn=urn,
        qualified_name=qualified_name,
        version=version if isinstance(version, str) else None,
        value_type=value_type if isinstance(value_type, str) else None,
        record=record,
    )


def _logical_value_type(value_type: str) -> str:
    """The type segment of a versioned field (StructuredPropertyUtils)."""
    type_id = value_type.rsplit(":", 1)[-1]
    if type_id.startswith("datahub."):
        type_id = type_id.split(".")[1]
    type_id = type_id.lower()
    return type_id if type_id in _LOGICAL_VALUE_TYPES else "unknown"


def _versioned_field(
    qualified_name: str, version: Optional[str], value_type: Optional[str]
) -> Optional[str]:
    """The versioned search field of a definition, if it has one we can name."""
    if not version or value_type is None:
        return None
    normalized = qualified_name.replace(".", "_")
    return (
        f"{_VERSIONED_FIELD_PREFIX}{normalized}.{version}."
        f"{_logical_value_type(value_type)}"
    )


def _field_matches(
    qualified_name: str,
    version: Optional[str],
    value_type: Optional[str],
    es_field: str,
) -> bool:
    """Whether a definition maps to es_field (StructuredPropertyUtils)."""
    normalized = qualified_name.replace(".", "_")
    if version:
        versioned = _versioned_field(qualified_name, version, value_type)
        if versioned is not None:
            return es_field == versioned
        # Without a value type, any type of this name and version may own it.
        return es_field.startswith(f"{_VERSIONED_FIELD_PREFIX}{normalized}.{version}.")
    return es_field == normalized


class UrnRemapper:
    """Rewrites exact references to renamed structured properties.

    Rewritten are string values and map keys that equal a renamed URN, a URN
    embedded as a whole component of another URN (``(...,<urn>,...)``), and
    string values naming the property's search field
    (``structuredProperties.<id>``, or the versioned field path
    ``structuredProperties._versioned.<name>.<version>.<type>``). JSON-string
    aspects are parsed and rewritten the same way. Free text, and URNs that
    only share a prefix with a renamed one, are left alone.
    """

    def __init__(self, renames: Sequence[PropertyRename]) -> None:
        self._urns = {r.old_urn: r.new_urn for r in renames}
        self._filter_fields = {
            f"{_FILTER_FIELD_PREFIX}{r.old_id}{suffix}": (
                f"{_FILTER_FIELD_PREFIX}{r.new_id}{suffix}"
            )
            for r in renames
            for suffix in _FILTER_SUBFIELD_SUFFIXES
        }
        for r in renames:
            old_field = _versioned_field(r.old_qualified_name, r.version, r.value_type)
            new_field = _versioned_field(r.new_qualified_name, r.version, r.value_type)
            if old_field is None or new_field is None:
                continue
            for suffix in _FILTER_SUBFIELD_SUFFIXES:
                self._filter_fields[f"{_FILTER_FIELD_PREFIX}{old_field}{suffix}"] = (
                    f"{_FILTER_FIELD_PREFIX}{new_field}{suffix}"
                )
        self._renamed = {r.new_urn: r for r in renames}
        alternatives = "|".join(
            re.escape(urn) for urn in sorted(self._urns, key=len, reverse=True)
        )
        self._embedded = re.compile(f"(?<=[(,])(?:{alternatives})(?=[,)])")

    def _string(self, value: str) -> str:
        exact = self._urns.get(value) or self._filter_fields.get(value)
        if exact is not None:
            return exact
        if value.startswith("urn:li:") and "(" in value:
            return self._embedded.sub(lambda m: self._urns[m.group(0)], value)
        return value

    def _value(self, obj: object) -> object:
        if isinstance(obj, str):
            return self._string(obj)
        if isinstance(obj, list):
            return [self._value(item) for item in obj]
        if isinstance(obj, dict):
            return {
                self._urns.get(key, key): self._value(value)
                for key, value in obj.items()
            }
        return obj

    def remap_record(self, record: object) -> object:
        """A rewritten copy of a pack record, or the record itself if unchanged."""
        if not isinstance(record, dict):
            return record
        updated = self._value(record)
        assert isinstance(updated, dict)
        aspect = record.get("aspect")
        if isinstance(aspect, dict) and "json" not in aspect:
            body = _aspect_body(record)
            if body is not None:
                new_body = self._value(body)
                if new_body != body:
                    _set_aspect_body(updated, new_body)
        self._set_identity(updated)
        return record if updated == record else updated

    def remap_records(self, records: List[object]) -> bool:
        """Rewrite records in place. True if any changed."""
        changed = False
        for i, record in enumerate(records):
            updated = self.remap_record(record)
            if updated is not record:
                records[i] = updated
                changed = True
        return changed

    def _set_identity(self, record: Dict[str, object]) -> None:
        """Keep a renamed property's key id and qualified name with its URN."""
        rename = self._renamed.get(str(record.get("entityUrn")))
        if rename is None:
            return
        body = _aspect_body(record)
        if not isinstance(body, dict):
            return
        aspect_name = record.get("aspectName")
        if aspect_name == _KEY_ASPECT:
            body["id"] = rename.new_id
        elif aspect_name == _DEFINITION_ASPECT:
            body["qualifiedName"] = rename.new_qualified_name
        else:
            return
        _set_aspect_body(record, body)


def _candidate(definition: PackPropertyDefinition, number: int) -> PropertyRename:
    suffix = f"{RENAME_SUFFIX}{number}" if number else ""
    return PropertyRename(
        old_urn=definition.urn,
        new_urn=f"{definition.urn}{suffix}",
        old_qualified_name=definition.qualified_name,
        new_qualified_name=f"{definition.qualified_name}{suffix}",
        version=definition.version,
        value_type=definition.value_type,
    )


@dataclass
class _Rejection:
    """Why GMS refused to create a property definition."""

    # The surviving search field, when the rejection is the existing-field one
    # for this property. None for every other rejection.
    es_field: Optional[str]
    message: str


def _rejection(error: OperationalError, qualified_name: str) -> _Rejection:
    message = f"{error.message} {error.info.get('message', '')}"
    match = _EXISTING_FIELD_PATTERN.search(message)
    es_field = None
    if (
        match is not None
        and match.group("qualified_name") == qualified_name
        # A failed mapping lookup is transient, never a reason to rename.
        # Defensive: today the validator returns one message or the other for
        # an item, and the lookup failure text does not match the pattern.
        and _UNVERIFIED_FIELD_MARKER not in message
    ):
        es_field = match.group("field")
    return _Rejection(
        es_field=es_field, message=str(error.info.get("message") or error.message)
    )


@dataclass
class _Traces:
    """What is left on the server of a property without a definition."""

    soft_deleted: bool = False
    key_only: bool = False

    @property
    def exists(self) -> bool:
        return self.soft_deleted or self.key_only

    def describe(self) -> str:
        if self.soft_deleted:
            return "it was soft-deleted earlier"
        if self.key_only:
            return "its definition was removed earlier"
        return "it, or a property with the same field, was hard-deleted earlier"


@dataclass
class PlannedRenames:
    # Copies an earlier load created, which a load would reuse.
    reused: List[PropertyRename] = field(default_factory=list)
    # Properties removed from the server earlier, with the URN a load would
    # create them as if their search field is still in the index.
    likely: List[PropertyRename] = field(default_factory=list)
    # Soft-deleted properties, which a load always creates under this URN:
    # GMS rejects every write to a soft-deleted definition.
    soft_deleted: List[PropertyRename] = field(default_factory=list)
    new_count: int = 0


@dataclass
class PropertyRenameResolver:
    """Decides, per pack definition, which URN the property is loaded under.

    ``prepare`` turns a raw pack record into the record ingestion would send
    (schema downshift, systemMetadata cleanup, time shift). It returns None
    when the server cannot accept the record.
    """

    graph: DataHubGraph
    definitions: Sequence[PackPropertyDefinition]
    run_id: str
    prepare: Callable[[Dict[str, object]], Optional[Dict[str, object]]]
    allow_rename: bool = True
    _server_definitions: Dict[str, Optional[StructuredPropertyDefinitionClass]] = field(
        default_factory=dict, init=False
    )
    _live_definitions: Optional[Dict[str, StructuredPropertyDefinitionClass]] = field(
        default=None, init=False
    )
    # Reads are sequential GETs, and the same URN is probed by the existing-copy
    # search, the rename loop and the announcement, so each is read once.
    _server_traces: Dict[str, _Traces] = field(default_factory=dict, init=False)
    _pack_urn_set: Optional[Set[str]] = field(default=None, init=False)

    @property
    def _pack_urns(self) -> Set[str]:
        if self._pack_urn_set is None:
            self._pack_urn_set = {d.urn for d in self.definitions}
        return self._pack_urn_set

    def resolve(self) -> List[PropertyRename]:
        renames: List[PropertyRename] = []
        for definition in self.definitions:
            rename = self._resolve_one(definition)
            if rename is not None:
                renames.append(rename)
        return renames

    def plan(self) -> PlannedRenames:
        """What resolve() would do, using reads only.

        Whether a field is still in the index can only be learned by writing,
        so a property removed earlier is reported as a likely rename.
        """
        plan = PlannedRenames()
        for definition in self.definitions:
            if (
                not self._traces(definition.urn).soft_deleted
                and self._server_definition(definition.urn) is not None
            ):
                continue
            traces = self._traces(definition.urn)
            # Without renaming, resolve() fails on a soft-deleted property
            # before it looks for a copy, so the copy is never used.
            existing = (
                self.find_existing_copy(definition)
                if self.allow_rename or not traces.soft_deleted
                else None
            )
            if existing is not None:
                plan.reused.append(existing)
                continue
            if not traces.exists:
                plan.new_count += 1
                continue
            candidate = self._next_free_candidate(definition)
            if candidate is not None:
                planned = plan.soft_deleted if traces.soft_deleted else plan.likely
                planned.append(candidate)
        return plan

    def _next_free_candidate(
        self, definition: PackPropertyDefinition
    ) -> Optional[PropertyRename]:
        for number in range(1, _MAX_RENAME_NUMBER + 1):
            candidate = _candidate(definition, number)
            if (
                candidate.new_urn not in self._pack_urns
                and self._server_definition(candidate.new_urn) is None
                and not self._traces(candidate.new_urn).exists
            ):
                return candidate
        return None

    def _server_definition(
        self, urn: str
    ) -> Optional[StructuredPropertyDefinitionClass]:
        if urn not in self._server_definitions:
            self._server_definitions[urn] = self.graph.get_aspect(
                urn, StructuredPropertyDefinitionClass
            )
        return self._server_definitions[urn]

    def _traces(self, urn: str) -> _Traces:
        if urn not in self._server_traces:
            status = self.graph.get_aspect(urn, StatusClass)
            if status is not None and status.removed:
                self._server_traces[urn] = _Traces(soft_deleted=True)
            else:
                key = self.graph.get_aspect(urn, StructuredPropertyKeyClass)
                self._server_traces[urn] = _Traces(key_only=key is not None)
        return self._server_traces[urn]

    def _is_copy_of(
        self,
        definition: PackPropertyDefinition,
        candidate: PropertyRename,
        server_definition: StructuredPropertyDefinitionClass,
    ) -> bool:
        return server_definition.qualifiedName == candidate.new_qualified_name and (
            definition.value_type is None
            or server_definition.valueType == definition.value_type
        )

    def find_existing_copy(
        self, definition: PackPropertyDefinition
    ) -> Optional[PropertyRename]:
        """A renamed copy of this property an earlier load left on the server.

        Copies are numbered from 1 and probed in order, past the tombstones of
        unloaded copies, until a number was never used.
        """
        for number in range(1, _MAX_RENAME_NUMBER + 1):
            candidate = _candidate(definition, number)
            if candidate.new_urn in self._pack_urns:
                continue
            server_definition = self._server_definition(candidate.new_urn)
            if server_definition is None:
                if self._traces(candidate.new_urn).exists:
                    continue
                return None
            # A soft-unloaded copy keeps its definition, but GMS rejects any
            # write to it, so it cannot be reused.
            if self._traces(candidate.new_urn).soft_deleted:
                continue
            if self._is_copy_of(definition, candidate, server_definition):
                return candidate
        return None

    def _resolve_one(
        self, definition: PackPropertyDefinition
    ) -> Optional[PropertyRename]:
        try:
            # GMS rejects every write to the definition of a soft-deleted
            # property, so a default unload's leftover cannot be loaded over.
            soft_deleted = self._traces(definition.urn).soft_deleted
            if not soft_deleted and self._server_definition(definition.urn) is not None:
                # An update: GMS does not check the field of an existing property.
                return None
        except Exception as e:
            logger.debug("Could not read %s", definition.urn, exc_info=True)
            click.echo(
                f"Warning: could not read structured property {definition.urn} "
                f"before loading ({e}). It is loaded as it is."
            )
            return None
        if soft_deleted and not self.allow_rename:
            raise click.ClickException(
                f"Cannot load structured property {definition.urn}: it was "
                "soft-deleted earlier, and DataHub does not change a soft-deleted "
                "property. Without --no-rename-colliding-properties it is loaded "
                "under a new URN. To load it under its own URN, hard-delete it "
                f"(datahub datapack unload --hard), then {_REINDEX_REMEDY}."
            )

        if self.allow_rename:
            existing = self._read(definition, self.find_existing_copy)
            if existing is not None:
                self._announce_reuse(definition, existing, soft_deleted)
                return existing

        prepared = self.prepare(copy.deepcopy(definition.record))
        if prepared is None:
            return None
        for number in range(0, _MAX_RENAME_NUMBER + 1):
            candidate = _candidate(definition, number)
            if number == 0 and soft_deleted:
                continue
            if number > 0:
                if candidate.new_urn in self._pack_urns:
                    continue
                server_definition = self._read_urn(
                    candidate.new_urn, self._server_definition
                )
                if server_definition is not None:
                    if not self._read_urn(
                        candidate.new_urn, self._traces
                    ).soft_deleted and self._is_copy_of(
                        definition, candidate, server_definition
                    ):
                        self._announce_reuse(definition, candidate, soft_deleted)
                        return candidate
                    continue
                if self._read_urn(candidate.new_urn, self._traces).exists:
                    # A tombstone of an earlier copy: re-creating it would hit
                    # the soft-delete check as well as its old field.
                    continue
            rejection = self._create(definition, candidate, prepared)
            if rejection is None:
                if number == 0:
                    return None
                self._announce_rename(definition, candidate, soft_deleted)
                return candidate
            if rejection.es_field is None:
                if number == 0:
                    # Not a residual field: ingestion writes the definition and
                    # reports any error against the file, as it always did.
                    click.echo(
                        f"Warning: could not create structured property "
                        f"{definition.urn} before loading: {rejection.message}"
                    )
                    return None
                raise click.ClickException(
                    f"Could not create structured property {candidate.new_urn} in "
                    f"place of {definition.urn}: {rejection.message}\nRetry the load."
                )
            self._check_residual(definition, candidate, rejection.es_field)
        raise click.ClickException(
            f"Could not find a free URN for structured property {definition.urn} "
            f"after {_MAX_RENAME_NUMBER} renames. To clear the old search fields, "
            f"unload the pack, then {_REINDEX_REMEDY}."
        )

    def _read(
        self,
        definition: PackPropertyDefinition,
        read: Callable[[PackPropertyDefinition], Optional[PropertyRename]],
    ) -> Optional[PropertyRename]:
        try:
            return read(definition)
        except Exception as e:
            raise click.ClickException(
                f"Could not look up structured property {definition.urn} on the "
                f"server: {e}"
            ) from e

    def _read_urn(self, urn: str, read: Callable[[str], _T]) -> _T:
        try:
            return read(urn)
        except Exception as e:
            raise click.ClickException(
                f"Could not look up structured property {urn} on the server: {e}"
            ) from e

    def _create(
        self,
        definition: PackPropertyDefinition,
        candidate: PropertyRename,
        prepared: Dict[str, object],
    ) -> Optional[_Rejection]:
        """Create the definition under the candidate URN. None on success."""
        record = prepared
        if candidate.new_urn != definition.urn:
            remapped = UrnRemapper([candidate]).remap_record(copy.deepcopy(prepared))
            assert isinstance(remapped, dict)
            record = remapped
        try:
            mcp = MetadataChangeProposalWrapper.from_obj(copy.deepcopy(record))
            # Keep the pack's systemMetadata (sampleData, lastObserved) and tag
            # the write with the load's run so unload removes the property and
            # the key aspect GMS creates with it.
            system_metadata = mcp.systemMetadata or SystemMetadataClass()
            system_metadata.runId = self.run_id
            mcp.systemMetadata = system_metadata
        except Exception as e:
            return _Rejection(es_field=None, message=str(e))

        try:
            self.graph.emit(mcp, emit_mode=EmitMode.SYNC_PRIMARY)
        except OperationalError as e:
            logger.debug("Creating %s was rejected", candidate.new_urn, exc_info=True)
            return _rejection(e, candidate.new_qualified_name)
        except Exception as e:
            logger.debug("Creating %s failed", candidate.new_urn, exc_info=True)
            return _Rejection(es_field=None, message=str(e))
        self._server_definitions.pop(candidate.new_urn, None)
        self._server_traces.pop(candidate.new_urn, None)
        return None

    def _check_residual(
        self,
        definition: PackPropertyDefinition,
        candidate: PropertyRename,
        es_field: str,
    ) -> None:
        """Fail unless the existing field is left over from a deleted property.

        GMS gives the same rejection for a live property whose qualified name
        normalizes to the same field ('a.b' and 'a_b'). Renaming would hide
        that conflict, so a live owner of the field, in the pack or on the
        server, fails the load instead.
        """
        owner = self._live_owner(candidate, es_field)
        if owner is not None:
            raise click.ClickException(
                f"Cannot create structured property {candidate.new_urn}: its "
                f"search field '{es_field}' is already used by {owner}. Qualified "
                "names that differ only by '.' and '_' share a field. Give one of "
                "the two properties a different qualified name."
            )
        if candidate.new_urn != definition.urn:
            return
        if not self.allow_rename:
            raise click.ClickException(
                f"Cannot create structured property {definition.urn}: its search "
                f"field '{es_field}' is still in the index because "
                f"{self._describe_traces(definition.urn)}. To load it under its "
                f"own URN, {_REINDEX_REMEDY}. Without "
                "--no-rename-colliding-properties it is loaded under a new URN."
            )

    def _describe_traces(self, urn: str) -> str:
        try:
            return self._traces(urn).describe()
        except Exception:
            logger.debug("Could not read traces of %s", urn, exc_info=True)
            return "a property with this field was deleted earlier"

    def _announce_reuse(
        self,
        definition: PackPropertyDefinition,
        candidate: PropertyRename,
        soft_deleted: bool,
    ) -> None:
        if soft_deleted:
            click.echo(
                f"Structured property {definition.urn} is loaded as "
                f"{candidate.new_urn}, the copy an earlier load created: it was "
                "soft-deleted earlier, and DataHub does not change a soft-deleted "
                "property. References in the pack now point to the copy. To keep "
                "the original URN, hard-delete it (datahub datapack unload --hard), "
                f"then {_REINDEX_REMEDY}."
            )
            return
        click.echo(
            f"Structured property {definition.urn} is loaded as "
            f"{candidate.new_urn}, the copy an earlier load created because the "
            "original's search field is still in the index. References in the "
            f"pack now point to the copy. To keep the original URN, unload the "
            f"pack, then {_REINDEX_REMEDY}."
        )

    def _announce_rename(
        self,
        definition: PackPropertyDefinition,
        candidate: PropertyRename,
        soft_deleted: bool,
    ) -> None:
        if soft_deleted:
            click.echo(
                f"Structured property {definition.urn} is loaded as "
                f"{candidate.new_urn}: it was soft-deleted earlier, and DataHub "
                "does not change a soft-deleted property. References in the pack "
                "now point to the new URN. To keep the original URN, hard-delete "
                f"it (datahub datapack unload --hard), then {_REINDEX_REMEDY}."
            )
            return
        click.echo(
            f"Structured property {definition.urn} is loaded as "
            f"{candidate.new_urn}: its search field is still in the index because "
            f"{self._describe_traces(definition.urn)}, and DataHub cannot "
            "re-create it until the indices are rebuilt. References in the pack "
            f"now point to the new URN. To keep the original URN, {_REINDEX_REMEDY}."
        )

    def _live_owner(self, candidate: PropertyRename, es_field: str) -> Optional[str]:
        for other in self.definitions:
            if other.urn != candidate.old_urn and _field_matches(
                other.qualified_name, other.version, other.value_type, es_field
            ):
                return f"{other.urn} in this pack"
        for urn, server_definition in self._live().items():
            if urn != candidate.new_urn and _field_matches(
                server_definition.qualifiedName,
                server_definition.version,
                server_definition.valueType,
                es_field,
            ):
                return urn
        return None

    def _live(self) -> Dict[str, StructuredPropertyDefinitionClass]:
        """Every structured property that is defined and not soft-deleted."""
        if self._live_definitions is None:
            try:
                live: Dict[str, StructuredPropertyDefinitionClass] = {}
                urns = list(
                    self.graph.get_urns_by_filter(
                        entity_types=[STRUCTURED_PROPERTY_ENTITY_TYPE]
                    )
                )
                for start in range(0, len(urns), _LIVE_READ_BATCH_SIZE):
                    entities = self.graph.get_entities(
                        STRUCTURED_PROPERTY_ENTITY_TYPE,
                        urns[start : start + _LIVE_READ_BATCH_SIZE],
                        aspects=[_DEFINITION_ASPECT],
                    )
                    for urn, aspects in entities.items():
                        definition_entry = aspects.get(_DEFINITION_ASPECT)
                        if definition_entry is not None and isinstance(
                            definition_entry[0], StructuredPropertyDefinitionClass
                        ):
                            live[urn] = definition_entry[0]
            except Exception as e:
                raise click.ClickException(
                    "A structured property of the pack cannot be created because "
                    "its search field already exists, and the structured "
                    f"properties on the server could not be listed to tell why: "
                    f"{e}\nRetry the load."
                ) from e
            self._live_definitions = live
        return self._live_definitions


def resolve_property_renames(
    graph: DataHubGraph,
    definitions: Sequence[PackPropertyDefinition],
    run_id: str,
    prepare: Callable[[Dict[str, object]], Optional[Dict[str, object]]],
    allow_rename: bool = True,
) -> List[PropertyRename]:
    """Create the pack's new property definitions, renaming any that collide.

    Definitions already on the server are left to ingestion, which updates
    them. Every other definition is created synchronously before ingestion,
    tagged with the load's run ID. One that GMS rejects because its search
    field survives an earlier delete is created as ``<urn>_reload<N>``, unless
    a live property owns the field or ``allow_rename`` is False, which fail.
    """
    return PropertyRenameResolver(
        graph=graph,
        definitions=definitions,
        run_id=run_id,
        prepare=prepare,
        allow_rename=allow_rename,
    ).resolve()


def plan_property_renames(
    graph: DataHubGraph,
    definitions: Sequence[PackPropertyDefinition],
    allow_rename: bool = True,
) -> PlannedRenames:
    """What a load would do with the pack's properties, using reads only."""
    return PropertyRenameResolver(
        graph=graph,
        definitions=definitions,
        run_id="",
        prepare=lambda r: r,
        allow_rename=allow_rename,
    ).plan()
