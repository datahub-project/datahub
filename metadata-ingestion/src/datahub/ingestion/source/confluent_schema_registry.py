"""Confluent Schema Registry implementation for DataHub."""

import json
import logging
from dataclasses import dataclass, field
from hashlib import md5
from typing import Any, Dict, List, Optional, Set, Tuple, Union

import avro.schema
import jsonref
from confluent_kafka.schema_registry.schema_registry_client import (
    RegisteredSchema,
    Schema,
    SchemaReference,
    SchemaRegistryClient,
)

from datahub.configuration.kafka import KafkaConsumerConnectionConfig
from datahub.emitter import mce_builder
from datahub.ingestion.extractor import protobuf_util, schema_util
from datahub.ingestion.extractor.json_schema_util import (
    JsonSchemaTranslator,
    is_json_schema_annotation,
)
from datahub.ingestion.extractor.protobuf_util import ProtobufSchema
from datahub.ingestion.source.kafka.kafka import KafkaSourceConfig, KafkaSourceReport
from datahub.ingestion.source.kafka.kafka_constants import (
    SCHEMA_TYPE_JSON,
    SCHEMA_TYPE_PROTOBUF,
)
from datahub.ingestion.source.kafka.kafka_schema_registry_base import (
    DocumentSchemaMeta,
    KafkaSchemaRegistryBase,
    SchemaAndFields,
)
from datahub.metadata.com.linkedin.pegasus2avro.schema import (
    KafkaSchema,
    SchemaField,
    SchemaMetadata,
)
from datahub.metadata.schema_classes import (
    GlobalTagsClass,
    OwnershipSourceTypeClass,
    TagAssociationClass,
)
from datahub.utilities.mapping import Constants, OperationProcessor

logger = logging.getLogger(__name__)

AvroSchemaNode = Union[
    None,
    bool,
    int,
    float,
    str,
    List["AvroSchemaNode"],
    Dict[str, "AvroSchemaNode"],
]


_AVRO_NAMED_KINDS = ("record", "error", "enum", "fixed")
_AVRO_PRIMITIVES = frozenset(
    ("null", "boolean", "int", "long", "float", "double", "bytes", "string")
)
# Each reference level costs several stack frames, so a chain this deep is
# refused as an error before it can approach Python's recursion limit.
_MAX_AVRO_REFERENCE_DEPTH = 50
_STORED_SCHEMA_FALLBACK_MESSAGE = (
    "The schema is stored as the registry returned it, so the topic's schema "
    "description, tags, owners and terms may be missing."
)


def _avro_fullname(name: str, namespace: str) -> str:
    """Resolve a type name the way Avro does: a dotted name is already full, and a
    bare name takes the enclosing namespace."""
    if "." in name or name in _AVRO_PRIMITIVES or not namespace:
        return name
    return f"{namespace}.{name}"


def _avro_definition_fullname(
    node: Dict[str, "AvroSchemaNode"], namespace: str
) -> Optional[str]:
    name = node.get("name")
    if node.get("type") not in _AVRO_NAMED_KINDS or not isinstance(name, str):
        return None
    explicit_namespace = node.get("namespace")
    if "." not in name and isinstance(explicit_namespace, str):
        return f"{explicit_namespace}.{name}" if explicit_namespace else name
    return _avro_fullname(name, namespace)


class _AvroReferenceFetchError(Exception):
    """Fetching a referenced subject from the registry failed."""


_ResolvedAvroKey = Tuple[
    str, Tuple[Tuple[Optional[str], Optional[str], Optional[int]], ...]
]


def _resolved_avro_key(schema: Schema) -> _ResolvedAvroKey:
    return (
        schema.schema_str or "",
        tuple((ref.name, ref.subject, ref.version) for ref in schema.references or []),
    )


@dataclass
class _AvroInlineState:
    """What one resolution of a schema has defined so far, in Avro parse order."""

    defined: Set[str] = field(default_factory=set)
    # Subject -> full name of the definition inlined for it, so later uses of the
    # same subject become a plain name.
    inlined: Dict[str, str] = field(default_factory=dict)
    # Subjects being inlined right now, to stop a reference cycle that has no
    # named type to break it.
    resolving: Set[str] = field(default_factory=set)
    declared: Dict[str, SchemaReference] = field(default_factory=dict)
    matched: Set[str] = field(default_factory=set)


@dataclass
class _AvroReferenceLookup:
    """One schema's references. A type name matches a reference's name first; a
    subject is only a fallback, so a subject can never shadow a real type."""

    by_name: Dict[str, SchemaReference] = field(default_factory=dict)
    by_subject: Dict[str, SchemaReference] = field(default_factory=dict)


_REF_SIBLINGS_KEPT = ("$ref", "description", "definitions", "$defs")


def _ref_siblings_to_annotations(schema: Any) -> Any:
    """The schema with each $ref's sibling keywords cut down to annotations.

    jsonref's merge_props lets siblings override the referenced schema. Only
    annotations (and a description) should: title, javaType, type and the like
    feed field paths, and those must not change for schemas already ingested.
    Definition containers stay too: a bundled schema's $ref can point into the
    definitions written beside it.
    """
    if isinstance(schema, list):
        return [_ref_siblings_to_annotations(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    if "$ref" in schema:
        return {
            keyword: _ref_siblings_to_annotations(value)
            for keyword, value in schema.items()
            if keyword in _REF_SIBLINGS_KEPT or is_json_schema_annotation(keyword)
        }
    return {
        keyword: _ref_siblings_to_annotations(value)
        for keyword, value in schema.items()
    }


JsonValue = Union[
    Dict[str, "JsonValue"], List["JsonValue"], str, int, float, bool, None
]


def _is_recursive(item: Any, ancestors: Tuple[int, ...]) -> bool:
    subject = getattr(item, "__subject__", item)
    return isinstance(subject, (dict, list)) and id(subject) in ancestors


def _plain_json(value: Any, ancestors: Tuple[int, ...] = ()) -> JsonValue:
    """A copy of a resolved JSON value with jsonref proxies replaced by plain values.

    `value` may be a jsonref proxy. A recursive reference back to an enclosing
    value is left out, as a dict key or a list item.
    """
    subject = getattr(value, "__subject__", value)
    if isinstance(subject, dict):
        inner = (*ancestors, id(subject))
        return {
            key: _plain_json(item, inner)
            for key, item in subject.items()
            if not _is_recursive(item, inner)
        }
    if isinstance(subject, list):
        inner = (*ancestors, id(subject))
        return [
            _plain_json(item, inner)
            for item in subject
            if not _is_recursive(item, inner)
        ]
    return subject


def _document_meta_key(topic: str, schema_text: str) -> Tuple[str, str]:
    return topic, md5(schema_text.encode()).hexdigest()


@dataclass
class JsonSchemaWrapper:
    name: str
    subject: str
    content: str
    references: List[SchemaReference]


def get_kafka_schema_registry_client(
    connection: KafkaConsumerConnectionConfig,
) -> SchemaRegistryClient:
    """Single construction point, shared with the live recipe probe.

    The probe used to build its own, so registry auth/SSL settings had to be
    kept in sync by hand across two files.
    """
    return SchemaRegistryClient(
        {"url": connection.schema_registry_url, **connection.schema_registry_config}
    )


class ConfluentSchemaRegistry(KafkaSchemaRegistryBase):
    """
    Confluent Schema Registry implementation for DataHub.
    Handles schema retrieval and parsing from Confluent Schema Registry.
    """

    @staticmethod
    def _require_schema_str(schema: Schema, context: str) -> str:
        if schema.schema_str is None:
            raise ValueError(f"Schema string cannot be None for {context}")
        return schema.schema_str

    def __init__(
        self, source_config: KafkaSourceConfig, report: KafkaSourceReport
    ) -> None:
        self.source_config: KafkaSourceConfig = source_config
        self.report: KafkaSourceReport = report
        self.schema_registry_client = get_kafka_schema_registry_client(
            source_config.connection
        )
        self.known_schema_registry_subjects: List[str] = []
        try:
            self.known_schema_registry_subjects.extend(
                self.schema_registry_client.get_subjects()
            )
        except OSError as e:
            self.report.schema_registry_connectivity_failures += 1
            self.report.warning(
                title="Failed to list schema registry subjects",
                message="Could not reach the schema registry; every topic may be treated as schemaless.",
                exc=e,
            )
        except Exception as e:
            self.report.warning(
                title="Failed to list schema registry subjects",
                message="Every topic may be treated as schemaless.",
                exc=e,
            )

        self.field_meta_processor = OperationProcessor(
            self.source_config.field_meta_mapping,
            self.source_config.tag_prefix,
            OwnershipSourceTypeClass.SERVICE,
            self.source_config.strip_user_ids_from_email,
            match_nested_props=True,
        )
        # Topic-level meta that needs the referenced schemas (Protobuf options, and
        # a JSON Schema whose root is a $ref), which `get_document_schema_meta`
        # can't recompute from SchemaMetadata. Keyed by topic and schema text, since
        # the same text can reference different schemas from topic to topic. One
        # small entry per topic, alongside the batch of schema fields fetched for
        # every topic before any is emitted.
        self._document_meta: Dict[Tuple[str, str], DocumentSchemaMeta] = {}
        # Referenced Avro subjects as the registry returned them. Each topic resolves
        # its references twice (fields, then the stored schema), and shared types
        # recur across topics, so this keeps it to one registry call per subject
        # version whatever the client caches. Keyed by (subject, pinned version),
        # None meaning latest. Never
        # invalidated: it lives as long as this instance, which is one ingestion run.
        self._avro_reference_schemas: Dict[Tuple[str, Optional[int]], Schema] = {}
        # Avro text resolved for a topic's fields, left for its stored schema so the
        # walk runs once per schema. Taken out when the schema is stored, so it only
        # holds topics whose fields are read and not yet emitted.
        self._resolved_avro_for_storage: Dict[_ResolvedAvroKey, str] = {}

    @classmethod
    def create(
        cls, source_config: KafkaSourceConfig, report: KafkaSourceReport
    ) -> "ConfluentSchemaRegistry":
        return cls(source_config, report)

    def _get_subject_for_topic(self, topic: str, is_key_schema: bool) -> Optional[str]:
        subject_key_suffix: str = "-key" if is_key_schema else "-value"
        # For details on schema registry subject name strategy,
        # see: https://docs.confluent.io/platform/current/schema-registry/serdes-develop/index.html#how-the-naming-strategies-work

        # User-provided subject for the topic overrides the rest, regardless of the subject name strategy.
        # However, it is a must when the RecordNameStrategy is used as the schema registry subject name strategy.
        # The subject name format for RecordNameStrategy is: <fully-qualified record name>-<key/value> (cannot be inferred from topic name).
        subject_key: str = topic + subject_key_suffix
        if subject_key in self.source_config.topic_subject_map:
            return self.source_config.topic_subject_map[subject_key]

        # Subject name format when the schema registry subject name strategy is
        #  (a) TopicNameStrategy (default): <topic name>-<key/value>
        #  (b) TopicRecordNameStrategy: <topic name>-<fully-qualified record name>-<key/value>
        # (a) is unambiguous, so honour it before considering any longer subject. A
        # prefix-only scan cannot tell this topic's own subject from one belonging to a
        # topic whose name merely begins the same way: given "a.b.c.d-value" and
        # "a.b.c.d.qa-value", topic "a.b.c.d" would get either, depending on registry order.
        if subject_key in self.known_schema_registry_subjects:
            return subject_key

        if self.source_config.disable_topic_record_naming_strategy:
            return None

        # (b) appends "-<record name>" to the topic, so require that delimiter. It keeps
        # "<topic>.<suffix>" companions (".RETRY", ".DLT", ".qa") out. A hyphenated
        # sibling topic cannot be told apart from a record name without knowing the
        # record names: if "orders" has no subject of its own, it still matches
        # "orders-eu-value". Report the fallback match so a wrong one can be spotted.
        record_name_prefix: str = topic + "-"
        for subject in self.known_schema_registry_subjects:
            if subject.startswith(record_name_prefix) and subject.endswith(
                subject_key_suffix
            ):
                self.report.info(
                    title="Schema subject matched by TopicRecordNameStrategy",
                    message="The topic has no <topic>-key/value subject, so a subject "
                    "starting with '<topic>-' was used. If that subject belongs to a "
                    "different topic, map the topic explicitly with topic_subject_map.",
                    context=f"{topic} -> {subject}",
                    log=False,
                )
                return subject
        return None

    @staticmethod
    def _compact_schema(schema_str: str) -> str:
        # Eliminate all white-spaces for a compact representation.
        # Non-ASCII text (docs, defaults) stays as written rather than \uXXXX-escaped.
        return json.dumps(
            json.loads(schema_str), separators=(",", ":"), ensure_ascii=False
        )

    def get_schema_str_replace_confluent_ref_avro(self, schema: Schema) -> str:
        """The Avro schema text with its registry references inlined.

        Avro defines a named type at its first use in parse order (fields in order,
        union members in order, into each definition as it is reached) and rejects a
        second definition. Walking in that order, each referenced type is inlined
        where it is first used, whichever schema in the reference chain uses it, and
        every later use stays a plain name.
        """
        schema_str = self._compact_schema(
            self._require_schema_str(schema, "AVRO schema")
        )
        if not schema.references:
            return schema_str

        state = _AvroInlineState()
        schema_node = self._inline_avro_references(
            json.loads(schema_str),
            self._avro_reference_lookup(schema.references, state),
            "",
            state,
        )
        for subject, ref in state.declared.items():
            if subject not in state.matched:
                logger.warning(
                    f"Not match for external schema type: {{name:{ref.name}, subject:{subject}}} in schema:{schema_str}"
                )
        return json.dumps(schema_node, separators=(",", ":"), ensure_ascii=False)

    @staticmethod
    def _avro_reference_lookup(
        references: List[SchemaReference], state: _AvroInlineState
    ) -> _AvroReferenceLookup:
        lookup = _AvroReferenceLookup()
        for ref in references:
            if not ref.subject:
                logger.debug("Skipping AVRO schema reference with no subject")
                continue
            state.declared.setdefault(ref.subject, ref)
            lookup.by_subject.setdefault(ref.subject, ref)
            if ref.name:
                lookup.by_name.setdefault(ref.name, ref)
        return lookup

    def _inline_avro_references(
        self,
        node: AvroSchemaNode,
        lookup: _AvroReferenceLookup,
        namespace: str,
        state: _AvroInlineState,
    ) -> AvroSchemaNode:
        if isinstance(node, str):
            return self._inline_avro_type_name(node, lookup, namespace, state)

        if isinstance(node, list):
            # A union: members are resolved in order.
            return [
                self._inline_avro_references(member, lookup, namespace, state)
                for member in node
            ]

        if not isinstance(node, dict):
            return node

        kind = node.get("type")
        fullname = _avro_definition_fullname(node, namespace)
        if fullname is not None:
            if fullname in state.defined:
                # Reached again through a referenced schema that is not itself a
                # named type (an array, map or union holding one), which is inlined
                # at every use. Avro rejects a second definition, so name it.
                return fullname
            # Defined before its fields, so a field may refer back to it.
            state.defined.add(fullname)
            if kind in ("record", "error"):
                fields = node.get("fields")
                child_namespace = fullname.rpartition(".")[0]
                for avro_field in fields if isinstance(fields, list) else []:
                    if isinstance(avro_field, dict) and "type" in avro_field:
                        avro_field["type"] = self._inline_avro_references(
                            avro_field["type"], lookup, child_namespace, state
                        )
            return node

        # Arrays and maps nest their element type; anything else with a "type" is a
        # wrapper such as {"type": "SomeName"} or {"type": [...]}.
        child_key = {"array": "items", "map": "values"}.get(str(kind), "type")
        if child_key in node:
            node[child_key] = self._inline_avro_references(
                node[child_key], lookup, namespace, state
            )
        return node

    def _inline_avro_type_name(
        self,
        name: str,
        lookup: _AvroReferenceLookup,
        namespace: str,
        state: _AvroInlineState,
    ) -> AvroSchemaNode:
        if name in _AVRO_PRIMITIVES:
            return name
        # The registry may write a type in the root's namespace by its short name
        # while the reference carries the full name; Avro reads it as the full one.
        use_fullname = _avro_fullname(name, namespace)
        by_name = lookup.by_name.get(use_fullname) or lookup.by_name.get(name)
        if use_fullname in state.defined:
            # Defined in this schema, here or by an earlier reference. A subject
            # never replaces it.
            if by_name is not None and by_name.subject:
                state.matched.add(by_name.subject)
            return name
        ref = by_name or lookup.by_subject.get(name)
        if ref is None or not ref.subject:
            return name
        subject = ref.subject
        state.matched.add(subject)
        if subject in state.inlined:
            return state.inlined[subject]
        if subject in state.resolving:
            return name
        if len(state.resolving) >= _MAX_AVRO_REFERENCE_DEPTH:
            raise ValueError(
                f"Avro reference chain is deeper than {_MAX_AVRO_REFERENCE_DEPTH} subjects"
            )

        reference_schema = self._get_avro_reference_schema(subject, ref.version)
        # The walk rewrites nodes in place, so it needs a fresh parse on every call.
        # Only the registry's Schema is cached; never cache this parsed tree.
        definition: AvroSchemaNode = json.loads(
            self._require_schema_str(reference_schema, "AVRO schema")
        )

        fullname = (
            _avro_definition_fullname(definition, namespace)
            if isinstance(definition, dict)
            else None
        )
        if fullname is not None:
            state.inlined[subject] = fullname
            if fullname in state.defined:
                # Already defined through another reference, possibly under
                # another subject: a second definition would be rejected.
                return fullname

        state.resolving.add(subject)
        try:
            return self._inline_avro_references(
                definition,
                self._avro_reference_lookup(reference_schema.references or [], state),
                namespace,
                state,
            )
        finally:
            state.resolving.discard(subject)

    def _get_avro_reference_schema(
        self, subject: str, version: Optional[int]
    ) -> Schema:
        # A reference pins a version; Confluent uses -1 for "latest".
        pinned = version if version is not None and version > 0 else None
        cached = self._avro_reference_schemas.get((subject, pinned))
        if cached is not None:
            return cached
        if subject not in self.known_schema_registry_subjects:
            logger.warning(
                f"{subject} is not present in the list of registered subjects with schema registry!"
            )
        try:
            if pinned is None:
                registered = self.schema_registry_client.get_latest_version(
                    subject_name=subject,
                )
            else:
                registered = self.schema_registry_client.get_version(
                    subject_name=subject, version=pinned
                )
            reference_schema = registered.schema
        except Exception as e:
            # The client raises its own errors, OS errors and httpx or httpx2 transport
            # errors depending on what is installed. One type lets the caller fall back
            # on any registry failure without also hiding a bug in the resolver.
            raise _AvroReferenceFetchError(subject) from e
        logger.debug(f"ref for {subject} is {reference_schema.schema_str}")
        self._avro_reference_schemas[(subject, pinned)] = reference_schema
        return reference_schema

    def _stored_schema_str(self, schema: Schema, topic: str) -> str:
        """The schema text to store as documentSchema/keySchema.

        The Kafka source re-parses it for the description, tags and profiling
        decode, so an Avro schema with references is stored self-contained rather
        than naming types that live in other registry subjects. Everything else is
        stored as the registry returned it.

        Resolving can fail where reading the registry text cannot. Falling back to
        that text keeps the topic and its fields; only the schema-level metadata
        read from the stored schema is lost. Any failure falls back, so this never
        makes a topic fail that would have ingested before; an unexpected one is
        reported under its own title, with its traceback logged, as a likely bug.
        """
        raw_schema_str = schema.schema_str or ""
        if schema.schema_type != "AVRO" or not schema.references:
            return raw_schema_str
        resolved = self._resolved_avro_for_storage.pop(_resolved_avro_key(schema), None)
        if resolved is not None:
            return resolved
        try:
            return self.get_schema_str_replace_confluent_ref_avro(schema)
        except (_AvroReferenceFetchError, ValueError, RecursionError) as e:
            # ValueError covers unparsable JSON, a schema with no text and a
            # reference chain over the depth limit.
            logger.debug(
                f"Falling back to the registry text for {topic}", exc_info=True
            )
            self.report.warning(
                title="Unable to store the Avro schema with its references resolved",
                message=_STORED_SCHEMA_FALLBACK_MESSAGE,
                context=topic,
                exc=e,
            )
        except Exception as e:
            logger.exception(f"Unexpected error resolving Avro references for {topic}")
            self.report.warning(
                title="Unexpected error storing the Avro schema with its references resolved",
                message=_STORED_SCHEMA_FALLBACK_MESSAGE,
                context=topic,
                exc=e,
            )
        return raw_schema_str

    def get_schemas_from_confluent_ref_protobuf(
        self, schema: Schema, schema_seen: Optional[Set[str]] = None
    ) -> List[ProtobufSchema]:
        all_schemas: List[ProtobufSchema] = []

        if schema_seen is None:
            schema_seen = set()

        schema_ref: SchemaReference
        for schema_ref in schema.references or []:
            ref_subject = schema_ref.subject
            if not ref_subject:
                logger.debug("Skipping protobuf schema reference with no subject")
                continue
            if ref_subject in schema_seen:
                continue
            reference_schema: RegisteredSchema = (
                self.schema_registry_client.get_latest_version(ref_subject)
            )
            schema_seen.add(ref_subject)
            ref_name = schema_ref.name
            ref_content = reference_schema.schema.schema_str
            if not ref_name or ref_content is None:
                logger.debug(
                    "Skipping protobuf schema reference with missing name or schema string"
                )
                continue
            all_schemas.append(ProtobufSchema(name=ref_name, content=ref_content))
        return all_schemas

    def get_schemas_from_confluent_ref_json(
        self,
        schema: Schema,
        name: str,
        subject: str,
        schema_seen: Optional[Set[str]] = None,
    ) -> List[JsonSchemaWrapper]:
        """Recursively get all the referenced schemas and their references starting from this schema"""
        all_schemas: List[JsonSchemaWrapper] = []
        if schema_seen is None:
            schema_seen = set()

        schema_ref: SchemaReference
        for schema_ref in schema.references or []:
            ref_subject = schema_ref.subject
            if not ref_subject:
                logger.debug("Skipping JSON schema reference with no subject")
                continue
            if ref_subject in schema_seen:
                continue
            ref_version = schema_ref.version
            if ref_version is None:
                logger.debug(
                    "Skipping JSON schema reference with no version: %s", ref_subject
                )
                continue
            reference_schema: RegisteredSchema = (
                self.schema_registry_client.get_version(
                    subject_name=ref_subject, version=ref_version
                )
            )
            schema_seen.add(ref_subject)
            ref_name = schema_ref.name
            if not ref_name:
                logger.debug(
                    "Skipping JSON schema reference with no name: %s", ref_subject
                )
                continue
            all_schemas.extend(
                self.get_schemas_from_confluent_ref_json(
                    reference_schema.schema,
                    name=ref_name,
                    subject=ref_subject,
                    schema_seen=schema_seen,
                )
            )
        all_schemas.append(
            JsonSchemaWrapper(
                name=name,
                subject=subject,
                content=self._require_schema_str(schema, f"JSON schema {name}"),
                references=list(schema.references or []),
            )
        )
        return all_schemas

    def _get_schema_and_fields(
        self, topic: str, is_key_schema: bool, is_subject: bool
    ) -> Tuple[Optional[Schema], List[SchemaField]]:
        schema: Optional[Schema] = None
        kafka_entity = "subject" if is_subject else "topic"

        # if provided schema as topic, assuming it as value subject
        schema_type_str: Optional[str] = "value"
        topic_subject: Optional[str] = None
        if not is_subject:
            schema_type_str = "key" if is_key_schema else "value"
            topic_subject = self._get_subject_for_topic(
                topic=topic, is_key_schema=is_key_schema
            )
        else:
            topic_subject = topic

        if topic_subject is not None:
            logger.debug(
                f"The {schema_type_str} schema subject:'{topic_subject}' is found for {kafka_entity}: '{topic}'."
            )
            try:
                registered_schema = self.schema_registry_client.get_latest_version(
                    subject_name=topic_subject
                )
                schema = registered_schema.schema
            except Exception as e:
                self.report.warning(
                    title="Failed to get subject schema from schema registry",
                    message="Failed to get schema from schema registry",
                    context=f"entity={kafka_entity}, schema_type={schema_type_str or ''}, "
                    f"subject={topic_subject if is_subject else f'{topic}: {topic_subject}'}",
                    exc=e,
                    log=False,
                )
        else:
            logger.debug(
                f"For {kafka_entity}: {topic}, the schema registry subject for the {schema_type_str} schema is not found."
            )
            if not is_key_schema:
                # Value schema is always expected. Check if we should warn.
                if not self.source_config.schema_resolution.enabled:
                    self.report.warning(
                        title="Unable to find a matching subject name for the topic in the schema registry",
                        message="The entity is either schema-less, or no messages have been written yet. "
                        "If this is unexpected, check the topic_subject_map and topic_naming related configs. "
                        "Consider enabling 'schema_resolution.enabled' to automatically infer schema from message data.",
                        context=f"entity={kafka_entity}, schema_type={schema_type_str or ''}, topic={topic}",
                    )

        # Obtain the schema fields from schema for the topic.
        fields: List[SchemaField] = []
        if schema is not None:
            fields = self._get_schema_fields(
                topic=topic,
                schema=schema,
                is_key_schema=is_key_schema,
            )
        return (schema, fields)

    def get_schema_and_fields_batch(
        self, topics: List[str], is_key_schema: bool = False
    ) -> Dict[str, SchemaAndFields]:
        results: Dict[str, SchemaAndFields] = {}
        for topic in topics:
            try:
                schema, fields = self._get_schema_and_fields(
                    topic, is_key_schema, is_subject=False
                )
                results[topic] = SchemaAndFields(schema=schema, fields=fields)
            except OSError as e:
                self.report.schema_registry_connectivity_failures += 1
                self.report.warning(
                    title="Failed to retrieve schema from schema registry",
                    message="Registry connectivity error; topic will be treated as schemaless.",
                    context=topic,
                    exc=e,
                )
                results[topic] = SchemaAndFields()
            except Exception as e:
                self.report.warning(
                    title="Failed to retrieve schema for topic",
                    message="Topic will be treated as schemaless.",
                    context=topic,
                    exc=e,
                )
                results[topic] = SchemaAndFields()
        return results

    def _load_json_schema_with_resolved_references(
        self, schema: Schema, name: str, subject: str
    ) -> dict:
        imported_json_schemas: List[JsonSchemaWrapper] = (
            self.get_schemas_from_confluent_ref_json(schema, name=name, subject=subject)
        )
        schema_dict = json.loads(
            self._require_schema_str(schema, f"JSON schema {name}")
        )
        reference_map = {}
        for imported_schema in imported_json_schemas:
            # Referenced schemas go through the same $ref merge, so they get the
            # same sibling filter as the root schema.
            reference_schema = _ref_siblings_to_annotations(
                json.loads(imported_schema.content)
            )
            if "title" not in reference_schema:
                reference_schema["title"] = imported_schema.subject
            reference_map[imported_schema.name] = reference_schema

        jsonref_schema = jsonref.loads(
            json.dumps(_ref_siblings_to_annotations(schema_dict)),
            loader=lambda x: reference_map.get(x),
            # Keeps annotations written next to a $ref (owners, tags, ...) instead
            # of dropping them for the referenced schema's.
            merge_props=True,
        )
        return jsonref_schema

    def _get_schema_fields(
        self, topic: str, schema: Schema, is_key_schema: bool
    ) -> List[SchemaField]:
        # Parse the schema and convert it to SchemaFields.
        fields: List[SchemaField] = []
        if schema.schema_type == "AVRO":
            cleaned_str: str = self.get_schema_str_replace_confluent_ref_avro(schema)
            if schema.references:
                self._resolved_avro_for_storage[_resolved_avro_key(schema)] = (
                    cleaned_str
                )
            avro_schema = avro.schema.parse(
                cleaned_str,
                validate_names=False,
            )

            # "value.id" or "value.[type=string]id"
            fields = schema_util.avro_schema_to_mce_fields(
                avro_schema,
                is_key_schema=is_key_schema,
                meta_mapping_processor=(
                    self.field_meta_processor
                    if self.source_config.enable_meta_mapping
                    else None
                ),
                schema_tags_field=self.source_config.schema_tags_field,
                tag_prefix=self.source_config.tag_prefix,
            )

        elif schema.schema_type == "PROTOBUF":
            try:
                imported_schemas: List[ProtobufSchema] = (
                    self.get_schemas_from_confluent_ref_protobuf(schema)
                )
                base_name: str = topic.replace(".", "_")
                main_schema = ProtobufSchema(
                    (
                        f"{base_name}-key.proto"
                        if is_key_schema
                        else f"{base_name}-value.proto"
                    ),
                    schema.schema_str if schema.schema_str is not None else "",
                )
                # Annotations are an extra: failing to read them must not cost the
                # topic its schema fields.
                annotation_error: Optional[Exception] = None
                try:
                    annotations = protobuf_util.get_protobuf_annotations(
                        main_schema, list(imported_schemas)
                    )
                except Exception as e:
                    annotation_error = e
                    annotations = protobuf_util.ProtobufAnnotations()
                if not is_key_schema:
                    meta_key = _document_meta_key(topic, main_schema.content)
                    main = annotations.messages.get(annotations.main_message or "")
                    if main:
                        self._document_meta[meta_key] = DocumentSchemaMeta(
                            description=main.description,
                            props=main.props,
                            name=annotations.main_message,
                        )
                    else:
                        self._document_meta.pop(meta_key, None)
                fields = protobuf_util.protobuf_schema_to_mce_fields(
                    main_schema,
                    imported_schemas,
                    is_key_schema=is_key_schema,
                    annotations=annotations,
                )
                # protobuf_schema_to_mce_fields returns [] (not raises) on compile
                # failures like a duplicate symbol from a shared message type, so
                # surface the empty result here rather than letting it pass silently.
                if not fields:
                    self.report.warning(
                        title="Protobuf schema produced no fields",
                        message="The protobuf schema failed to compile or contained no fields; "
                        "the topic will have no schema fields.",
                        context=topic,
                    )
                elif annotation_error is not None:
                    # Only when fields survived: otherwise the warning above covers it.
                    self.report.warning(
                        title="Failed to read protobuf schema annotations",
                        message="The topic keeps its schema fields but not the "
                        "descriptions, tags, owners and terms from its comments and options.",
                        context=topic,
                        exc=annotation_error,
                    )
            except Exception as e:
                self.report.warning(
                    title="Failed to parse protobuf schema",
                    message="The topic will have no schema fields.",
                    context=topic,
                    exc=e,
                )
                fields = []
        elif schema.schema_type == "JSON":
            base_name = topic.replace(".", "_")
            canonical_name = (
                f"{base_name}-key" if is_key_schema else f"{base_name}-value"
            )
            jsonref_schema = self._load_json_schema_with_resolved_references(
                schema=schema,
                name=canonical_name,
                subject=f"{topic}-key" if is_key_schema else f"{topic}-value",
            )
            fields = list(
                JsonSchemaTranslator.get_fields_from_schema(
                    jsonref_schema,
                    is_key_schema=is_key_schema,
                    keep_annotations=True,
                )
            )
            if not is_key_schema:
                schema_text = self._require_schema_str(schema, topic)
                # Topic meta is an extra: failing to read it must not cost the
                # topic its schema fields.
                try:
                    self._store_json_root_ref_meta(topic, schema_text, jsonref_schema)
                except Exception as e:
                    self._document_meta.pop(
                        _document_meta_key(topic, schema_text), None
                    )
                    self.report.warning(
                        title="Failed to read JSON Schema topic annotations",
                        message="The topic keeps its schema fields but not the "
                        "description, tags, owners and terms of the schema its $ref points to.",
                        context=topic,
                        exc=e,
                    )
        elif not self.source_config.ignore_warnings_on_schema_type:
            self.report.warning(
                message="Parsing kafka schema type is currently not implemented",
                context=f"schema_type={schema.schema_type}, topic={topic}",
                log=False,
            )
        if schema.schema_type in (SCHEMA_TYPE_JSON, SCHEMA_TYPE_PROTOBUF):
            # Avro applies these while it walks the schema; JSON Schema and Protobuf
            # fields carry their annotations in jsonProps, so apply them here.
            self._apply_field_annotations(fields)
        return fields

    def _apply_field_annotations(self, fields: List[SchemaField]) -> None:
        for schema_field in fields:
            if not schema_field.jsonProps:
                continue
            try:
                props = json.loads(schema_field.jsonProps)
            except ValueError:
                continue
            if not isinstance(props, dict):
                continue

            tags: List[str] = []
            if self.source_config.schema_tags_field:
                tags += [
                    self.source_config.tag_prefix + tag
                    for tag in schema_util.get_schema_tags(
                        props, self.source_config.schema_tags_field
                    )
                ]
            terms: List[str] = []
            if self.source_config.enable_meta_mapping:
                meta_aspects = self.field_meta_processor.process(props)
                meta_tags = meta_aspects.get(Constants.ADD_TAG_OPERATION)
                if meta_tags:
                    tags += [tag.tag[len("urn:li:tag:") :] for tag in meta_tags.tags]
                meta_terms = meta_aspects.get(Constants.ADD_TERM_OPERATION)
                if meta_terms:
                    terms += [term.urn for term in meta_terms.terms]

            if tags:
                existing = (
                    schema_field.globalTags.tags if schema_field.globalTags else []
                )
                schema_field.globalTags = GlobalTagsClass(
                    tags=existing
                    + [
                        TagAssociationClass(tag=mce_builder.make_tag_urn(tag))
                        for tag in dict.fromkeys(tags)
                    ]
                )
            if terms:
                schema_field.glossaryTerms = (
                    mce_builder.make_glossary_terms_aspect_from_urn_list(
                        list(dict.fromkeys(terms))
                    )
                )

    def _store_json_root_ref_meta(
        self, topic: str, schema_text: str, resolved: Dict[str, Any]
    ) -> None:
        """Topic meta for a JSON Schema whose root is a $ref.

        The base class reads the raw root, which for a bundled schema holds only
        the $ref and its definitions. What the root says itself still wins, as it
        did; the $ref's target fills in the rest.
        """
        meta_key = _document_meta_key(topic, schema_text)
        raw = json.loads(schema_text)
        if not (isinstance(raw, dict) and "$ref" in raw and isinstance(resolved, dict)):
            self._document_meta.pop(meta_key, None)
            return
        # Only the target's own keywords: walking properties or definitions would
        # expand every shared $ref again, and topic meta never reads them.
        target_props: Dict[str, JsonValue] = {
            keyword: _plain_json(value)
            for keyword, value in resolved.items()
            if keyword in ("description", "title") or is_json_schema_annotation(keyword)
        }
        props: Dict[str, Any] = {**target_props, **raw}
        description = props.get("description")
        title = props.get("title")
        self._document_meta[meta_key] = DocumentSchemaMeta(
            description=description if isinstance(description, str) else None,
            props=props,
            name=title if isinstance(title, str) else None,
        )

    def get_document_schema_meta(
        self, schema_metadata: SchemaMetadata
    ) -> Optional[DocumentSchemaMeta]:
        platform_schema = schema_metadata.platformSchema
        if (
            isinstance(platform_schema, KafkaSchema)
            and platform_schema.documentSchemaType == SCHEMA_TYPE_JSON
        ):
            meta = self._document_meta.get(
                _document_meta_key(
                    schema_metadata.schemaName, platform_schema.documentSchema
                )
            )
            if meta is not None:
                return meta
        if (
            isinstance(platform_schema, KafkaSchema)
            and platform_schema.documentSchemaType == SCHEMA_TYPE_PROTOBUF
        ):
            return self._document_meta.get(
                _document_meta_key(
                    schema_metadata.schemaName, platform_schema.documentSchema
                )
            )
        return super().get_document_schema_meta(schema_metadata)

    def get_schema_metadata(
        self, topic: str, platform_urn: str, is_subject: bool
    ) -> Optional[SchemaMetadata]:
        logger.debug(f"Inside get_schema_metadata {topic} {platform_urn}")

        # Process the value schema
        schema, fields = self._get_schema_and_fields(
            topic=topic,
            is_key_schema=False,
            is_subject=is_subject,
        )

        # Process the key schema
        key_schema, key_fields = self._get_schema_and_fields(
            topic=topic,
            is_key_schema=True,
            is_subject=is_subject,
        )

        # Create the schemaMetadata aspect.
        if schema is not None or key_schema is not None:
            # create a merged string for the combined schemas and compute an md5 hash across
            schema_as_string = (
                schema.schema_str or "" if schema is not None else ""
            ) + (key_schema.schema_str or "" if key_schema is not None else "")
            md5_hash = md5(schema_as_string.encode()).hexdigest()

            return SchemaMetadata(
                schemaName=topic,
                version=0,
                hash=md5_hash,
                platform=platform_urn,
                platformSchema=KafkaSchema(
                    documentSchema=self._stored_schema_str(schema, topic)
                    if schema
                    else "",
                    documentSchemaType=schema.schema_type if schema else None,
                    keySchema=self._stored_schema_str(key_schema, topic)
                    if key_schema
                    else None,
                    keySchemaType=key_schema.schema_type if key_schema else None,
                ),
                fields=key_fields + fields,
            )
        return None

    def build_schema_metadata_with_key(
        self,
        topic: str,
        platform_urn: str,
        value_schema: Optional[Schema],
        value_fields: List[SchemaField],
        key_schema: Optional[Schema],
        key_fields: List[SchemaField],
    ) -> Optional[SchemaMetadata]:
        """Build SchemaMetadata from pre-fetched value and key schema data."""
        if (
            value_schema is not None
            or key_schema is not None
            or value_fields
            or key_fields
        ):
            # Create a hash from both schemas
            value_schema_str = (
                value_schema.schema_str or "" if value_schema is not None else ""
            )
            key_schema_str = (
                key_schema.schema_str or "" if key_schema is not None else ""
            )
            schema_as_string = value_schema_str + key_schema_str
            md5_hash = md5(schema_as_string.encode()).hexdigest()

            return SchemaMetadata(
                schemaName=topic,
                version=0,
                hash=md5_hash,
                platform=platform_urn,
                platformSchema=KafkaSchema(
                    documentSchema=self._stored_schema_str(value_schema, topic)
                    if value_schema
                    else "",
                    documentSchemaType=value_schema.schema_type
                    if value_schema
                    else None,
                    keySchema=self._stored_schema_str(key_schema, topic)
                    if key_schema
                    else None,
                    keySchemaType=key_schema.schema_type if key_schema else None,
                ),
                fields=key_fields + value_fields,  # Combine key and value fields
            )
        return None

    def get_subjects(self) -> List[str]:
        return self.known_schema_registry_subjects

    def get_schema_registry_client(self) -> SchemaRegistryClient:
        """Get the underlying SchemaRegistryClient for direct access."""
        return self.schema_registry_client
