import contextvars
import dataclasses
import re
from abc import ABC, abstractmethod
from enum import auto
from functools import cached_property as functools_cached_property
from typing import (
    IO,
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    Dict,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
    Type,
    TypeVar,
    Union,
    runtime_checkable,
)

import pydantic
import pydantic_core
from cached_property import cached_property
from pydantic import BaseModel, ConfigDict, SecretStr, ValidationError, model_validator
from pydantic.fields import Field
from pydantic.functional_serializers import PlainSerializer
from typing_extensions import Protocol, Self

from datahub.configuration._config_enum import ConfigEnum as ConfigEnum
from datahub.configuration.env_vars import get_debug
from datahub.masking.secret_registry import SecretRegistry, is_masking_enabled
from datahub.utilities.dedup_list import deduplicate_list

REDACT_KEYS = {
    "password",
    "token",
    "secret",
    "options",
    "sqlalchemy_uri",
    # A connection string embeds credentials (e.g. an Azure ``AccountKey=...`` /
    # storage account master key) but matches none of the suffixes below.
    "connection_string",
    # Kafka schema registry credentials, in "<api key>:<api secret>" form.
    "basic.auth.user.info",
    # librdkafka's inline PEM private keys, and the passphrase for the
    # OAuth JWT-bearer assertion key.
    "ssl.key.pem",
    "sasl.oauthbearer.assertion.private.key.pem",
    "sasl.oauthbearer.assertion.private.key.passphrase",
}
REDACT_SUFFIXES = {
    "_password",
    "-password",
    # Dotted client properties, e.g. Kafka's "sasl.password" or
    # "sasl.oauthbearer.client.secret" in consumer_config / producer_config.
    ".password",
    "_secret",
    "-secret",
    ".secret",
    "_token",
    "-token",
    ".token",
    # Prefixed schema registry credentials, e.g. Kafka Connect's
    # "value.converter.basic.auth.user.info".
    ".basic.auth.user.info",
    "_key",
    "-key",
    "_key_id",
    "-key-id",
    "_connection_string",
    "-connection-string",
}


def _should_redact_key(key: Union[str, int]) -> bool:
    return isinstance(key, str) and (
        key in REDACT_KEYS
        or any(key.endswith(suffix) for suffix in REDACT_SUFFIXES)
        # HTTP header names are case-insensitive.
        or key.lower() == "authorization"
    )


def _redact_value(value: Any) -> Any:
    if isinstance(value, str):
        # If it's just a variable reference, it's ok to show as-is.
        if value.startswith("$"):
            return value
        return "********"
    elif value is None:
        return None
    elif isinstance(value, bool):
        # We don't have any sensitive boolean fields.
        return value
    elif isinstance(value, list) and not value:
        # Empty states are fine.
        return []
    elif isinstance(value, dict) and not value:
        return {}
    else:
        return "********"


def redact_raw_config(obj: Any) -> Any:
    if isinstance(obj, dict):
        redacted = {}
        for k, v in obj.items():
            if _should_redact_key(k):
                redacted[k] = _redact_value(v)
            elif k == "extra_headers" and isinstance(v, dict):
                # Any custom header (API key, cookie, ...) may carry a credential;
                # keep header names visible but redact every value.
                redacted[k] = {hk: _redact_value(hv) for hk, hv in v.items()}
            else:
                redacted[k] = redact_raw_config(v)
        return redacted
    elif isinstance(obj, list):
        return [redact_raw_config(v) for v in obj]
    else:
        return obj


if TYPE_CHECKING:
    AnyType = TypeVar("AnyType")
    HiddenFromDocs = Annotated[AnyType, ...]
else:
    HiddenFromDocs = pydantic.json_schema.SkipJsonSchema

LaxStr = Annotated[str, pydantic.BeforeValidator(lambda v: str(v))]

# A SecretStr variant that serializes as plain str in model_dump()/model_dump_json().
# Use for credential fields that must survive serialization boundaries (Kafka, SQS, JSON)
# while still being masked in repr/str and registered with SecretRegistry.
TransparentSecretStr = Annotated[
    SecretStr,
    PlainSerializer(
        lambda v: v.get_secret_value() if isinstance(v, SecretStr) else str(v),
        return_type=str,
        when_used="always",
    ),
]

# Context variable to track if we're inside a nested ConfigModel construction
_inside_nested_config: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_inside_nested_config", default=False
)


@dataclasses.dataclass(frozen=True)
class SupportedSources:
    sources: List[str]

    def __get_pydantic_json_schema__(
        self,
        core_schema: pydantic_core.core_schema.CoreSchema,
        handler: pydantic.GetJsonSchemaHandler,
    ) -> pydantic.json_schema.JsonSchemaValue:
        json_schema = handler(core_schema)
        json_schema.setdefault("schema_extra", {})["supported_sources"] = self.sources
        return json_schema


def _redact_model_value(model_value: Any, dict_value: Any) -> None:
    """Recursively redact SecretStr fields by walking model ↔ dict in parallel."""
    if isinstance(model_value, ConfigModel) and isinstance(dict_value, dict):
        model_value._redact_secret_fields_in_dict(dict_value)
    elif isinstance(model_value, list) and isinstance(dict_value, list):
        for m, d in zip(model_value, dict_value, strict=False):
            _redact_model_value(m, d)
    elif isinstance(model_value, dict) and isinstance(dict_value, dict):
        for key in model_value:
            if key in dict_value:
                _redact_model_value(model_value[key], dict_value[key])


class RemovedField(NamedTuple):
    """Marker that pydantic_removed_field attaches to the validator it builds."""

    name: str
    month: str
    year: int


# Attribute the marker is stored under on the validator function.
REMOVED_FIELD_MARKER = "_doc_removed_field"


def _removed_fields(model: Type[BaseModel]) -> Dict[str, RemovedField]:
    # Direct attribute access rather than getattr with a default, so a pydantic
    # change raises here instead of quietly yielding no removals.
    removed: Dict[str, RemovedField] = {}
    for decorator in model.__pydantic_decorators__.model_validators.values():
        marker = getattr(decorator.func, REMOVED_FIELD_MARKER, None)
        if isinstance(marker, RemovedField):
            removed[marker.name] = marker
    return removed


def _config_model_schema_extra(schema: Dict[str, Any], model: Type[BaseModel]) -> None:
    properties = schema.get("properties", {})

    # We use the custom "hidden_from_docs" attribute to hide fields from the
    # autogenerated docs.
    remove_fields = []
    for key, prop in properties.items():
        if prop.get("hidden_from_docs"):
            remove_fields.append(key)

    for key in remove_fields:
        del properties[key]

    # pydantic_removed_field pops the key at parse time but leaves the field declared,
    # so a removing subclass keeps inheriting it from a shared base. Marked rather than
    # deleted: ConfigModel is extra="forbid", so dropping the property would invalidate
    # recipes that still set the field, which the CLI accepts with a warning.
    for name, removed_field in _removed_fields(model).items():
        prop = properties.get(name)
        if prop is None:
            continue
        prop["deprecated"] = True
        prop["description"] = (
            f"Removed in {removed_field.month} {removed_field.year}."
            " This field is ignored and has no effect."
        )
        # Distinct from `deprecated`, which also marks fields that still work.
        prop.setdefault("schema_extra", {})["removed"] = True


class ConfigModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        ignored_types=(cached_property, functools_cached_property),
        json_schema_extra=_config_model_schema_extra,
        hide_input_in_errors=not get_debug(),
    )

    @model_validator(mode="wrap")
    @classmethod
    def _track_nesting_context(
        cls,
        data: Any,
        handler: pydantic.ValidatorFunctionWrapHandler,
        info: pydantic.ValidationInfo,
    ) -> Self:
        """
        Wrap validator that tracks nesting context for nested ConfigModel detection.

        Sets a context variable so nested ConfigModels know they're being constructed as fields.
        """
        # Set context for any nested models that will be created during field processing
        token = _inside_nested_config.set(True)
        try:
            # Process the model normally (this calls __init__ and all validators)
            instance = handler(data)
        finally:
            # Reset context after processing
            _inside_nested_config.reset(token)

        return instance

    @model_validator(mode="after")
    def _register_secret_fields(self) -> Self:
        """
        Register SecretStr fields with the secret masking registry.
        Recursively traverses nested ConfigModel instances to find all SecretStr fields.

        Only models that are constructed outside of Pydantic field processing will register secrets.
        This ensures we capture the full qualified paths for nested secrets.

        Performance: Uses batch registration for efficiency - single version
        increment instead of one per secret.
        """
        if not is_masking_enabled():
            return self

        # Only register if we're NOT inside another ConfigModel's field processing
        # This means we're a "root" model from the user's perspective
        if _inside_nested_config.get():
            return self

        # Collect all secrets recursively (including from nested models)
        secrets: Dict[str, str] = {}
        self._collect_secrets(secrets, prefix="")

        # Batch register all secrets in one operation
        if secrets:
            SecretRegistry.get_instance().register_secrets_batch(secrets)

        return self

    def _collect_secrets(self, secrets: Dict[str, str], prefix: str) -> None:
        """
        Recursively collect SecretStr fields from this model and nested ConfigModel instances.

        Args:
            secrets: Dictionary to populate with field_name -> secret_value mappings
            prefix: Prefix for nested field names (e.g., "azure_auth." for nested fields)
        """
        for field_name, _field_info in self.__class__.model_fields.items():
            field_value = getattr(self, field_name, None)

            if field_value is None:
                continue

            # Build the full field path for better debugging
            full_name = f"{prefix}{field_name}" if prefix else field_name

            if isinstance(field_value, SecretStr):
                # Direct SecretStr field
                secret_value = field_value.get_secret_value()
                if secret_value:
                    secrets[full_name] = secret_value
            elif isinstance(field_value, ConfigModel):
                # Nested ConfigModel - recurse into it
                field_value._collect_secrets(secrets, prefix=f"{full_name}.")
            elif isinstance(field_value, list):
                # Handle lists of ConfigModels
                for idx, item in enumerate(field_value):
                    if isinstance(item, ConfigModel):
                        item._collect_secrets(secrets, prefix=f"{full_name}[{idx}].")
            elif isinstance(field_value, dict):
                # Handle dicts with ConfigModel values
                for key, item in field_value.items():
                    if isinstance(item, ConfigModel):
                        item._collect_secrets(secrets, prefix=f"{full_name}[{key}].")

    def model_dump_redacted(self, **kwargs: Any) -> dict:
        """model_dump() with all SecretStr/TransparentSecretStr fields masked.

        Use this instead of model_dump() when serializing configs for logging,
        diagnostics, or UI display where credential values must not appear.
        Unlike redact_raw_config() which uses key-name heuristics, this method
        uses the actual Pydantic field types for precise redaction.
        """
        d = self.model_dump(**kwargs)
        self._redact_secret_fields_in_dict(d)
        return d

    def _redact_secret_fields_in_dict(self, d: dict) -> None:
        for field_name in list(d.keys()):
            field_value = getattr(self, field_name, None)
            if isinstance(field_value, SecretStr):
                d[field_name] = "********"
            else:
                _redact_model_value(field_value, d.get(field_name))

    @classmethod
    def parse_obj_allow_extras(cls, obj: Any) -> Self:
        """Parse an object, silently ignoring any fields not defined on the model.

        This is useful when parsing a config dict that may contain fields for a
        broader config class (e.g. a full ingestion recipe) into a narrower one.
        """
        if not isinstance(obj, dict):
            return cls.model_validate(obj)
        relaxed_cls = type(
            cls.__name__, (cls,), {"model_config": ConfigDict(extra="ignore")}
        )
        return relaxed_cls.model_validate(obj)  # type: ignore[attr-defined,return-value]


class PermissiveConfigModel(ConfigModel):
    # A permissive config model that allows extra fields.
    # This is useful for cases where we want to strongly type certain fields,
    # but still allow the user to pass in arbitrary fields that we don't care about.
    # It is usually used for argument bags that are passed through to third-party libraries.

    model_config = ConfigDict(extra="allow")


class ConnectionModel(BaseModel):
    """Represents the config associated with a connection"""

    model_config = ConfigDict(extra="allow", hide_input_in_errors=not get_debug())


class TransformerSemantics(ConfigEnum):
    """Describes semantics for aspect changes"""

    OVERWRITE = auto()  # Apply changes blindly
    PATCH = auto()  # Only apply differences from what exists already on the server


class TransformerSemanticsConfigModel(ConfigModel):
    semantics: TransformerSemantics = TransformerSemantics.OVERWRITE
    replace_existing: bool = False


class DynamicTypedConfig(ConfigModel):
    # Once support for discriminated unions gets merged into Pydantic, we can
    # simplify this configuration and validation.
    # See https://github.com/samuelcolvin/pydantic/pull/2336.

    type: str = Field(
        description="The type of the dynamic object",
    )
    # This config type is declared Optional[Any] here. The eventual parser for the
    # specified type is responsible for further validation.
    config: Optional[Any] = Field(
        default=None,
        description="The configuration required for initializing the state provider. Default: The datahub_api config if set at pipeline level. Otherwise, the default DatahubClientConfig. See the defaults (https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/graph/client.py#L19).",
    )


# TODO: Many of these exception types are fairly specialized and shouldn't live in a common module.


class MetaError(Exception):
    """A base class for all meta exceptions."""


class PipelineExecutionError(MetaError):
    """An error occurred when executing the pipeline."""


class GraphError(MetaError):
    """An error in communicating with the DataHub Graph."""


class OperationalError(GraphError):
    """A GraphError with extra debug annotations."""

    message: str
    info: dict

    def __init__(self, message: str, info: Optional[dict] = None):
        self.message = message
        self.info = info or {}


@dataclasses.dataclass(frozen=True)
class GraphQLErrorDetail:
    """One error from the ``errors`` list of a GraphQL response."""

    message: str
    extensions: Dict[str, object] = dataclasses.field(default_factory=dict, hash=False)

    @property
    def code(self) -> Optional[int]:
        """The error code in ``extensions.code``, such as 403 or 404.

        None if the error has no code, for example when the query itself is invalid.
        """
        code = self.extensions.get("code")
        if isinstance(code, int) and not isinstance(code, bool):
            return code
        return None


class GraphQLQueryError(GraphError):
    """The DataHub server answered a GraphQL request with errors.

    ``errors`` lists the errors the server sent, in order. Each has a ``message``
    and, if the server sent one, a ``code``. Entries that are not in the standard
    GraphQL form are left out.

    Other failures of the same request raise other errors:

    - The server answers with an HTTP error status, such as 400, 429 or 503:
      :class:`OperationalError`, with no ``errors``.
    - The server cannot be reached, or the request times out: a ``requests``
      exception.

    ``GraphQLQueryError`` and ``OperationalError`` are both a ``GraphError``.
    """

    def __init__(
        self, message: object, errors: Sequence[GraphQLErrorDetail] = ()
    ) -> None:
        super().__init__(message)
        self.errors: Tuple[GraphQLErrorDetail, ...] = tuple(errors)


class ConfigurationError(MetaError):
    """A configuration error."""


class IgnorableError(MetaError):
    """An error that can be ignored."""


class TraceTimeoutError(OperationalError):
    """Failure to complete an API Trace within the timeout."""


class TraceValidationError(OperationalError):
    """Failure to complete the expected write operation."""


@runtime_checkable
class ExceptionWithProps(Protocol):
    def get_telemetry_props(self) -> Dict[str, Any]: ...


def should_show_stack_trace(exc: Exception) -> bool:
    # Unless the exception is a ValidationError or explicitly opts out of stack traces,
    # we should show the stack trace.

    if isinstance(exc, ValidationError) or isinstance(exc.__cause__, ValidationError):
        return False

    return getattr(exc, "SHOW_STACK_TRACE", True)


class ConfigurationWarning(Warning):
    """A configuration warning."""


class ConfigurationMechanism(ABC):
    @abstractmethod
    def load_config(self, config_fp: IO) -> dict:
        pass


class AllowDenyPattern(ConfigModel):
    """A class to store allow deny regexes.

    Patterns are matched against the start of the string only, not the entire
    string - a pattern does not need to match to the end to be considered a match.
    For example, the pattern "prod" matches "prod", "prod_east", and "production".
    To require an exact match, anchor your pattern explicitly, e.g. "^prod$".
    """

    # This regex is used to check if a given rule is a regex expression or a literal.
    # Note that this is not a perfect check. For example, the '.' character should
    # be considered a regex special character, but it's used frequently in literal
    # patterns and hence we allow it anyway.
    IS_SIMPLE_REGEX: ClassVar = re.compile(r"^[A-Za-z0-9 _.-]+$")

    allow: List[str] = Field(
        default=[".*"],
        description="List of regex patterns to include in ingestion. Patterns match "
        "from the start of the string only, not the entire string - anchor with "
        "'^...$' for an exact match, e.g. '^prod$'.",
    )
    deny: List[str] = Field(
        default=[],
        description="List of regex patterns to exclude from ingestion. Patterns match "
        "from the start of the string only, not the entire string - anchor with "
        "'^...$' for an exact match, e.g. '^prod$'.",
    )
    ignoreCase: Optional[bool] = Field(
        default=True,
        description="Whether to ignore case sensitivity during pattern matching.",
    )  # Name comparisons should default to ignoring case

    @property
    def regex_flags(self) -> int:
        return re.IGNORECASE if self.ignoreCase else 0

    @functools_cached_property
    def _compiled_allow(self) -> "List[re.Pattern]":
        """Evaluating compiled allow patterns is 1000x faster and this is in the hot path, so we cache them here for the life of this object."""
        return [re.compile(pattern, self.regex_flags) for pattern in self.allow]

    @functools_cached_property
    def _compiled_deny(self) -> "List[re.Pattern]":
        """Evaluating compiled deny patterns is 1000x faster and this is in the hot path, so we cache them here for the life of this object."""
        return [re.compile(pattern, self.regex_flags) for pattern in self.deny]

    @classmethod
    def allow_all(cls) -> "AllowDenyPattern":
        return AllowDenyPattern()

    def is_allow_all(self) -> bool:
        """Whether this pattern lets every string through.

        Use this instead of `== AllowDenyPattern.allow_all()`. `__eq__`
        compares `__dict__`, which also holds the compiled-regex caches once
        `allowed()` has run, so a used default pattern stops equalling a
        fresh one. `ignoreCase` does not matter: `.*` matches regardless.

        Only a literal `".*"` allow entry with an empty deny list counts.
        Equivalent regexes (`^.*$`, `.+`) return False, so treat False as
        "unknown", not "restricted".
        """
        return not self.deny and ".*" in self.allow

    def with_deny(self, *rules: str) -> Self:
        """A new pattern with `rules` added to the deny list, each listed once:
        duplicates already in the deny list are collapsed too."""
        return self.with_fields(deny=deduplicate_list([*self.deny, *rules]))

    def with_fields(self, **overrides: Union[List[str], bool]) -> Self:
        """A fresh pattern with this one's fields, `overrides` replacing some.

        Use this to derive a pattern; never edit `allow`/`deny` in place,
        and never `model_copy` (or `copy.deepcopy`). The compiled regexes are
        cached on first `allowed()`/`denied()` call, and those keep `__dict__`,
        so the result would go on matching the old lists.

        The rebuild round-trips through `model_dump()`, so a subclass is only
        preserved faithfully if its fields survive that: no excluded or
        aliased fields.
        """
        return type(self).model_validate({**self.model_dump(), **overrides})

    def allowed(self, string: str) -> bool:
        if self.denied(string):
            return False

        return any(pattern.match(string) for pattern in self._compiled_allow)

    def denied(self, string: str) -> bool:
        return any(pattern.match(string) for pattern in self._compiled_deny)

    def is_fully_specified_allow_list(self) -> bool:
        """
        If the allow patterns are literals and not full regexes, then it is considered
        fully specified. This is useful if you want to convert a 'list + filter'
        pattern into a 'search for the ones that are allowed' pattern, which can be
        much more efficient in some cases.
        """
        return all(
            self.IS_SIMPLE_REGEX.match(allow_pattern) for allow_pattern in self.allow
        )

    def get_allowed_list(self) -> List[str]:
        """Return the list of allowed strings as a list, after taking into account deny patterns, if possible"""
        if not self.is_fully_specified_allow_list():
            raise ValueError(
                "allow list must be fully specified to get list of allowed strings"
            )
        return [a for a in self.allow if not self.denied(a)]

    def __eq__(self, other):  # type: ignore
        return isinstance(other, self.__class__) and self.__dict__ == other.__dict__


@dataclasses.dataclass(frozen=True)
class Filters:
    """Declares which probe level an AllowDenyPattern config field filters.

    Attach with Annotated, at the field itself — the one place that already
    knows this:

        collection_pattern: Annotated[
            AllowDenyPattern, Filters(DatasetSubTypes.TABLE)
        ] = Field(default=AllowDenyPattern.allow_all(), description="...")

    Needed where the field's name cannot be derived from the level's DataHub
    subtype, which is the normal case whenever config naming follows the source
    system's own vocabulary (Mongo collections, Aerospike sets) as it should.
    The connector's ingestion path already applies this pattern to that level;
    declaring it here means the probe reads the same fact rather than guessing
    from the name, so the two cannot drift apart.

    A field that filters more than one kind (e.g. Salesforce's object_pattern,
    reused for both standard and custom objects) stacks one Filters per kind
    in the Annotated metadata — resolution checks every Filters instance
    present, not just the first:

        object_pattern: Annotated[
            AllowDenyPattern,
            Filters(DatasetSubTypes.SALESFORCE_STANDARD_OBJECT),
            Filters(DatasetSubTypes.SALESFORCE_CUSTOM_OBJECT),
        ] = Field(default=AllowDenyPattern.allow_all(), description="...")

    `also_filters` names kinds this field is consulted for WITHOUT being the
    field a caller would edit for them. Unity's table_pattern is checked for
    every table-like kind, as its ingestion does, while `view_pattern` stays
    the field a view's verdict reports and `--try-allow` edits:

        table_pattern: Annotated[
            AllowDenyPattern,
            Filters(DatasetSubTypes.TABLE, also_filters=[DatasetSubTypes.VIEW]),
        ] = Field(default=AllowDenyPattern.allow_all(), description="...")

    Stacking Filters and naming `also_filters` answer different questions, so
    they do not compete: a stacked kind makes this THE field for that kind,
    and two fields claiming one kind that way is a declaration error. A kind
    in `also_filters` adds this field to the set a verdict for that kind may
    consult, which is what tells the probe whether the verdict could depend on
    a container nobody named.

    `kind` is a DataHub subtype constant — a StrEnum member, hence a str. It is
    typed str so this module stays free of any ingestion imports.
    """

    kind: str
    # A tuple, not a list: Filters is frozen and used as a dict key by the
    # declaration walk, so it has to stay hashable.
    also_filters: Tuple[str, ...] = ()

    def __init__(self, kind: str, also_filters: Sequence[str] = ()) -> None:
        # Written out so callers may pass a list, which reads better at the
        # field than a one-element tuple's trailing comma.
        object.__setattr__(self, "kind", kind)
        object.__setattr__(self, "also_filters", tuple(also_filters))


@dataclasses.dataclass(frozen=True)
class Enables:
    """Declares that this bool field enables a probe level: True, ingestion
    emits that kind; False, it emits none of it, whatever its pattern says.

    Sibling of Filters, attached the same way, at the field:

        include_views: Annotated[bool, Enables(DatasetSubTypes.VIEW)] = Field(
            default=True, description="Whether views should be ingested."
        )

    The polarity is fixed: True enables. A field whose True means skip
    (`skip_views`) must not carry it, since the probe would then report the
    kind excluded exactly when ingestion emits it. Only False switches the
    kind off, so an Optional[bool] left unset reads as enabled.

    Declare it only where False stops the kind being emitted at all; a flag
    deciding what is emitted about an object (lineage, profiling) is not one.
    A field enabling more than one kind stacks one Enables per kind, as
    Filters does:

        include_views: Annotated[
            bool,
            Enables(DatasetSubTypes.VIEW),
            Enables(DatasetSubTypes.SEMANTIC_MODEL),
        ] = Field(default=True, description="...")

    `kind` is a DataHub subtype constant, typed str as Filters' is.
    """

    kind: str


@dataclasses.dataclass(frozen=True)
class FiltersByRule:
    """Declares that this field's rules, not an AllowDenyPattern, decide which
    objects of a probe level are ingested.

    Sibling of Filters, for a level no pattern states: a list of path rules,
    or a bool under which the level follows from what else is ingested. The
    field can be of any type, which is why this is not Enables: a bool can be
    either. The probe reports the kind filtered by rule, naming this field,
    and asks the config's probe_verdict_override to judge every name of it.

        path_specs: Annotated[
            List[PathSpec],
            FiltersByRule(DatasetContainerSubTypes.FOLDER),
            FiltersByRule(DatasetSubTypes.TABLE),
        ] = Field(description="...")

    One per kind, stacked as Filters stacks. A kind it marks has no pattern
    field, so it carries no Filters.

    `kind` is a DataHub subtype constant, typed str as Filters' is.
    """

    kind: str


@dataclasses.dataclass(frozen=True)
class Qualifier:
    """Declares that this field names the container a probe qualifies with.

    Sibling of Filters above, and for the same reason: the field already
    knows this, so the framework reads it rather than each connector
    declaring a method that restates the field's own name.

        project_ids: Annotated[List[str], Qualifier()] = Field(...)

    A qualified schema or table name is `<container>.<schema>[.<entity>]`,
    and the container normally comes from the caller -- a recipe may span
    several databases or projects and only the caller knows which one it is
    asking about. This marks the field to fall back to when the caller names
    none, which keeps `probe filter` answerable without a --parent for the
    common single-container recipe.

    `authoritative` inverts that: the config wins over the caller. Redshift
    connects to exactly one database, so honouring a different --parent
    would answer about a database the recipe does not read.

    A list field qualifies only when it pins exactly one value; several have
    no single answer to give without guessing, and guessing produces a
    confident verdict about a different object.
    """

    authoritative: bool = False


class KeyValuePattern(ConfigModel):
    """
    The key-value pattern is used to map a regex pattern to a set of values.
    For example, you can use it to map a table name to a list of tags to apply to it.

    Rule keys are matched against the start of the string only, not the entire
    string - a key does not need to match to the end to be considered a match.
    To require an exact match, anchor your pattern explicitly, e.g. "^prod$".
    """

    rules: Dict[str, List[str]] = Field(
        default={".*": []},
        description="Maps a regex pattern to the list of values to apply when it "
        "matches. Patterns match from the start of the string only, not the entire "
        "string - anchor with '^...$' for an exact match, e.g. '^prod$'.",
    )
    first_match_only: bool = Field(
        default=True,
        description="Whether to stop after the first match. If false, all matching rules will be applied.",
    )

    @classmethod
    def all(cls) -> "KeyValuePattern":
        return KeyValuePattern()

    def value(self, string: str) -> List[str]:
        matching_keys = [key for key in self.rules if re.match(key, string)]
        if not matching_keys:
            return []
        elif self.first_match_only:
            return self.rules[matching_keys[0]]
        else:
            return deduplicate_list(
                [v for key in matching_keys for v in self.rules[key]]
            )


class VersionedConfig(ConfigModel):
    version: LaxStr = "1"
