import contextlib
import logging
import operator
import re
import time
from functools import reduce
from typing import Any, Dict, List, Mapping, Match, Optional, TypedDict, Union, cast

from datahub.configuration.common import ConfigModel
from datahub.emitter import mce_builder
from datahub.emitter.mce_builder import (
    OwnerType,
    make_user_urn,
    validate_ownership_type,
)
from datahub.metadata.schema_classes import (
    AuditStampClass,
    DomainsClass,
    InstitutionalMemoryClass,
    InstitutionalMemoryMetadataClass,
    OwnerClass,
    OwnershipClass,
    OwnershipSourceClass,
    OwnershipTypeClass,
    StructuredPropertiesClass,
    StructuredPropertyValueAssignmentClass,
)
from datahub.utilities.urns.structured_properties_urn import (
    make_structured_property_urn,
)

logger = logging.getLogger(__name__)


def _get_best_match(the_match: Match, group_name: str) -> str:
    with contextlib.suppress(IndexError):
        return the_match.group(group_name)

    with contextlib.suppress(IndexError):
        return the_match.group(1)

    return the_match.group(0)


def _make_owner_category_list(
    owner_type: OwnerType,
    owner_category: Any,
    owner_category_urn: Optional[str],
    owner_ids: List[str],
) -> List[Dict]:
    return [
        {
            "urn": mce_builder.make_owner_urn(owner_id, owner_type),
            "category": owner_category,
            "categoryUrn": owner_category_urn,
        }
        for owner_id in owner_ids
    ]


_match_regexp = re.compile(r"{{\s*\$match\s*}}", flags=re.MULTILINE)


class _StructuredPropertyEntry(TypedDict):
    """One structured-property value assignment flowing through operations_map."""

    urn: str
    value: Union[str, float]


def _insert_match_value(original_value: str, match_value: str) -> str:
    """
    If the original value is something like "foo{{ $match }}bar", then we insert the match value
    e.g. "foo<match_value>bar". Otherwise, it will leave the original value unchanged.
    """
    # re.sub() processes backslash escapes in the replacement string.
    return _match_regexp.sub(match_value.replace("\\", r"\\"), original_value)


def _coerce_structured_property_value(value: Any) -> Optional[Union[str, float]]:
    """
    Coerce a single value to one of the types supported by
    com.linkedin.structured.PrimitivePropertyValue (string | double).
    """
    if value is None:
        return None
    if isinstance(value, bool):
        # bool is a subtype of int in Python; stringify to avoid coercing
        # True/False into 1.0/0.0 silently.
        return str(value)
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        return value
    return str(value)


def _coerce_structured_property_values(value: Any) -> List[Union[str, float]]:
    """Coerce a value (or list of values) into a list of primitive property values."""
    if isinstance(value, list):
        coerced_list: List[Union[str, float]] = []
        for item in value:
            coerced = _coerce_structured_property_value(item)
            if coerced is not None:
                coerced_list.append(coerced)
        return coerced_list
    coerced = _coerce_structured_property_value(value)
    return [coerced] if coerced is not None else []


class Constants:
    ADD_DOC_LINK_OPERATION = "add_doc_link"
    ADD_TAG_OPERATION = "add_tag"
    ADD_TERM_OPERATION = "add_term"
    ADD_TERMS_OPERATION = "add_terms"
    ADD_OWNER_OPERATION = "add_owner"
    ADD_DOMAIN_OPERATION = "add_domain"
    ADD_STRUCTURED_PROPERTY_OPERATION = "add_structured_property"
    # Operations whose rule is applied to each item of a list-valued property.
    # The rest (domain, doc link, structured property) keep whole-list semantics.
    PER_LIST_ITEM_OPERATIONS = (
        ADD_TAG_OPERATION,
        ADD_TERM_OPERATION,
        ADD_TERMS_OPERATION,
        ADD_OWNER_OPERATION,
    )

    OPERATION = "operation"
    OPERATION_CONFIG = "config"
    TAG = "tag"
    TERM = "term"
    DOMAIN = "domain"
    DOC_LINK = "link"
    DOC_DESCRIPTION = "description"
    OWNER_TYPE = "owner_type"
    OWNER_CATEGORY = "owner_category"
    MATCH = "match"
    USER_OWNER = "user"
    GROUP_OWNER = "group"
    OPERAND_DATATYPE_SUPPORTED = [int, bool, str, float, list]
    TAG_PARTITION_KEY = "PARTITION_KEY"
    TAG_DIST_KEY = "DIST_KEY"
    TAG_SORT_KEY = "SORT_KEY"
    SEPARATOR = "separator"
    STRUCTURED_PROPERTY_URN = "structured_property_urn"
    STRUCTURED_PROPERTY_VALUE = "value"
    STRUCTURED_PROPERTY_VALUE_TYPE = "value_type"
    STRUCTURED_PROPERTY_VALUE_TYPE_STRING = "string"
    STRUCTURED_PROPERTY_VALUE_TYPE_NUMBER = "number"


class _MappingOwner(ConfigModel):
    owner: str
    owner_type: str = OwnershipTypeClass.DATAOWNER


_StructuredPropertyValueT = Union[str, float, int, bool, List[Union[str, float, int]]]


class _DatahubProps(ConfigModel):
    tags: Optional[List[str]] = None
    terms: Optional[List[str]] = None
    owners: Optional[List[Union[str, _MappingOwner]]] = None
    domain: Optional[str] = None
    structured_properties: Optional[Dict[str, _StructuredPropertyValueT]] = None

    def make_owner_category_list(self) -> List[Dict]:
        if self.owners is None:
            return []

        res = []
        for owner in self.owners:
            if isinstance(owner, str):
                owner_id = owner
                owner_category = OwnershipTypeClass.DATAOWNER
            else:
                owner_id = owner.owner
                owner_category = owner.owner_type
            owner_id = make_user_urn(owner_id)
            owner_category, owner_category_urn = validate_ownership_type(owner_category)

            res.append(
                {
                    "urn": owner_id,
                    "category": owner_category,
                    "categoryUrn": owner_category_urn,
                }
            )
        return res


class OperationProcessor:
    """
    A general class that processes a dictionary of properties and operations defined on it.
    An action is defined over a property with a specific match condition. If the condition is satisfied then the
    operation is carried out.
    Supported operations include: add_tag, add_term, add_terms, add_owner, add_domain,
    add_doc_link, and add_structured_property.
    For e.g below is a sample definition of two operations in yaml format
    operation_def:
      business_owner:
        match: ".*"
        operation: "add_owner"
        config:
          owner_type: "user"
      has_pii:
        match: true
        operation: "add_tag"
        config:
          tag: "has_pii"
      data_load_frequency:
        match: ".*"
        operation: "add_structured_property"
        config:
          structured_property_urn: "urn:li:structuredProperty:data.load.frequency"

    The raw input properties can be -
    "meta": {
        "business_owner": "jdoe.lastnew223@gmail.com",
        "has_pii": true,
      }
    If the match clause of both operations are satisfied on the raw properties a tag and a term aspect
    will be returned for further processing.
    """

    operation_defs: Dict[str, Dict] = {}
    tag_prefix: str = ""

    def __init__(
        self,
        operation_defs: Dict[str, Dict],
        tag_prefix: str = "",
        owner_source_type: Optional[str] = None,
        strip_owner_email_id: bool = False,
        match_nested_props: bool = False,
    ):
        self.operation_defs = operation_defs
        self.tag_prefix = tag_prefix
        self.strip_owner_email_id = strip_owner_email_id
        self.owner_source_type = owner_source_type
        self.match_nested_props = match_nested_props

    def process(self, raw_props: Mapping[str, Any]) -> Dict[str, Any]:
        # Defining the following local variables -
        # operations_map - the final resulting map when operations are processed.
        # Against each operation the values to be applied are stored.
        # for e.g "tag_operation" -> set("has_pii", "external")
        # operation_key : the property on which an operation is defined in the defs
        # operation config: map which contains the parameters to carry out that operation.
        # For e.g for add_tag operation config will have the tag value.
        # operation_type: the type of operation (add_tag, add_term, etc.)

        # Process the special "datahub" property, which supports tags, terms, and owners.
        operations_map: Dict[str, list] = {}
        try:
            raw_datahub_prop = raw_props.get("datahub")
            if raw_datahub_prop:
                datahub_prop = _DatahubProps.parse_obj_allow_extras(raw_datahub_prop)
                if datahub_prop.tags:
                    # Note that tags get converted to urns later because we need to support the tag prefix.
                    operations_map.setdefault(Constants.ADD_TAG_OPERATION, []).extend(
                        datahub_prop.tags
                    )

                if datahub_prop.terms:
                    operations_map.setdefault(Constants.ADD_TERM_OPERATION, []).extend(
                        mce_builder.make_term_urn(term) for term in datahub_prop.terms
                    )

                if datahub_prop.owners:
                    operations_map.setdefault(Constants.ADD_OWNER_OPERATION, []).extend(
                        datahub_prop.make_owner_category_list()
                    )

                if datahub_prop.domain:
                    operations_map.setdefault(
                        Constants.ADD_DOMAIN_OPERATION, []
                    ).append(mce_builder.make_domain_urn(datahub_prop.domain))

                if datahub_prop.structured_properties:
                    self._add_datahub_structured_properties_to_map(
                        datahub_prop.structured_properties, operations_map
                    )
        except Exception as e:
            logger.error(f"Error while processing datahub property: {e}")

        # Process the actual directives.
        try:
            for operation_key in self.operation_defs:
                operation_type = self.operation_defs.get(operation_key, {}).get(
                    Constants.OPERATION
                )
                operation_config = self.operation_defs.get(operation_key, {}).get(
                    Constants.OPERATION_CONFIG
                )
                if not operation_type or not operation_config:
                    continue
                raw_props_value = raw_props.get(operation_key)
                if not raw_props_value and self.match_nested_props:
                    try:
                        raw_props_value = reduce(
                            operator.getitem, operation_key.split("."), raw_props
                        )
                    except (KeyError, TypeError):
                        # The path runs into a value that isn't a dict (a string,
                        # list or bool): this directive doesn't apply, the rest do.
                        pass

                # get_match joins all matching items of a list into a single match,
                # which would turn `tags: [a, b]` into one tag "a,b". For multi-valued
                # operations, evaluate each item as its own single-item list instead:
                # this keeps get_match's list semantics (the whole matching item is
                # used) while producing one tag/term/owner per item.
                if (
                    isinstance(raw_props_value, list)
                    and operation_type in Constants.PER_LIST_ITEM_OPERATIONS
                ):
                    candidate_values: List[Any] = [[item] for item in raw_props_value]
                else:
                    candidate_values = [raw_props_value]

                for candidate_value in candidate_values:
                    maybe_match = self.get_match(
                        self.operation_defs[operation_key][Constants.MATCH],
                        candidate_value,
                    )
                    if maybe_match is None:
                        continue
                    operation = self.get_operation_value(
                        operation_key,
                        operation_type,
                        operation_config,
                        maybe_match,
                        raw_props_value=candidate_value,
                    )
                    self._add_operation_to_map(
                        operations_map, operation_type, operation
                    )
        except Exception as e:
            logger.error(f"Error while processing operation defs over raw_props: {e}")

        aspect_map: Dict[str, Any] = {}  # map of aspect name to aspect object
        try:
            aspect_map = self.convert_to_aspects(operations_map)
        except Exception as e:
            logger.error(f"Error while converting operations map to aspects: {e}")
        return aspect_map

    @staticmethod
    def _add_operation_to_map(
        operations_map: Dict[str, list],
        operation_type: str,
        operation: Optional[
            Union[str, Dict, List[str], List[Dict], List[_StructuredPropertyEntry]]
        ],
    ) -> None:
        if not operation:
            return
        if operation_type == Constants.ADD_TERMS_OPERATION:
            # add_terms yields a list of term urns; aggregate them with add_term.
            operation_type = Constants.ADD_TERM_OPERATION
        if isinstance(operation, list):
            operations_map.setdefault(operation_type, []).extend(operation)
        else:
            operations_map.setdefault(operation_type, []).append(operation)

    def _add_datahub_structured_properties_to_map(
        self,
        raw_properties: Dict[str, _StructuredPropertyValueT],
        operations_map: Dict[str, list],
    ) -> None:
        """Translate `datahub.structured_properties` shorthand entries into the
        flat `{"urn": ..., "value": ...}` form that `convert_to_aspects` consumes."""
        for prop_id, prop_value in raw_properties.items():
            # Wrap per-property so one bad key (e.g. urn:li:tag:...) doesn't
            # abort the whole bag and silently drop the surviving entries.
            try:
                urn = make_structured_property_urn(prop_id)
            except Exception as e:
                logger.warning(
                    f"Skipping datahub.structured_properties entry '{prop_id}': "
                    f"could not build structured property URN: {e}"
                )
                continue
            for coerced in _coerce_structured_property_values(prop_value):
                entry: _StructuredPropertyEntry = {"urn": urn, "value": coerced}
                operations_map.setdefault(
                    Constants.ADD_STRUCTURED_PROPERTY_OPERATION, []
                ).append(entry)

    def convert_to_aspects(self, operation_map: Dict[str, list]) -> Dict[str, Any]:
        aspect_map: Dict[str, Any] = {}

        if Constants.ADD_TAG_OPERATION in operation_map:
            tag_aspect = mce_builder.make_global_tag_aspect_with_tag_list(
                sorted(set(operation_map[Constants.ADD_TAG_OPERATION]))
            )

            aspect_map[Constants.ADD_TAG_OPERATION] = tag_aspect

        if Constants.ADD_OWNER_OPERATION in operation_map:
            owner_aspect = OwnershipClass(
                owners=[
                    OwnerClass(
                        owner=x.get("urn"),
                        type=x.get("category"),
                        typeUrn=x.get("categoryUrn"),
                        source=(
                            OwnershipSourceClass(type=self.owner_source_type)
                            if self.owner_source_type
                            else None
                        ),
                    )
                    for x in sorted(
                        operation_map[Constants.ADD_OWNER_OPERATION],
                        key=lambda x: x["urn"],
                    )
                ]
            )

            aspect_map[Constants.ADD_OWNER_OPERATION] = owner_aspect

        if Constants.ADD_TERM_OPERATION in operation_map:
            term_aspect = mce_builder.make_glossary_terms_aspect_from_urn_list(
                sorted(set(operation_map[Constants.ADD_TERM_OPERATION]))
            )
            aspect_map[Constants.ADD_TERM_OPERATION] = term_aspect

        if Constants.ADD_DOMAIN_OPERATION in operation_map:
            domain_aspect = DomainsClass(
                domains=[
                    mce_builder.make_domain_urn(domain)
                    for domain in operation_map[Constants.ADD_DOMAIN_OPERATION]
                ]
            )
            aspect_map[Constants.ADD_DOMAIN_OPERATION] = domain_aspect

        if Constants.ADD_STRUCTURED_PROPERTY_OPERATION in operation_map:
            # Aggregate multiple rules targeting the same property URN into a
            # single value-list assignment, dropping duplicates.
            grouped_values: Dict[str, List[Union[str, float]]] = {}
            for entry in operation_map[Constants.ADD_STRUCTURED_PROPERTY_OPERATION]:
                if not isinstance(entry, dict):
                    logger.warning(
                        f"Dropping malformed structured-property entry "
                        f"(expected dict, got {type(entry).__name__}): {entry!r}"
                    )
                    continue
                urn = entry.get("urn")
                value = entry.get("value")
                if not urn or value is None:
                    logger.warning(
                        f"Dropping incomplete structured-property entry "
                        f"(urn={urn!r}, value={value!r})"
                    )
                    continue
                values_list = grouped_values.setdefault(urn, [])
                if value not in values_list:
                    values_list.append(value)

            if grouped_values:
                structured_properties_aspect = StructuredPropertiesClass(
                    properties=[
                        StructuredPropertyValueAssignmentClass(
                            propertyUrn=urn,
                            values=values_list,
                        )
                        for urn, values_list in sorted(grouped_values.items())
                    ]
                )
                aspect_map[Constants.ADD_STRUCTURED_PROPERTY_OPERATION] = (
                    structured_properties_aspect
                )

        if Constants.ADD_DOC_LINK_OPERATION in operation_map:
            try:
                if len(
                    operation_map[Constants.ADD_DOC_LINK_OPERATION]
                ) == 1 and isinstance(
                    operation_map[Constants.ADD_DOC_LINK_OPERATION], list
                ):
                    docs_dict = cast(
                        List[Dict], operation_map[Constants.ADD_DOC_LINK_OPERATION]
                    )[0]
                    if "description" not in docs_dict or "link" not in docs_dict:
                        raise Exception(
                            "Documentation_link meta_mapping config needs a description key and a link key"
                        )

                    now = int(time.time() * 1000)  # milliseconds since epoch
                    institutional_memory_element = InstitutionalMemoryMetadataClass(
                        url=docs_dict["link"],
                        description=docs_dict["description"],
                        createStamp=AuditStampClass(
                            time=now, actor="urn:li:corpuser:ingestion"
                        ),
                    )

                    # create a new institutional memory aspect
                    institutional_memory_aspect = InstitutionalMemoryClass(
                        elements=[institutional_memory_element]
                    )

                    aspect_map[Constants.ADD_DOC_LINK_OPERATION] = (
                        institutional_memory_aspect
                    )
                else:
                    raise Exception(
                        f"Expected 1 item of type list for the documentation_link meta_mapping config,"
                        f" received type of {type(operation_map[Constants.ADD_DOC_LINK_OPERATION])}"
                        f", and size of {len(operation_map[Constants.ADD_DOC_LINK_OPERATION])}."
                    )

            except Exception as e:
                logger.error(
                    f"Error while constructing aspect for documentation link and description : {e}"
                )

        return aspect_map

    def get_operation_value(
        self,
        operation_key: str,
        operation_type: str,
        operation_config: Dict,
        match: Match,
        raw_props_value: Any = None,
    ) -> Optional[
        Union[str, Dict, List[str], List[Dict], List[_StructuredPropertyEntry]]
    ]:
        if (
            operation_type == Constants.ADD_TAG_OPERATION
            and operation_config[Constants.TAG]
        ):
            tag = operation_config[Constants.TAG]
            tag = _insert_match_value(tag, _get_best_match(match, "tag"))

            if self.tag_prefix:
                tag = self.tag_prefix + tag
            return tag
        elif operation_type == Constants.ADD_OWNER_OPERATION:
            owner_id = _get_best_match(match, "owner")
            owner_ids: List[str] = [_id.strip() for _id in owner_id.split(",")]

            owner_type_raw = operation_config.get(
                Constants.OWNER_TYPE, Constants.USER_OWNER
            )
            owner_type_mapping: Dict[str, OwnerType] = {
                Constants.USER_OWNER: OwnerType.USER,
                Constants.GROUP_OWNER: OwnerType.GROUP,
            }
            if owner_type_raw not in owner_type_mapping:
                logger.warning(
                    f"Invalid owner type: {owner_type_raw}. Valid owner types are {', '.join(owner_type_mapping.keys())}"
                )
                return None
            owner_type = owner_type_mapping[owner_type_raw]

            owner_category = (
                operation_config.get(Constants.OWNER_CATEGORY)
                or OwnershipTypeClass.DATAOWNER
            )
            owner_category, owner_category_urn = validate_ownership_type(owner_category)

            if self.strip_owner_email_id:
                owner_ids = [
                    self.sanitize_owner_ids(owner_id) for owner_id in owner_ids
                ]

            return _make_owner_category_list(
                owner_ids=owner_ids,
                owner_category=owner_category,
                owner_category_urn=owner_category_urn,
                owner_type=owner_type,
            )

        elif (
            operation_type == Constants.ADD_TERM_OPERATION
            and operation_config[Constants.TERM]
        ):
            term = operation_config[Constants.TERM]
            term = _insert_match_value(term, _get_best_match(match, "term"))
            return mce_builder.make_term_urn(term)
        elif operation_type == Constants.ADD_DOMAIN_OPERATION and operation_config.get(
            Constants.DOMAIN
        ):
            domain = operation_config[Constants.DOMAIN]
            domain = _insert_match_value(domain, _get_best_match(match, "domain"))
            return mce_builder.make_domain_urn(domain)
        elif (
            operation_type == Constants.ADD_DOC_LINK_OPERATION
            and operation_config[Constants.DOC_LINK]
            and operation_config[Constants.DOC_DESCRIPTION]
        ):
            link = operation_config[Constants.DOC_LINK]
            link = _insert_match_value(link, _get_best_match(match, "link"))
            description = operation_config[Constants.DOC_DESCRIPTION]
            return {"link": link, "description": description}

        elif operation_type == Constants.ADD_TERMS_OPERATION:
            separator = operation_config.get(Constants.SEPARATOR, ",")
            captured_terms = match.group(0)
            return [
                mce_builder.make_term_urn(term.strip())
                for term in captured_terms.split(separator)
                if term.strip()
            ]
        elif operation_type == Constants.ADD_STRUCTURED_PROPERTY_OPERATION:
            raw_urn = operation_config.get(Constants.STRUCTURED_PROPERTY_URN)
            if not raw_urn:
                logger.warning(
                    f"add_structured_property rule '{operation_key}' is missing "
                    f"required config field '{Constants.STRUCTURED_PROPERTY_URN}'."
                )
                return None
            try:
                property_urn = make_structured_property_urn(raw_urn)
            except Exception as e:
                logger.warning(
                    f"add_structured_property rule '{operation_key}' has invalid "
                    f"{Constants.STRUCTURED_PROPERTY_URN}='{raw_urn}': {e}"
                )
                return None

            # An explicit `value` is treated as a template (`{{ $match }}` substitution),
            # otherwise we fall back to the raw meta value so int/float types are
            # preserved into the PrimitivePropertyValue coercion below.
            if Constants.STRUCTURED_PROPERTY_VALUE in operation_config:
                raw_value = operation_config[Constants.STRUCTURED_PROPERTY_VALUE]
                best_match = _get_best_match(match, "value")
                if isinstance(raw_value, str):
                    raw_value = _insert_match_value(raw_value, best_match)
                elif isinstance(raw_value, list):
                    raw_value = [
                        _insert_match_value(v, best_match) if isinstance(v, str) else v
                        for v in raw_value
                    ]
            else:
                raw_value = raw_props_value

            # value_type is a coercion hint: `number` casts string -> float.
            # string/date/urn/rich_text are all stored as strings and pass through;
            # GMS validates the definition's real type server-side.
            value_type = operation_config.get(Constants.STRUCTURED_PROPERTY_VALUE_TYPE)
            if (
                value_type == Constants.STRUCTURED_PROPERTY_VALUE_TYPE_NUMBER
                and isinstance(raw_value, str)
            ):
                try:
                    raw_value = float(raw_value)
                except ValueError:
                    logger.warning(
                        f"add_structured_property rule '{operation_key}' configured with "
                        f"value_type=number but value '{raw_value}' is not numeric."
                    )
                    return None

            coerced_values = _coerce_structured_property_values(raw_value)
            if not coerced_values:
                # Matched but no coercible value — warn so it isn't a silent no-op.
                logger.warning(
                    f"add_structured_property rule '{operation_key}' matched "
                    f"but produced no usable value for "
                    f"{Constants.STRUCTURED_PROPERTY_URN}='{property_urn}' "
                    f"(raw value: {raw_value!r}); skipping."
                )
                return None
            entries: List[_StructuredPropertyEntry] = [
                {"urn": property_urn, "value": v} for v in coerced_values
            ]
            return entries
        return None

    def sanitize_owner_ids(self, owner_id: str) -> str:
        if owner_id.__contains__("@"):
            owner_id = owner_id[0 : owner_id.index("@")]
        return owner_id

    def get_match(self, match_clause: Any, raw_props_value: Any) -> Optional[Match]:
        # function to check if a match clause is satisfied to a value.
        if not any(
            isinstance(raw_props_value, t) for t in Constants.OPERAND_DATATYPE_SUPPORTED
        ):
            return None

        # Handle list values by checking if any item in the list matches
        if isinstance(raw_props_value, list):
            # For lists, we need to find at least one matching item
            # Return a match with the concatenated values of all matching items
            matching_items = []
            for item in raw_props_value:
                if isinstance(item, str):
                    match = re.match(match_clause, item)
                    if match:
                        matching_items.append(item)
                elif isinstance(match_clause, type(item)):
                    match = re.match(str(match_clause), str(item))
                    if match:
                        matching_items.append(str(item))

            if matching_items:
                # Create a synthetic match object with all matching items joined
                combined_value = ",".join(matching_items)
                return re.match(
                    ".*", combined_value
                )  # Always matches, returns combined value
            return None

        # Handle scalar values (existing logic)
        elif not isinstance(raw_props_value, type(match_clause)):
            return None
        elif isinstance(raw_props_value, str):
            return re.match(match_clause, raw_props_value)
        else:
            return re.match(str(match_clause), str(raw_props_value))
