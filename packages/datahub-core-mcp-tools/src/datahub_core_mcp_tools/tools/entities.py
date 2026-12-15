"""Entity retrieval: get_entities and list_schema_fields."""

import inspect
import json
from dataclasses import dataclass
from typing import (
    Annotated,
    Callable,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Optional,
    Sequence,
    cast,
)

from datahub.cli.env_utils import get_boolean_env_variable
from fastmcp.exceptions import ToolError
from loguru import logger
from pydantic import AfterValidator, BeforeValidator, Field
from pydantic_core import from_json

from .. import arg_validation, entity_cleaning, graphql_helpers
from ..logical_model import (
    DATASET_URN_PREFIX,
    LOGICAL_PARENT_KEY,
    PHYSICAL_CHILDREN_KEY,
    PHYSICAL_CHILDREN_UNAVAILABLE_KEY,
    PhysicalChildrenLookup,
    lookup_physical_children,
    shape_logical_parent,
)
from ..read_backend import get_read_backend
from ..related_documents import collect_published_related_documents
from ..result_policy import (
    apply_decision,
    attach_header,
    configuration_response,
    current_decisions,
    is_configuration,
    label_reader_response,
    trust_labeled,
)
from ..schema_matching import FieldText, LexicalFieldMatcher, SchemaFieldMatcher
from ..sibling_merge import merge_siblings
from ..version_requirements import read_only
from ..view_scope import ViewCheckError, documents_outside_view

# Opt-in: structured properties on every schema field cost tokens on every column.
SCHEMA_FIELD_EXTRA_ATTRS_IN_GET_ENTITIES = get_boolean_env_variable(
    "SCHEMA_FIELD_EXTRA_ATTRS_IN_GET_ENTITIES", default=False
)
# list_schema_fields pages by keyword, limit and offset under the schema token budget,
# so it returns them by default: otherwise properties written to columns (e.g. agent
# guidance) could be written through the tools but never read back.
SCHEMA_FIELD_EXTRA_ATTRS_IN_LIST_SCHEMA_FIELDS = get_boolean_env_variable(
    "SCHEMA_FIELD_EXTRA_ATTRS_IN_LIST_SCHEMA_FIELDS", default=True
)

# A domain or data product is read to learn what is in it. Withheld behind a field
# name, its member counts read as "this domain has no assets", and agents fell back to
# guessing keyword searches, so get_entities always returns them. Counts only: the
# members themselves are listed by search, which applies the caller's View and the
# result policy that a member list read here would skip.
_DOMAIN_URN_PREFIX = "urn:li:domain:"
_DATA_PRODUCT_URN_PREFIX = "urn:li:dataProduct:"
_MEMBERS_KEY = "entities"
_DOMAIN_DATA_PRODUCTS_KEY = "dataProducts"
_DOMAIN_CHILDREN_KEY = "children"
_DOMAIN_MEMBER_FIELDS = (_MEMBERS_KEY, _DOMAIN_DATA_PRODUCTS_KEY, _DOMAIN_CHILDREN_KEY)
_DATA_PRODUCT_MEMBER_FIELDS = (_MEMBERS_KEY,)
_MEMBER_FIELDS = frozenset(_DOMAIN_MEMBER_FIELDS)
_MEMBERS_HINT_KEY = "membersHint"
_NOT_APPLICABLE_KEY = "notApplicableFields"

# `fields` is a strict allowlist: naming `ownership` returns the core fields plus
# ownership and nothing else. Measured on real payloads, schemaMetadata alone is ~40%
# of a response, and an additive `fields` could never leave it out.
#
# The names are published as a schema enum: without one, callers invented plausible
# names (groupMembership, statistics, usage) on about a quarter of requests. Only the
# levers are advertised: fields that are fetched but withheld unless named.
_ADVERTISED_FIELDS = (
    "description",
    "documentation",
    "properties",
    "schemaMetadata",
    "ownership",
    "tags",
    "glossaryTerms",
    "domain",
    "structuredProperties",
    "statsSummary",
    "relatedDocuments",
    # A dataset's data contract: its URN and state.
    "contract",
    "health",
    "info",
    # An assertion's last 10 completed runs with their observed values.
    "runEvents",
    # Metric edges: lists with no size limit, so a caller has to name them.
    "semanticModel",
    "metricRelationships",
    "metricUpstreams",
    "editableProperties",
    "viewProperties",
    "parentDomains",
    "dataProduct",
    # The datasets a data job declares as its inputs and outputs.
    "inputOutput",
)

# Always returned, so naming one changes nothing. Accepted rather than rejected: a call
# must not fail for asking after data it was about to be handed.
_ALWAYS_PRESENT_FIELDS = frozenset(
    {
        "deprecation",
        "aiContext",
        "relatedAssets",
        "parentDocument",
        "card",
        "subTypes",
        "definition",
        "siblings",
        LOGICAL_PARENT_KEY,
        PHYSICAL_CHILDREN_KEY,
        PHYSICAL_CHILDREN_UNAVAILABLE_KEY,
    }
)
# A domain's or data product's members are returned unasked for those entity types
# only, so they are accepted by name but are not in _ALWAYS_PRESENT_FIELDS.
_ACCEPTED_FIELDS = (
    frozenset(_ADVERTISED_FIELDS) | _ALWAYS_PRESENT_FIELDS | _MEMBER_FIELDS
)


def _validate_field(value: str) -> str:
    """Accept any real field name while the schema advertises only the levers."""
    if value not in _ACCEPTED_FIELDS:
        raise ValueError(
            f"unknown field {value!r}; valid fields: {sorted(_ADVERTISED_FIELDS)}"
        )
    return value


EntityField = Annotated[
    str,
    AfterValidator(_validate_field),
    Field(json_schema_extra={"enum": list(_ADVERTISED_FIELDS)}),
]

# Always returned, so a caller can name and reference what came back. Each entity type
# carries its own identity keys: a query's `subjects`, a structured property's
# `definition`, a chart's `chartId`.
_CORE_FIELDS = frozenset(
    {
        "urn",
        "type",
        "name",
        "platform",
        "url",
        "subType",
        "subTypes",
        "hierarchicalName",
        "chartId",
        "dashboardId",
        "tool",
        "definition",
        "subjects",
        # An agent that cannot see a deprecation recommends the deprecated table.
        "deprecation",
        # Instructions the data's owners wrote for agents; an agent that skips
        # them answers against their stated rules.
        "aiContext",
        "error",
        # Sibling URNs (the dbt model behind a warehouse table). Their metadata is
        # merged in, but a caller must still learn the other entity exists.
        "siblings",
        # A Semantic Model Dataset's only link back to its model.
        "semanticModelProperties",
        # An OKF document's card (document_card.py): what it is, how far to trust it,
        # and the facts its frontmatter states that its body does not.
        "card",
        # Logical model links. Not lineage, so no other tool shows them.
        LOGICAL_PARENT_KEY,
        PHYSICAL_CHILDREN_KEY,
        PHYSICAL_CHILDREN_UNAVAILABLE_KEY,
    }
)

# Returned when the caller names nothing. Dropping `properties` from this default
# measured worse in evals: agents made more calls to recover it than it saved.
_DEFAULT_FIELDS = frozenset({"properties"})

_DESCRIPTION_KEY = "description"
# Asked for together with the description: the same question of a different aspect.
_DOCUMENTATION_KEY = "documentation"
_DOCUMENT_URN_PREFIX = "urn:li:document:"
# `attribution.sourceDetail` key that names the document an extracted `documentation`
# entry was copied from.
_DOCUMENTATION_ORIGIN_KEY = "origin"
_DATA_CONTRACT_KEY = "contract"
_DATA_CONTRACT_URN_PREFIX = "urn:li:dataContract:"
_DATA_CONTRACT_FIELDS = frozenset({"status", "properties", "result"})

# Name and description live under `info` for these URNs.
_INFO_IDENTITY_PREFIXES = ("urn:li:metric:", "urn:li:semanticModel:")
_LIFTED_INFO_KEYS = frozenset({"name", "description"})

_DescriptionSite = Literal["top", "properties", "info", "editableProperties"]

# The parts of a document's `info` small enough to lift to the top level. `contents`
# stays behind, which is what `contentHint` is for. `relatedDocuments` names the
# doc-to-doc links here and the reverse lookup on assets: one name for "documents
# related to this".
_LIFTED_DOCUMENT_INFO_KEYS = frozenset(
    {
        "title",
        "relatedAssets",
        "relatedDocuments",
        "parentDocument",
        "source",
        "lastModified",
    }
)
# Neither document link list is bounded or paged by the query.
_MAX_DOCUMENT_LINKS = 25


# Agents rarely name `structuredProperties`, so get_entities names the omitted ones.
_STRUCTURED_PROPERTIES_KEY = "structuredProperties"
_MAX_OMITTED_PROPERTY_NAMES = 10


def _structured_property_names(value: object) -> list[str]:
    """Display names (else qualified names) of the structured properties in ``value``."""
    entries = value.get("properties") if isinstance(value, dict) else value
    names: list[str] = []
    for entry in entries if isinstance(entries, list) else []:
        prop = entry.get("structuredProperty") if isinstance(entry, dict) else None
        definition = (prop or {}).get("definition") or {}
        name = definition.get("displayName") or definition.get("qualifiedName")
        if isinstance(name, str) and name:
            names.append(name)
    return names


def _describe_omitted(
    name: str, value: object, *, name_structured_properties: bool
) -> str:
    """One entry of the omitted-fields manifest; sized only where the size changes
    what the caller does next."""
    if name == "schemaMetadata" and isinstance(value, dict):
        count = len(value.get("fields") or [])
        return f"{name} ({count} columns)" if count else name
    if name == _DOCUMENTATION_KEY and isinstance(value, list):
        # Named as well as sized: nothing else tells an agent that the rest of a
        # description lives under `documentation`.
        chars = sum(map(len, entity_cleaning.documentation_text_of(value)))
        return f"{name} ({chars:,} chars, propagated / AI-generated / doc-extracted description)"
    if name == _STRUCTURED_PROPERTIES_KEY and name_structured_properties:
        # Named, so the agent can tell whether the fact it wants is in here.
        names = _structured_property_names(value)
        if names:
            shown = ", ".join(names[:_MAX_OMITTED_PROPERTY_NAMES])
            more = ", ..." if len(names) > _MAX_OMITTED_PROPERTY_NAMES else ""
            return f"{name} ({len(names)}: {shown}{more})"
    return name


def _select_schema_columns(schema: dict, columns: Sequence[str]) -> dict:
    """Note when `schema_columns` matched nothing.

    clean_get_entities_response already chose the columns from the whole schema and
    recorded `totalColumns` and `matchedColumns`.
    """
    if not isinstance(schema.get("fields"), list) or not any(
        c and c.strip() for c in columns
    ):
        return schema
    out = {**schema}
    total = out.setdefault("totalColumns", len(schema["fields"]))
    if not out.setdefault("matchedColumns", 0):
        # Otherwise indistinguishable from a dataset with no schema.
        out["note"] = f"no column matched {list(columns)}; {total} available"
    return out


def _has_info_identity(entity: dict) -> bool:
    urn = entity.get("urn")
    return isinstance(urn, str) and urn.startswith(_INFO_IDENTITY_PREFIXES)


def _find_description(entity: dict) -> tuple[Optional[str], _DescriptionSite]:
    """The entity's description and which block holds it.

    A description written in the UI or SDK (`editableProperties`) is what the entity
    page shows, so it wins over the ingested one in `properties`.
    """
    top = entity.get(_DESCRIPTION_KEY)
    if isinstance(top, str) and top:
        return top, "top"
    sites: list[_DescriptionSite] = ["editableProperties", "properties"]
    if _has_info_identity(entity):
        sites.append("info")
    for site in sites:
        block = entity.get(site)
        if isinstance(block, dict):
            nested = block.get(_DESCRIPTION_KEY)
            if isinstance(nested, str) and nested:
                return nested, site
    return None, "top"


def _drop_nested_key(projected: dict, block_key: str, field_key: str) -> None:
    """Remove one key from a nested block, and the block when that empties it."""
    block = projected.get(block_key)
    if not isinstance(block, dict) or field_key not in block:
        return
    trimmed = {key: value for key, value in block.items() if key != field_key}
    if trimmed:
        projected[block_key] = trimmed
    else:
        del projected[block_key]


def _apply_description(projected: dict, entity: dict, wanted: bool) -> Optional[int]:
    """Put the description at the top level, or take it out; its length if removed.

    Never edits a nested block in place: `projected` shares them with `entity`.
    """
    text, _site = _find_description(entity)
    if wanted and text is not None:
        # One place whatever block stored it, so the shape doesn't depend on that.
        projected[_DESCRIPTION_KEY] = text
    elif not wanted:
        projected.pop(_DESCRIPTION_KEY, None)
    _drop_nested_key(projected, "properties", _DESCRIPTION_KEY)
    _drop_nested_key(projected, "editableProperties", _DESCRIPTION_KEY)
    if _has_info_identity(entity):
        _drop_nested_key(projected, "info", _DESCRIPTION_KEY)
    return len(text) if not wanted and text is not None else None


def _requested_fields(
    fields: Optional[Sequence[str]], schema_columns: Optional[Sequence[str]]
) -> set[str]:
    requested = {f.strip() for f in fields} if fields else set()
    if schema_columns:
        # Naming columns implies asking for the schema.
        requested.add("schemaMetadata")
    if fields is None and not schema_columns:
        requested |= _DEFAULT_FIELDS
    return requested


def _restore_own_description(
    entity: dict, text: str, site: _DescriptionSite, wanted: bool
) -> None:
    """Put the entity's own description back after truncate_descriptions capped it.

    Requested, it gets the larger REQUESTED_DESCRIPTION_LENGTH_LIMIT; withheld, it goes
    back whole so project_entity reports its real length in `omittedFields`.
    """
    limit = graphql_helpers.REQUESTED_DESCRIPTION_LENGTH_LIMIT if wanted else len(text)
    holder = entity if site == "top" else entity.get(site)
    if isinstance(holder, dict):
        holder[_DESCRIPTION_KEY] = entity_cleaning.sanitize_and_truncate_description(
            text, limit, dropped_count=True
        )


def _urns_under(entries: object, key: str) -> List[str]:
    """URNs out of a [{<key>: {urn}}] list, the shape both document link fields use."""
    urns: List[str] = []
    for entry in entries if isinstance(entries, list) else []:
        target = entry.get(key) if isinstance(entry, dict) else None
        if isinstance(target, dict) and target.get("urn"):
            urns.append(target["urn"])
    return urns


def _origin_document(entry: object) -> Optional[str]:
    """The document a `documentation` entry was extracted from, if it was."""
    attribution = entry.get("attribution") if isinstance(entry, dict) else None
    details = attribution.get("sourceDetail") if isinstance(attribution, dict) else None
    for detail in details if isinstance(details, list) else []:
        if not isinstance(detail, dict):
            continue
        value = detail.get("value")
        if (
            detail.get("key") == _DOCUMENTATION_ORIGIN_KEY
            and isinstance(value, str)
            and value.startswith(_DOCUMENT_URN_PREFIX)
        ):
            return value
    return None


def _document_urns_in(entity: dict) -> List[str]:
    """Documents a raw read would hand out besides the entity itself.

    A document's links, an asset's related documents, and the documents whose excerpts
    were copied onto an asset's `documentation`.
    """
    info = entity.get("info")
    urns: List[str] = []
    if isinstance(info, dict):
        urns += _urns_under(info.get("relatedDocuments"), "document")
        urns += _urns_under([info.get("parentDocument")], "document")
    related = entity.get("relatedDocuments")
    if isinstance(related, dict):
        urns += [
            doc["urn"]
            for doc in related.get("documents") or []
            if isinstance(doc, dict) and isinstance(doc.get("urn"), str)
        ]
    documentation = entity.get("documentation")
    if isinstance(documentation, dict):
        urns += [
            origin
            for entry in documentation.get("documentations") or []
            if (origin := _origin_document(entry)) is not None
        ]
    return urns


def _drop_documents(entity: dict, outside: frozenset[str]) -> None:
    """Remove from a raw read every link to, listing of and excerpt from ``outside``."""
    if not outside:
        return
    info = entity.get("info")
    if isinstance(info, dict):
        if isinstance(info.get("relatedDocuments"), list):
            info["relatedDocuments"] = [
                link
                for link in info["relatedDocuments"]
                if not set(_urns_under([link], "document")) & outside
            ]
        if set(_urns_under([info.get("parentDocument")], "document")) & outside:
            info["parentDocument"] = None
    related = entity.get("relatedDocuments")
    if isinstance(related, dict) and isinstance(related.get("documents"), list):
        kept = [
            doc
            for doc in related["documents"]
            if not (isinstance(doc, dict) and doc.get("urn") in outside)
        ]
        dropped = len(related["documents"]) - len(kept)
        related["documents"] = kept
        if isinstance(related.get("count"), int):
            related["count"] = len(kept)
        # Only this page was checked; documents on later pages still count.
        if isinstance(related.get("total"), int):
            related["total"] = max(0, related["total"] - dropped)
    documentation = entity.get("documentation")
    if isinstance(documentation, dict) and isinstance(
        documentation.get("documentations"), list
    ):
        documentation["documentations"] = [
            entry
            for entry in documentation["documentations"]
            if _origin_document(entry) not in outside
        ]


def _lift_document_info(projected: dict, entity: dict) -> bool:
    """Surface a document's identity and links out of `info`.

    True when `info` held nothing else, which keeps it out of `omittedFields`.
    """
    info = entity.get("info")
    if not isinstance(info, dict):
        return False
    if info.get("title") and "name" not in projected:
        projected["name"] = info["title"]
    for key, item_key in (("relatedAssets", "asset"), ("relatedDocuments", "document")):
        urns = _urns_under(info.get(key), item_key)
        if urns and key not in projected:
            projected[key] = urns[:_MAX_DOCUMENT_LINKS]
            if len(urns) > _MAX_DOCUMENT_LINKS:
                projected[f"{key}Total"] = len(urns)
    parent = info.get("parentDocument")
    parent_document = parent.get("document") if isinstance(parent, dict) else None
    if isinstance(parent_document, dict) and parent_document.get("urn"):
        projected["parentDocument"] = parent_document["urn"]
    if isinstance(info.get("source"), dict) and info["source"]:
        # sourceType + externalUrl: the way back to an externally ingested original.
        projected["source"] = info["source"]
    if isinstance(info.get("lastModified"), str):
        projected["lastModified"] = info["lastModified"]
    # `info` is nameable; return what remains rather than the same links twice.
    if isinstance(projected.get("info"), dict):
        remainder = {
            k: v
            for k, v in projected["info"].items()
            if k not in _LIFTED_DOCUMENT_INFO_KEYS
        }
        if remainder:
            projected["info"] = remainder
        else:
            del projected["info"]
    return not any(
        key not in _LIFTED_DOCUMENT_INFO_KEYS and value not in (None, [], {}, "")
        for key, value in info.items()
    )


def _not_returned(
    fields: Optional[Sequence[str]], projected: dict, entity: dict
) -> List[str]:
    """The advertised fields the caller named that this response holds nothing for.

    Without this, a named field that came back empty read as "the entity has none",
    though the query may simply not select it for this entity type.
    """
    missing: List[str] = []
    for name in dict.fromkeys(f.strip() for f in fields or []):
        if name not in _ADVERTISED_FIELDS and name not in _MEMBER_FIELDS:
            continue
        if name in _MEMBER_FIELDS:
            # project_entity reports these: an unresolved count, or a field this read
            # does not return for this type.
            continue
        if name == _DESCRIPTION_KEY:
            present = _find_description(entity)[0] is not None or entity.get(
                _DOCUMENTATION_KEY
            ) not in (None, [], {}, "")
        else:
            # Checked on the input too: lifts move values out of their blocks.
            present = any(
                source.get(name) not in (None, [], {}, "")
                for source in (projected, entity)
            )
        if not present:
            missing.append(name)
    return missing


def _lift_info_identity(projected: dict, entity: dict) -> bool:
    """Lift `info.name` to the top level; True when `info` held only name and description."""
    if not _has_info_identity(entity):
        return False
    info = entity.get("info")
    if isinstance(info, dict):
        name = info.get("name")
        if isinstance(name, str) and name and "name" not in projected:
            projected["name"] = name
    _drop_nested_key(projected, "info", "name")
    if not isinstance(info, dict):
        return False
    return not any(
        key not in _LIFTED_INFO_KEYS and value not in (None, [], {}, "")
        for key, value in info.items()
    )


def _member_fields_returned(entity: dict, include_members: bool) -> Sequence[str]:
    """The member count fields this read returns for the entity's type."""
    if not include_members:
        return ()
    urn = str(entity.get("urn", ""))
    if urn.startswith(_DOMAIN_URN_PREFIX):
        return _DOMAIN_MEMBER_FIELDS
    if urn.startswith(_DATA_PRODUCT_URN_PREFIX):
        return _DATA_PRODUCT_MEMBER_FIELDS
    return ()


def _not_applicable(
    fields: Optional[Sequence[str]], returned: Sequence[str]
) -> List[str]:
    """Member fields named that this read does not return for this entity.

    Listed apart from notReturnedFields: a dataset asked for `dataProducts` (its own
    field is `dataProduct`) would otherwise read as belonging to no data product.
    """
    return [
        name
        for name in dict.fromkeys(f.strip() for f in fields or [])
        if name in _MEMBER_FIELDS and name not in returned
    ]


def _member_total(entity: dict, key: str) -> Optional[int]:
    """The member count GMS returned under ``key``; None when it did not resolve."""
    block = entity.get(key)
    total = block.get("total") if isinstance(block, dict) else None
    # bool is an int subclass; neither it nor a negative number is a count.
    if isinstance(total, bool) or not isinstance(total, int) or total < 0:
        return None
    return total


def _may_have_members(entity: dict, key: str) -> bool:
    # A count that failed to resolve is not a zero: the hint still says how to list.
    total = _member_total(entity, key)
    return total is None or total > 0


def _search_call(filter_text: str) -> str:
    """A search call with the filter as a JSON string, the form a tool call takes.

    Shown as a string literal, the filter is read as one: escaping it this way gives
    the filter text back however the agent reads it.
    """
    return f"search(filter={json.dumps(filter_text, ensure_ascii=False)})"


def _members_hint(urn: str, entity: dict) -> Optional[str]:
    """The search filters that list a domain's or data product's members.

    The entity read returns counts only, so without this an agent stops at the count
    or guesses a keyword search that misses members. The URN is quoted: an id may
    hold words or characters the filter syntax would otherwise read as its own.
    """
    quoted = "'" + urn.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if urn.startswith(_DOMAIN_URN_PREFIX):
        steps = []
        has_assets = _may_have_members(entity, _MEMBERS_KEY)
        has_children = _may_have_members(entity, _DOMAIN_CHILDREN_KEY)
        if has_assets or has_children:
            # A parent domain often holds no assets itself, only through its children.
            steps.append(
                f"its assets with {_search_call(f'domain WITHIN {quoted}')}, which "
                "includes its child domains' assets and its data products; domain = "
                "matches this domain only"
            )
        if _may_have_members(entity, _DOMAIN_DATA_PRODUCTS_KEY):
            steps.append(
                "its data products with "
                + _search_call(f"entity_type = dataProduct AND domain = {quoted}")
            )
        if has_children:
            steps.append(
                "its child domains with "
                + _search_call(f"entity_type = domain AND parent_domain = {quoted}")
            )
        if not steps:
            return None
        # The counts are GMS totals; search applies the View and skips soft-deleted
        # and non-asset entities, so its results can differ and are the ones to trust.
        return (
            "List "
            + "; ".join(steps)
            + ". Search results, not these counts, are the members you can see: "
            "search applies your View, so it can return fewer. If search finds "
            "none, say search could not list them rather than that the domain is "
            "empty."
        )
    if urn.startswith(_DATA_PRODUCT_URN_PREFIX):
        if _may_have_members(entity, _MEMBERS_KEY):
            # The dataProduct search field arrived in DataHub 1.8.0. It is a copy of
            # membership kept on each asset, which a backfill fills in, so search can
            # also trail the count for a while. An empty search therefore has several
            # likely causes, and the hint names them rather than guess at one.
            return (
                f"List its assets with {_search_call(f'data_product = {quoted}')}, "
                "paging with offset. Search results, not this count, are the "
                "members you can see: search applies your View. If search finds "
                "none, say search could not list its assets rather than that the "
                "data product is empty: a View, if one applies, may hide them, the "
                "search index may not have caught up, or a server before DataHub "
                "1.8 cannot filter by data product."
            )
    return None


def project_entity(
    entity: dict,
    fields: Optional[Sequence[str]],
    schema_columns: Optional[Sequence[str]] = None,
    *,
    name_structured_properties: bool = False,
    include_members: bool = False,
) -> dict:
    """The core fields plus what the caller named.

    ``name_structured_properties`` lists omitted structured properties by name. Only
    get_entities sets it: lineage nodes would pay for names on every node.

    ``include_members`` returns a domain's or data product's member counts and the
    search that lists them. Only get_entities sets it, for the same reason.

    Anything withheld is listed in `omittedFields`, sized where that matters. That
    manifest is what makes a strict default safe: a caller can tell "not requested"
    from "does not exist".
    """
    requested = _requested_fields(fields, schema_columns)
    keep = _CORE_FIELDS | requested
    if _DESCRIPTION_KEY in requested:
        # A propagated-only description lives in `documentation`.
        keep = keep | {_DOCUMENTATION_KEY}
    urn = str(entity.get("urn", ""))
    if urn.startswith("urn:li:query:"):
        # A query's SQL is in `properties.statement`: that block is the entity.
        keep = keep | {"properties"}
    if urn.startswith("urn:li:schemaField:"):
        # A column read by its own URN is read for these, and named by the first two.
        keep = keep | {
            "fieldPath",
            "parent",
            "structuredProperties",
            _DOCUMENTATION_KEY,
            "semanticFieldAnnotation",
        }
    if urn.startswith(_DATA_CONTRACT_URN_PREFIX):
        # A contract has no content beyond its state, members and result.
        keep = keep | _DATA_CONTRACT_FIELDS
    unresolved_counts: List[str] = []
    member_fields = _member_fields_returned(entity, include_members)
    # Member blocks hold a page of members not checked against the caller's View, so
    # only a domain or data product read by get_entities returns them, as counts.
    keep = (keep - _MEMBER_FIELDS) | frozenset(member_fields)
    projected = {k: v for k, v in entity.items() if k in keep}
    for key in member_fields:
        # A data product's first page of members is fetched but not returned:
        # it has not been checked against the caller's View.
        total = _member_total(entity, key)
        if total is None:
            # Response cleanup drops a null count, so a missing key is unresolved
            # too. Reported in notReturnedFields rather than read as zero.
            projected.pop(key, None)
            unresolved_counts.append(key)
        else:
            projected[key] = {"total": total}
    if member_fields:
        if hint := _members_hint(urn, entity):
            projected[_MEMBERS_HINT_KEY] = hint

    # Some entities carry their name only inside `properties`.
    if "name" not in projected:
        props = entity.get("properties")
        if isinstance(props, dict) and props.get("name"):
            projected["name"] = props["name"]

    info_fully_lifted = _lift_info_identity(projected, entity)
    is_document = urn.startswith(_DOCUMENT_URN_PREFIX)
    if is_document:
        info_fully_lifted = _lift_document_info(projected, entity) or info_fully_lifted

    if schema_columns and isinstance(projected.get("schemaMetadata"), dict):
        projected["schemaMetadata"] = _select_schema_columns(
            projected["schemaMetadata"], schema_columns
        )

    omitted = [
        _describe_omitted(k, v, name_structured_properties=name_structured_properties)
        for k, v in entity.items()
        if k not in keep
        # Never fetchable in full: get_entities returns them as counts, other
        # reads not at all.
        and k not in _MEMBER_FIELDS
        and v not in (None, [], {}, "")
        and not (k == "info" and info_fully_lifted)
        # _apply_description lists it below, with its size.
        and k != _DESCRIPTION_KEY
    ]
    dropped = _apply_description(
        projected, entity, wanted=_DESCRIPTION_KEY in requested
    )
    if dropped is not None:
        # Characters, so the caller can judge whether fetching it is worth a call.
        omitted.insert(0, f"description ({dropped:,} chars)")

    # A withheld body would otherwise read as "this document has no body".
    if is_document and "contents" not in (projected.get("info") or {}):
        info = entity.get("info")
        contents = info.get("contents") if isinstance(info, dict) else None
        if isinstance(contents, dict) and contents.get("text"):
            projected["contentHint"] = (
                "Document body not included here; use grep_documents to read it."
            )

    if omitted:
        projected["omittedFields"] = omitted
    not_returned = list(
        dict.fromkeys(_not_returned(fields, projected, entity) + unresolved_counts)
    )
    if not_returned:
        projected["notReturnedFields"] = not_returned
    if not_applicable := _not_applicable(fields, member_fields):
        projected[_NOT_APPLICABLE_KEY] = not_applicable
    return projected


def _parse_urns(urns: List[str] | str) -> tuple[List[str], bool]:
    """The requested URNs, and whether the caller passed a single URN.

    Some clients send a list as a JSON string. Malformed JSON is not repaired: it is
    taken as one value, which URN validation then rejects with its own message.
    """
    if not isinstance(urns, str):
        return list(urns), False
    stripped = urns.strip()
    if stripped.startswith("["):
        try:
            parsed = from_json(stripped)
        except ValueError:
            return [stripped], True
        if isinstance(parsed, list) and all(isinstance(u, str) for u in parsed):
            return cast(List[str], parsed), False
    return [stripped], True


@dataclass(frozen=True)
class SchemaFieldsTool:
    """The schema-reading tools, bound to a host's column matcher.

    Each server binds its own, so one host's matcher never changes another's.
    """

    matcher: SchemaFieldMatcher

    def _read_entity(
        self,
        urn: str,
        *,
        fields: Optional[Sequence[str]],
        schema_columns: Optional[List[str]],
        named_budget: Optional[int],
        physical_children: Optional[PhysicalChildrenLookup] = None,
    ) -> dict:
        named = {f.strip() for f in fields or []}
        backend = get_read_backend()
        if not backend.exists(urn):
            raise ToolError(f"Entity {urn} not found")
        result = backend.entity(urn, include_contract=_DATA_CONTRACT_KEY in named)
        if result is None:
            raise ToolError(
                f"Entity {urn} exists but no data could be retrieved. This can happen "
                "if the entity has no aspects ingested yet, or if there's a permissions issue."
            )
        result = cast(dict, result)
        merge_siblings(result)
        shape_logical_parent(result)
        children = physical_children.of(urn) if physical_children else None
        if children:
            result[PHYSICAL_CHILDREN_KEY] = cast(dict, children)
        elif physical_children and (why := physical_children.unavailable(urn)):
            result[PHYSICAL_CHILDREN_UNAVAILABLE_KEY] = why

        # Documents already checked against the View, so the related-documents scan
        # and the sweep below do not ask about the same URN twice.
        view_verdicts: dict[str, bool] = {}

        def outside_view(urns: Iterable[str]) -> frozenset[str]:
            urns = list(urns)
            unchecked = [u for u in dict.fromkeys(urns) if u not in view_verdicts]
            for outside in documents_outside_view(unchecked):
                view_verdicts[outside] = True
            for urn_ in unchecked:
                view_verdicts.setdefault(urn_, False)
            return frozenset(u for u in urns if view_verdicts.get(u, False))

        # One extra round trip per entity, so only when named. Documents are skipped:
        # their doc-to-doc links come from `info` (see _lift_document_info).
        if "relatedDocuments" in named and not urn.startswith(_DOCUMENT_URN_PREFIX):
            try:

                def fetch_related_page(start: int, count: int) -> Optional[dict]:
                    related = backend.related_documents(urn, start, count)
                    page = cast(dict, related.get("entity") or {}).get(
                        "relatedDocuments"
                    )
                    return page if isinstance(page, dict) else None

                related_documents = collect_published_related_documents(
                    fetch_related_page,
                    outside_view=lambda urns: outside_view(urns),
                )
                if related_documents:
                    result["relatedDocuments"] = related_documents
            except ViewCheckError:
                raise
            except Exception as e:
                logger.debug(f"Could not fetch related documents for {urn}: {e}")

        # A document named here is read as asked. Documents a read reaches on its own
        # (a link, the related-documents lookup, an excerpt copied onto an asset) are
        # held to the caller's View, as search would hold them. Outside the try above:
        # a failed check fails the call.
        _drop_documents(result, outside_view(_document_urns_in(result)))

        # Read before truncate_descriptions caps every description; the entity's own
        # one is put back under its own limit.
        own_description, description_site = _find_description(result)
        entity_cleaning.truncate_descriptions(result)
        if own_description is not None:
            _restore_own_description(
                result,
                own_description,
                description_site,
                wanted=_DESCRIPTION_KEY in _requested_fields(fields, schema_columns),
            )
        return project_entity(
            entity_cleaning.clean_get_entities_response(
                result,
                include_schema_field_entity_attrs=SCHEMA_FIELD_EXTRA_ATTRS_IN_GET_ENTITIES,
                # Named columns are picked from the whole schema, before the token
                # budget, and get their full definitions.
                selected_columns=schema_columns,
                column_matcher=self.matcher,
                schema_token_budget=named_budget,
            ),
            fields,
            schema_columns,
            name_structured_properties=True,
            include_members=True,
        )

    @read_only
    @trust_labeled
    def get_entities(
        self,
        urns: Annotated[
            arg_validation.StrListOrStr,
            Field(validation_alias=arg_validation.URNS_ALIASES),
        ],
        fields: Annotated[
            Optional[List[EntityField]],
            BeforeValidator(arg_validation.coerce_str_list),
            Field(validation_alias=arg_validation.FIELDS_ALIASES),
        ] = None,
        schema_columns: Annotated[
            Optional[List[str]], BeforeValidator(arg_validation.coerce_keyword_list)
        ] = None,
        explain_trust: bool = False,
    ) -> List[dict] | dict:
        """Get detailed information about one or more entities by their DataHub URNs.

        IMPORTANT: Pass an array of URNs to retrieve multiple entities in a single call - this is much
        more efficient than calling this tool multiple times. When examining search results, always pass
        an array with the top 3-10 result URNs to compare and find the best match.

        Accepts an array of URNs or a single URN. Supports all entity types including datasets,
        assertions, incidents, dashboards, charts, users, groups, and more. The response fields vary
        based on the entity type. In an array, a URN that cannot be read comes back as
        {"urn", "error"} in its place.

        `fields` is an allowlist: identity always, anything else only when named — including
        the description, which can be long. What was withheld is listed in `omittedFields`
        with its size, so ask again naming it rather than assuming it is missing. A field
        you named that came back with nothing is listed in `notReturnedFields`; that means
        this tool returned no value, not that the entity has none. A named
        description comes back in full unless it is very long; a cut one ends in a
        `[+N chars]` marker. For a wide table name the columns instead of the whole schema:
        schema_columns=["user_id"], matched by column name, best match first. A
        whole-schema dump returns each column's description as a short preview; one
        ending in a `[+N chars]` marker is truncated — name that column in
        schema_columns to get its full definition.

        A description written in the UI or by the SDK is stored in `editableProperties`
        and is returned under `description`. A Semantic Model Dataset includes
        `semanticModelProperties` (its alias and the owning model) with its identity.
        Each column's role and expression are `semanticFieldAnnotation`, returned with
        `schemaMetadata` or `schema_columns`.

        A document published from a context repo (OKF frontmatter, DataHub 1.10.0+)
        has a `card`, always returned: its type, description, status (none
        means stable), stale_after and whether it has passed (`stale`), who verified or
        generated it, and the facts its frontmatter states under `facts` (a table's
        grain, a metric's timezone), which the body often leaves out. `facts_omitted`
        counts keys left off. It also has concept_id, declared_id, bundle and
        bundle_root, which the okf_* search filters match.

        Descriptions written by propagation, by AI, or extracted from a linked document
        live in `documentation`, not `description`. Asking for `description` returns
        both. Each `documentation` entry carries an `origin` — `propagated` and
        `ui_authored` are copies of text a human wrote, `document_extracted` is an
        excerpt of a human-written document about this asset, `ai_generated` is model
        output that may be wrong, and `declared` was stated by the entity in its
        `source` (for example a data contract).

        A dataset's `aiContext`, always returned when set, holds guidance its owners
        wrote for agents (instructions, constraints as `customInstructions`, worked
        `examples`), e.g. from a data contract; `attribution.source` names who stated
        it. Follow it when querying the dataset.

        A dataset's descriptions, tags and glossary terms include those of its siblings
        (e.g. the dbt model behind a warehouse table), merged as the DataHub UI shows them;
        `siblings` lists their URNs. A data job's declared input and output datasets are
        `inputOutput`.

        A table that implements a logical model or ODCS contract names it in
        `logicalParent`. The model or contract lists those tables in `physicalChildren`:
        the `total`, and up to 10 `entities`. This link is not lineage. To point a user
        at data to query, name a physical table, not the model. A look-alike table with
        no `logicalParent` is not linked to the model. When there are several physical
        tables, give each one's platform and full name.

        A domain returns how many assets (`entities`), data products (`dataProducts`)
        and child domains (`children`) it holds; a data product, how many assets
        (`entities`). When there are members, `membersHint` gives the search filter
        that lists them: follow it to answer "what is in" one. A count that did not
        resolve is listed in `notReturnedFields`; those names asked of any other type
        come back in `notApplicableFields`.

        For an assertion, fields=["info"] returns its definition and fields=["runEvents"]
        its last 10 completed runs with observed values (actualAggValue, rowCount,
        nativeResults, error, severity) and failed/errored counts. Long key/value lists
        are capped; `<name>Total` gives the full count.

        A data contract URN returns its `status` and its member assertions, each with its
        latest completed run (and, on DataHub Cloud, its `assertionStatus` and a rolled-up
        `result`). Judge a contract the way the DataHub contract tab does, in this order:
        `status.state` PENDING means pending (normal for contracts created from YAML);
        otherwise classify each member — by `assertionStatus` when present, else by its
        latest completed run: SUCCESS as PASSING, FAILURE as FAILING, ERROR as ERROR, INIT
        or no run as not run, which does not count. No member counted means no assertions
        have run; all PASSING means passing; any FAILING means failing; any ERROR means
        erroring. Cloud's `result.type` PASSING only means no counted member's latest
        result is a FAILURE. Past a cap, failing and erroring members come first and
        `properties.dataQualityTotal` gives the full count, so the verdict still holds.
        On a dataset, `fields=["contract"]` returns its contract URN and state;
        `contract` in `notReturnedFields` means no contract is linked to the dataset.

        With trust labels enabled, `explain_trust=true` includes the matched category's
        instruction, matched rule and classification reason on each successful item.
        """
        # Direct callers skip the argument validator, which already splits "a, b".
        schema_columns = arg_validation.coerce_keyword_list(schema_columns)
        requested, return_single = _parse_urns(urns)

        usable, skipped = arg_validation.partition_urns(
            requested, tool="get_entities", param="urns"
        )
        # An empty list asks for nothing and gets nothing; raise only when values were
        # supplied and none was usable.
        if skipped and not usable:
            raise ToolError(
                arg_validation.no_usable_urns_error("get_entities", skipped)
            )
        skip_errors = {entry["urn"]: entry["error"] for entry in skipped}

        decisions = current_decisions(usable)
        # With several URNs, a column-named read splits one entity's schema budget
        # between them, so the call stays bounded however many tables it names.
        named_budget = (
            graphql_helpers.ENTITY_SCHEMA_TOKEN_BUDGET // max(1, len(usable))
            if any(name and name.strip() for name in schema_columns or [])
            else None
        )

        physical_children = lookup_physical_children(
            graphql_helpers.get_datahub_client()._graph,
            [
                urn.strip()
                for urn in usable
                if urn.strip().startswith(DATASET_URN_PREFIX)
                and not is_configuration(urn.strip(), decisions)
            ],
        )

        # In the caller's order, so results line up with the input.
        results: list[dict] = []
        for urn in requested:
            if urn in skip_errors:
                results.append({"error": skip_errors[urn], "urn": urn})
                continue
            urn = urn.strip()
            if is_configuration(urn, decisions):
                results.append(configuration_response(urn))
                continue
            try:
                item = self._read_entity(
                    urn,
                    fields=fields,
                    schema_columns=schema_columns,
                    named_budget=named_budget,
                    physical_children=physical_children,
                )
            except ViewCheckError:
                raise
            except Exception as e:
                logger.warning(f"Error fetching entity {urn}: {e}")
                if return_single:
                    raise e if isinstance(e, ToolError) else ToolError(str(e)) from e
                results.append({"error": str(e), "urn": urn})
                continue
            results.append(
                configuration_response(urn)
                if is_configuration(urn, decisions, item)
                else item
            )

        if decisions is not None:
            results = [
                apply_decision(item, item["urn"], decisions, explain=explain_trust)
                if "error" not in item and item.get("urn")
                else item
                for item in results
            ]
        if return_single:
            attach_header(results[0], decisions, usable, reader_only=True)
            return results[0]
        return results

    def _keyword_scores(
        self,
        keywords: List[str],
        fields: List[dict],
        editable_fields: Optional[Dict[str, dict]] = None,
    ) -> list[float]:
        """Score each raw schema field against ``keywords`` with the host's matcher.

        ``editable_fields`` maps a field path to its UI edits (``editableSchemaMetadata``),
        which are searched with the ingested metadata: governance terms and tags such as
        PII are often added in DataHub rather than at the source.
        """
        editable_fields = editable_fields or {}
        field_texts = []
        for field in fields:
            schema_field_entity = field.get("schemaFieldEntity") or {}
            editable = editable_fields.get(field.get("fieldPath") or "") or {}
            texts = [
                field.get("description") or "",
                field.get("label") or "",
                editable.get("description") or "",
            ]
            # A column documented only by propagation or AI has no `description`.
            texts.extend(
                entity_cleaning.documentation_text_of(
                    # The length a matched column returns, not the preview cap, so
                    # a keyword past the preview still matches.
                    entity_cleaning.documentation_entries(
                        schema_field_entity.get("documentation"),
                        max_length=graphql_helpers.DESCRIPTION_LENGTH_HARD_LIMIT,
                    )
                )
            )
            # Whole values, so a keyword past the response's cut still matches.
            texts.extend(
                str(value)
                for prop in entity_cleaning.structured_properties_of(
                    schema_field_entity, bounded=False
                )
                for value in prop["values"]
            )
            for wrapper, list_key, item_key in (
                (field.get("tags"), "tags", "tag"),
                (field.get("glossaryTerms"), "terms", "term"),
                (editable.get("tags"), "tags", "tag"),
                (editable.get("glossaryTerms"), "terms", "term"),
            ):
                for item in (wrapper or {}).get(list_key) or []:
                    texts.append(
                        ((item.get(item_key) or {}).get("properties") or {}).get("name")
                        or ""
                    )
            field_texts.append(
                FieldText(
                    path=field.get("fieldPath") or "",
                    text=tuple(text for text in texts if text),
                )
            )
        return self.matcher.scores(keywords, field_texts)

    @read_only
    def list_schema_fields(
        self,
        urn: Annotated[str, Field(validation_alias=arg_validation.URN_ALIASES)],
        keywords: Annotated[
            Optional[List[str]],
            BeforeValidator(arg_validation.coerce_keyword_list),
            Field(validation_alias=arg_validation.KEYWORDS_ALIASES),
        ] = None,
        limit: Annotated[
            int, Field(validation_alias=arg_validation.SIZE_ALIASES, ge=1)
        ] = 100,
        offset: Annotated[
            int, Field(validation_alias=arg_validation.OFFSET_ALIASES, ge=0)
        ] = 0,
    ) -> dict:
        """Explore a dataset's columns, ranking keyword matches first.

        Pass `keywords` unless you need every column — an unfiltered dump of a wide schema
        is ~5x the cost. Keywords match descriptions and terms too, so they find columns
        whose names you cannot guess. If you already know the names,
        get_entities(schema_columns=[...]) answers in one call.

        Keyword-matched columns return their full description; an unfiltered dump returns
        each description as a preview, and one ending in a `[+N chars]` marker is truncated —
        pass that column's name as a keyword to get its full definition. Each column also
        carries its structured properties (e.g. guidance written for agents), when set.

        Column descriptions, tags and terms include those of the dataset's siblings (e.g.
        its dbt model), merged as the DataHub UI shows them.

        Args:
            urn: Dataset URN
            keywords: Keywords to rank schema fields (OR matching). Omit only to page
                     through an entire schema.
                     - Commas separate keywords; whitespace does not. Use a single keyword for a field name or phrase.
                     - Multiple keywords: Multiple keywords, matches any (OR logic).
                     - None or empty list: Returns all fields in priority order (same as get_entities).
                     Matches against fieldPath, description (including propagated and
                     AI-inferred documentation), label, tags, glossary terms and
                     structured property values, including descriptions, tags and terms
                     edited in DataHub.
                     Matching fields are returned first, best match first. Nonmatching fields
                     follow them to fill the page; keywords rank rather than filter.
            limit: Maximum number of fields to return (default: 100)
            offset: Number of fields to skip for pagination (default: 0)

        Returns:
            Dictionary with:
            - urn: The dataset URN
            - fields: List of schema fields (paginated)
            - totalFields: Total number of fields in the schema
            - returned: Number of fields actually returned
            - remainingCount: Number of fields after this page (accounts for limit and token budget; 0 at the end)
            - matchingCount: Number of fields that matched keywords (if keywords provided, None otherwise)
            - siblings: URNs of the dataset's siblings, when it has any
            - offset: The offset used
            - note: Explains additional matches and the continuation offset, no keyword
              matches, or a dataset with no schema fields, when applicable

        `returned` can be smaller than `limit` when the token budget is reached, so
        continue from offset + returned while remainingCount > 0.

        Examples:
            # Single keyword (list) - search for exact field name or phrase
            list_schema_fields(urn="urn:li:dataset:(...)", keywords=["user_email"])

            # Multiple keywords (list) - OR matching
            list_schema_fields(urn="urn:li:dataset:(...)", keywords=["email", "user"])

            # Pagination through all fields
            list_schema_fields(urn="urn:li:dataset:(...)", limit=100, offset=0)   # First 100
            list_schema_fields(urn="urn:li:dataset:(...)", limit=100, offset=100) # Next 100
        """
        # The `urn` alias lets a bare table name reach this body, where it would return
        # an empty result. Reject it and name the tool that resolves it.
        urn = arg_validation.require_urn(urn, tool="list_schema_fields")
        backend = get_read_backend()
        if not backend.exists(urn):
            raise ToolError(f"Entity {urn} not found")
        raw = backend.entity(urn)
        if raw is None:
            raise ToolError(
                f"Entity {urn} exists but no data could be retrieved. This can happen "
                "if the entity has no aspects ingested yet, or if there's a permissions issue."
            )
        result = cast(dict, raw)
        merge_siblings(result)
        # Most useful when the table itself has no schema and its sibling does.
        sibling_list = (
            {"siblings": result["siblings"]} if result.get("siblings") else {}
        )
        entity_cleaning.truncate_descriptions(result)

        raw_fields = (result.get("schemaMetadata") or {}).get("fields") or []
        total_fields = len(raw_fields)
        if total_fields == 0:
            return label_reader_response(
                {
                    "urn": urn,
                    "totalFields": 0,
                    "returned": 0,
                    "remainingCount": 0,
                    "matchingCount": None,
                    "note": "the dataset has no schema fields",
                    "offset": offset,
                    **sibling_list,
                    "fields": [],
                },
                urn,
            )

        sort_fn: Optional[Callable[[List[dict]], Iterator[dict]]] = None
        matching_count: Optional[int] = None
        # The keyword-matched columns get their full definition.
        full_text_columns: Optional[List[str]] = None
        if keywords:
            editable_fields = {
                path: editable
                for editable in (result.get("editableSchemaMetadata") or {}).get(
                    "editableSchemaFieldInfo"
                )
                or []
                if (path := editable.get("fieldPath"))
            }
            scores = self._keyword_scores(keywords, raw_fields, editable_fields)
            matched = [
                path
                for score, field in zip(scores, raw_fields, strict=True)
                if score > 0 and (path := field.get("fieldPath"))
            ]
            matching_count = len(matched)
            full_text_columns = matched or None

            def best_match_first(fields: List[dict]) -> Iterator[dict]:
                # The cleaner passes the same fields in their original order.
                ranked = sorted(
                    zip(scores, fields, strict=True),
                    key=lambda pair: (-pair[0], pair[1].get("fieldPath", "")),
                )
                return iter(field for _, field in ranked)

            sort_fn = best_match_first

        cleaned = entity_cleaning.clean_get_entities_response(
            result,
            sort_fn=sort_fn,
            offset=offset,
            limit=limit,
            include_schema_field_entity_attrs=SCHEMA_FIELD_EXTRA_ATTRS_IN_LIST_SCHEMA_FIELDS,
            full_text_columns=full_text_columns,
        )
        fields = (cleaned.get("schemaMetadata") or {}).get("fields") or []
        next_offset = offset + len(fields)

        note = {}
        if keywords and matching_count == 0:
            note["note"] = (
                f"no column matched {keywords}; the columns below are unfiltered"
            )
        elif matching_count is not None and matching_count > next_offset:
            note["note"] = (
                f"{matching_count - next_offset} more columns matched; "
                f"call again with offset={next_offset}"
            )

        return label_reader_response(
            {
                "urn": urn,
                "totalFields": total_fields,
                "returned": len(fields),
                # An offset past the end is a valid empty page; never negative, so a
                # caller can stop at 0.
                "remainingCount": max(0, total_fields - next_offset),
                "matchingCount": matching_count,
                "offset": offset,
                **sibling_list,
                **note,
                "fields": fields,
            },
            urn,
        )


# The lexical default, for direct callers and servers that bind no matcher.
_DEFAULT_TOOLS = SchemaFieldsTool(matcher=LexicalFieldMatcher())
get_entities = _DEFAULT_TOOLS.get_entities
list_schema_fields = _DEFAULT_TOOLS.list_schema_fields

# `documentation` (propagated, AI and document-extracted descriptions) is read only on
# DataHub Cloud: entity_details.gql gates it, so DataHub Core never returns it.
_CLOUD_ONLY_PARAGRAPHS = ("Descriptions written by propagation, by AI,",)


def get_entities_description(*, is_oss: bool) -> str:
    """get_entities' description, without the paragraphs about Cloud-only fields on Core."""
    doc = inspect.cleandoc(SchemaFieldsTool.get_entities.__doc__ or "")
    if not is_oss:
        return doc
    paragraphs = doc.split("\n\n")
    kept = [p for p in paragraphs if not p.startswith(_CLOUD_ONLY_PARAGRAPHS)]
    assert len(kept) == len(paragraphs) - len(_CLOUD_ONLY_PARAGRAPHS)
    return "\n\n".join(kept)
