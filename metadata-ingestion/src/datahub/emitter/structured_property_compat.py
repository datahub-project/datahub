"""Structured property patches for servers that store one value list per property.

The patch builders address the values of one source directly, at
``/properties/<urn>/allAttributedValues/<source>``. Servers without that field accept only
operations on the whole property, so the REST emitter rewrites the patches it sends to them.
"""

import itertools
import json
from typing import Any, Dict, List, Tuple, Union

from datahub.emitter.aspect import JSON_PATCH_CONTENT_TYPE
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.mcp_patch_builder import UNIT_SEPARATOR, _Patch
from datahub.metadata.schema_classes import (
    ChangeTypeClass,
    GenericAspectClass,
    MetadataChangeProposalClass,
    StructuredPropertiesClass,
)

_ITEMS_FIELD = "allAttributedValues"
_Keys = Dict[str, List[str]]
_PROPERTY_KEYS: _Keys = {"properties": ["propertyUrn"]}
# Matches an entry only if the source wrote it.
_SOURCE_KEYS: _Keys = {
    "properties": ["propertyUrn", f"attribution{UNIT_SEPARATOR}source"]
}


def is_patch_by_source(
    mcp: Union[MetadataChangeProposalClass, MetadataChangeProposalWrapper],
) -> bool:
    return (
        mcp.aspectName == StructuredPropertiesClass.ASPECT_NAME
        and mcp.changeType == ChangeTypeClass.PATCH
        and isinstance(mcp.aspect, GenericAspectClass)
        and f"/{_ITEMS_FIELD}/".encode() in mcp.aspect.value
    )


def to_whole_property_patches(
    mcp: MetadataChangeProposalClass,
) -> List[MetadataChangeProposalClass]:
    """Rewrite a patch for a server without per-source values.

    Sets and adds replace the property's value, as they did in earlier SDKs. A remove of a
    source's values removes the property if that source wrote it. The result is several
    proposals, to send in order, when the operations need different ``arrayPrimaryKeys``.

    Raises:
        ValueError: If the patch removes a single value, which such a server can't do.
    """
    assert mcp.aspect is not None
    payload = json.loads(mcp.aspect.value)
    if isinstance(payload, list):
        payload = {"patch": payload}
    keys: _Keys = payload.get("arrayPrimaryKeys") or _PROPERTY_KEYS

    converted: List[Tuple[_Keys, Dict[str, Any]]] = []
    # What this patch has set each property to, so that adds extend it.
    written: Dict[str, Dict[str, Any]] = {}
    for op in payload["patch"]:
        _, _, prop, *rest = op["path"].split("/")
        if rest[:1] != [_ITEMS_FIELD] or len(rest) < 2:
            if op["op"] == "add" and not rest:
                written[prop] = op["value"]
            else:
                written.pop(prop, None)
            converted.append((keys, op))
        elif op["op"] == "remove":
            if len(rest) > 2:
                raise ValueError(
                    "Removing one value of a structured property needs a newer DataHub "
                    f"server: {_Patch.unquote_path_component(prop)} on {mcp.entityUrn}"
                )
            written.pop(prop, None)
            converted.append(
                (_SOURCE_KEYS, {**op, "path": f"/properties/{prop}/{rest[1]}"})
            )
        else:
            adds_one_value = len(rest) > 2
            items = [op["value"]] if adds_one_value else list(op["value"].values())
            if not adds_one_value or prop not in written:
                written[prop] = {
                    "propertyUrn": _Patch.unquote_path_component(prop),
                    "values": [],
                }
                converted.append(
                    (
                        _PROPERTY_KEYS,
                        {
                            "op": "add",
                            "path": f"/properties/{prop}",
                            "value": written[prop],
                        },
                    )
                )
            entry = written[prop]
            for item in items:
                if item["value"] not in entry["values"]:
                    entry["values"].append(item["value"])
                # An entry has room for one attribution: that of the last write.
                entry.pop("attribution", None)
                if item.get("attribution"):
                    entry["attribution"] = item["attribution"]

    return [
        MetadataChangeProposalClass(
            entityType=mcp.entityType,
            changeType=mcp.changeType,
            auditHeader=mcp.auditHeader,
            entityUrn=mcp.entityUrn,
            entityKeyAspect=mcp.entityKeyAspect,
            aspectName=mcp.aspectName,
            aspect=GenericAspectClass(
                value=json.dumps(
                    {"arrayPrimaryKeys": group_keys, "patch": [op for _, op in group]}
                ).encode(),
                contentType=JSON_PATCH_CONTENT_TYPE,
            ),
            systemMetadata=mcp.systemMetadata,
            headers=mcp.headers,
        )
        for group_keys, group in itertools.groupby(converted, key=lambda c: c[0])
    ]
