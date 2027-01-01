"""Projects OpenAPI operations (path + HTTP method) onto DataHub `api` entities."""

import json
import logging
from collections import Counter
from typing import Any, Dict, Iterable, List, Optional, Set

from datahub.api.entities.agent.api import API_SUBTYPE_REST_ENDPOINT, Api, ApiParam
from datahub.ingestion.source.openapi_parser import (
    SpecFragment,
    _decode_json_pointer_token,
    _is_object,
    _record_skipped,
    check_sw_version,
    get_schema_from_response,
)

logger = logging.getLogger(__name__)

# Generous for a real contract, and well below the size of an aspect GMS accepts.
MAX_SCHEMA_DEFINITION_CHARS = 1_000_000

HTTP_METHODS = ("get", "post", "put", "patch", "delete", "head", "options", "trace")


class ApiOperation(Api):
    """An `Api` plus the operation tags, which `Api` has no field for."""

    tags: List[str] = []


def _resolve_ref(value: Any, sw_dict: Dict) -> Any:
    """Follow local `$ref`s of non-schema components (parameters, requestBodies,
    responses), which the schema resolver in openapi_parser does not cover."""
    seen = set()
    while isinstance(value, dict) and isinstance(value.get("$ref"), str):
        ref = value["$ref"]
        if ref in seen or not ref.startswith("#/"):
            return None
        seen.add(ref)
        value = sw_dict
        for token in ref[2:].split("/"):
            if not isinstance(value, dict):
                return None
            value = value.get(_decode_json_pointer_token(token))
    return value


def _json_schema(container: Any) -> Any:
    """Schema of a v3 `content` map or a v2 response object."""
    if not isinstance(container, dict):
        return None
    content = container.get("content")
    if not isinstance(content, dict):
        return container.get("schema")
    # Generators such as springdoc emit "application/json;charset=utf-8" or "*/*".
    by_type = {
        str(content_type).split(";", 1)[0].strip().lower(): media
        for content_type, media in content.items()
        if isinstance(media, dict) and media.get("schema")
    }
    media = by_type.get("application/json") or next(iter(by_type.values()), {})
    return media.get("schema")


def _type_hint(schema: Any) -> str:
    if not isinstance(schema, dict):
        return "object"
    schema_type = schema.get("type")
    if isinstance(schema_type, list):
        # OpenAPI 3.1 spells nullable as ["string", "null"].
        schema_type = next((t for t in schema_type if t != "null"), None)
    if schema_type == "array":
        return f"array<{_type_hint(schema.get('items'))}>"
    return schema_type if isinstance(schema_type, str) else "object"


def _text(*candidates: Any) -> Optional[str]:
    return next((c for c in candidates if isinstance(c, str) and c), None)


def _schema_params(schema: Any, sw_dict: Dict, max_depth: int) -> List[ApiParam]:
    resolved = get_schema_from_response(schema, sw_dict, max_depth=max_depth)
    if not isinstance(resolved, dict):
        return []
    properties = resolved.get("properties")
    if not isinstance(properties, dict):
        return []
    required = resolved.get("required")
    required_names = required if isinstance(required, list) else []
    return [
        ApiParam(
            name=str(name),
            data_type=_type_hint(prop),
            required=name in required_names,
            description=_text(prop.get("description"))
            if isinstance(prop, dict)
            else None,
        )
        for name, prop in properties.items()
    ]


def _declared_parameters(path_item: Dict, operation: Dict, sw_dict: Dict) -> List[Dict]:
    # Keyed by (name, in) so that an operation overrides a path-level parameter.
    declared: Dict[Any, Dict] = {}
    for owner in (path_item, operation):
        parameters = owner.get("parameters")
        for raw in parameters if isinstance(parameters, list) else []:
            param = _resolve_ref(raw, sw_dict)
            if isinstance(param, dict) and _text(param.get("name")):
                declared[(param["name"], param.get("in"))] = param
    return list(declared.values())


def _copy_ref_targets(value: Any, sw_dict: Dict, into: Dict) -> None:
    """Copy everything `value` references into `into`, at the same JSON pointer."""
    # YAML aliases can make the spec cyclic or share a node many times over, so
    # nodes are tracked by identity; sw_dict keeps them alive, so ids are stable.
    visited: Set[int] = set()
    pending = [value]
    while pending:
        node = pending.pop()
        if id(node) in visited:
            continue
        visited.add(id(node))
        if isinstance(node, list):
            pending.extend(node)
            continue
        if not isinstance(node, dict):
            continue
        pending.extend(node.values())
        ref = node.get("$ref")
        if not isinstance(ref, str) or not ref.startswith("#/"):
            continue
        *parents, name = [_decode_json_pointer_token(t) for t in ref[2:].split("/")]
        source: Any = sw_dict
        for token in (*parents, name):
            source = source.get(token) if isinstance(source, dict) else None
        if source is None:
            continue
        target = into
        for token in parents:
            target = target.setdefault(token, {})
        target[name] = source
        pending.append(source)


def _schema_definition(
    parameters: List[Dict],
    operation: Dict,
    responses: Dict,
    sw_dict: Dict,
    context: str,
) -> Optional[str]:
    """The operation's contract as a self-contained OpenAPI fragment.

    `$ref`s are kept and their targets included, rather than expanded: that stays
    lossless, and finite for recursive schemas. None if there is nothing to store,
    or if it cannot be serialized within MAX_SCHEMA_DEFINITION_CHARS.
    """
    contract = {
        "parameters": parameters,
        "requestBody": operation.get("requestBody"),
        "responses": responses,
    }
    contract = {key: value for key, value in contract.items() if value}
    if not contract:
        return None
    components: Dict[str, Any] = {}
    _copy_ref_targets(contract, sw_dict, components)
    # Nested under "operation" because Swagger v2 keeps shared `parameters` and
    # `responses` at the document root. YAML specs can hold dates, hence `default`.
    encoder = json.JSONEncoder(ensure_ascii=False, default=str)
    chunks: List[str] = []
    size = 0
    try:
        # Encoded incrementally so that nested YAML aliases, which JSON has to
        # expand, stop at the limit instead of exhausting memory.
        for chunk in encoder.iterencode({"operation": contract, **components}):
            size += len(chunk)
            if size > MAX_SCHEMA_DEFINITION_CHARS:
                raise ValueError(f"over {MAX_SCHEMA_DEFINITION_CHARS} characters")
            chunks.append(chunk)
    except (ValueError, TypeError, RecursionError) as e:
        logger.warning("Not storing schemaDefinition of %r: %s", context, e)
        return None
    return "".join(chunks)


def _input_params(
    parameters: List[Dict], operation: Dict, sw_dict: Dict, max_depth: int
) -> List[ApiParam]:
    params: List[ApiParam] = []
    body_schemas: List[Any] = [
        _json_schema(_resolve_ref(operation.get("requestBody"), sw_dict))
    ]
    for param in parameters:
        if param.get("in") == "body":
            body_schemas.append(param.get("schema"))
            continue
        schema = param.get("schema")
        if isinstance(schema, dict) and "$ref" in schema:
            schema = _resolve_ref(schema, sw_dict)
        params.append(
            ApiParam(
                name=param["name"],
                # Swagger v2 puts "type" on the parameter itself.
                data_type=_type_hint(schema or param),
                required=param.get("required") is True,
                description=_text(param.get("description")),
            )
        )
    for schema in body_schemas:
        params.extend(_schema_params(schema, sw_dict, max_depth))

    # A name can be both a path parameter and a body property; field paths must
    # be unique within the signature, so the parameter wins.
    return list({p.name: p for p in reversed(params)}.values())[::-1]


def _success_response(responses: Dict, sw_dict: Dict) -> Any:
    for code in sorted(responses, key=str):
        if str(code).startswith("2"):
            return _resolve_ref(responses[code], sw_dict)
    return None


def get_api_operations(
    sw_dict: Dict,
    service_id: str,
    platform: str,
    skipped: Optional[Counter[SpecFragment]] = None,
    max_depth: int = 10,
) -> Iterable[ApiOperation]:
    """Yield one `api` per path + method.

    Unlike `openapi_parser.get_endpoints`, methods sharing a path are kept apart
    and operations without a 200 response (201, 204, ...) are included. Malformed
    fragments are skipped and counted in `skipped`.
    """
    check_sw_version(sw_dict)

    for path, path_item in sorted(sw_dict["paths"].items()):
        path_item = _resolve_ref(path_item, sw_dict)
        if not _is_object(path_item, SpecFragment.PATH_ITEM, path, skipped):
            continue
        for method in HTTP_METHODS:
            if method not in path_item:
                continue
            operation = path_item[method]
            context = f"{method} {path}"
            if not _is_object(operation, SpecFragment.METHOD_SPEC, context, skipped):
                continue
            responses = operation.get("responses", {})
            if not _is_object(responses, SpecFragment.RESPONSES, context, skipped):
                responses = {}
            tags = operation.get("tags") or []
            if not isinstance(tags, list) or not all(isinstance(t, str) for t in tags):
                _record_skipped(skipped, SpecFragment.TAGS)
                logger.warning("Skipping malformed 'tags' on %r", context)
                tags = []

            parameters = _declared_parameters(path_item, operation, sw_dict)
            yield ApiOperation(
                id=Api.rest_id(service_id, method, path),
                name=f"{method.upper()} {path}",
                subtypes=[API_SUBTYPE_REST_ENDPOINT],
                description=_text(
                    operation.get("description"), operation.get("summary")
                ),
                parameters=_input_params(parameters, operation, sw_dict, max_depth),
                returns=_schema_params(
                    _json_schema(_success_response(responses, sw_dict)),
                    sw_dict,
                    max_depth,
                ),
                schema_definition=_schema_definition(
                    parameters, operation, responses, sw_dict, context
                ),
                platform=platform,
                method=method,
                path=path,
                tags=tags,
            )
