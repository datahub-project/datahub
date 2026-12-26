import copy
import datetime
import json
from typing import Any, Dict, List, Optional, Type, TypeVar
from unittest.mock import patch

import pytest
import yaml
from pydantic import ValidationError

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.openapi import OpenApiConfig, OpenApiSource
from datahub.metadata.schema_classes import (
    ApiPropertiesClass,
    ApiSignatureClass,
    DatasetPropertiesClass,
    GlobalTagsClass,
    RestApiPropertiesClass,
    SchemaFieldClass,
    SubTypesClass,
    _Aspect,
)

T = TypeVar("T", bound=_Aspect)

ORDER: Dict[str, Any] = {
    "type": "object",
    "required": ["id"],
    "properties": {
        "id": {"type": "string", "description": "Order id"},
        "lines": {"type": "array", "items": {"type": "object"}},
        "note": {"type": ["string", "null"]},
    },
}
SPEC: Dict[str, Any] = {
    "openapi": "3.1.0",
    "paths": {
        "/orders": {
            "post": {
                "summary": "Create an order",
                "tags": ["orders"],
                "requestBody": {"$ref": "#/components/requestBodies/Order"},
                "responses": {
                    "201": {
                        "content": {
                            "*/*": {"schema": {"$ref": "#/components/schemas/Order"}}
                        }
                    }
                },
            },
        },
        "/orders/{id}": {
            "parameters": [{"$ref": "#/components/parameters/OrderId"}],
            "get": {
                "description": "Read an order",
                "responses": {
                    "200": {
                        "content": {
                            "application/json;charset=utf-8": {
                                "schema": {"$ref": "#/components/schemas/Order"}
                            }
                        }
                    }
                },
            },
            "delete": {"responses": {"204": {"description": "Deleted"}}},
        },
    },
    "components": {
        "schemas": {"Order": ORDER},
        "parameters": {
            "OrderId": {
                "name": "id",
                "in": "path",
                "required": True,
                "schema": {"type": "integer"},
            }
        },
        "requestBodies": {
            "Order": {
                "content": {
                    "application/json": {
                        "schema": {"$ref": "#/components/schemas/Order"}
                    }
                }
            }
        },
    },
}


def _source(**config: Any) -> OpenApiSource:
    return OpenApiSource.create(
        {
            "name": "order service",
            "url": "https://example.com",
            "swagger_file": "openapi.json",
            "endpoint_entity_type": "api",
            **config,
        },
        PipelineContext(run_id="test"),
    )


def _run(source: OpenApiSource, spec: Any) -> List[MetadataChangeProposalWrapper]:
    with patch.object(OpenApiConfig, "get_swagger", return_value=spec):
        workunits = list(source.get_workunits_internal())
    mcps = [wu.metadata for wu in workunits]
    assert all(isinstance(m, MetadataChangeProposalWrapper) for m in mcps)
    return mcps  # type: ignore[return-value]


def _aspects(
    mcps: List[MetadataChangeProposalWrapper], aspect_type: Type[T]
) -> Dict[str, T]:
    return {
        str(m.entityUrn): m.aspect for m in mcps if isinstance(m.aspect, aspect_type)
    }


def _fields(fields: Optional[List[SchemaFieldClass]]) -> Dict[str, Any]:
    return {f.fieldPath: (f.nativeDataType, f.nullable) for f in fields or []}


CREATE = "urn:li:api:order_service/POST/orders"
READ = "urn:li:api:order_service/GET/orders/{id}"
DELETE = "urn:li:api:order_service/DELETE/orders/{id}"


def test_emits_one_api_per_path_and_method() -> None:
    mcps = _run(_source(), SPEC)

    assert {
        urn: (rest.method, rest.path)
        for urn, rest in _aspects(mcps, RestApiPropertiesClass).items()
    } == {
        CREATE: ("POST", "/orders"),
        READ: ("GET", "/orders/{id}"),
        DELETE: ("DELETE", "/orders/{id}"),
    }
    assert _aspects(mcps, SubTypesClass)[READ].typeNames == ["REST_ENDPOINT"]
    properties = _aspects(mcps, ApiPropertiesClass)
    assert properties[CREATE].description == "Create an order"
    assert properties[READ].name == "GET /orders/{id}"
    tags = _aspects(mcps, GlobalTagsClass)
    assert [t.tag for t in tags[CREATE].tags] == ["urn:li:tag:orders"]
    assert not _aspects(mcps, DatasetPropertiesClass)


def test_signature_resolves_refs_and_content_types() -> None:
    signatures = _aspects(_run(_source(), SPEC), ApiSignatureClass)
    order = {
        "id": ("string", False),
        "lines": ("array<object>", True),
        "note": ("string", True),
    }

    assert _fields(signatures[CREATE].inputFields) == order
    assert _fields(signatures[CREATE].outputFields) == order
    assert _fields(signatures[READ].inputFields) == {"id": ("integer", False)}
    assert _fields(signatures[READ].outputFields) == order
    assert _fields(signatures[DELETE].inputFields) == {"id": ("integer", False)}
    assert signatures[DELETE].outputFields == []


def _definition(spec: Dict[str, Any], urn: str) -> Dict[str, Any]:
    definition = _aspects(_run(_source(), spec), ApiSignatureClass)[
        urn
    ].schemaDefinition
    assert definition is not None
    return json.loads(definition)


def test_schema_definition_is_a_self_contained_fragment() -> None:
    definition = _definition(SPEC, CREATE)

    assert definition == {
        "operation": {
            "requestBody": {"$ref": "#/components/requestBodies/Order"},
            "responses": SPEC["paths"]["/orders"]["post"]["responses"],
        },
        "components": {
            "schemas": {"Order": ORDER},
            "requestBodies": SPEC["components"]["requestBodies"],
        },
    }
    assert _definition(SPEC, READ)["operation"]["parameters"] == [
        SPEC["components"]["parameters"]["OrderId"]
    ]


def test_schema_definition_keeps_what_fields_cannot_express() -> None:
    node = {
        "type": "object",
        "properties": {
            "children": {
                "type": "array",
                "items": {"$ref": "#/components/schemas/Node"},
            },
            "kind": {"$ref": "#/components/schemas/Node/$defs/a~1b"},
            "gone": {"$ref": "#/components/schemas/Missing"},
        },
        "$defs": {"a/b": {"enum": ["x"], "example": datetime.date(2024, 1, 2)}},
    }
    response = {
        "oneOf": [{"$ref": "#/components/schemas/Node"}, {"type": "string"}],
    }
    spec = {
        "openapi": "3.1.0",
        "paths": {
            "/orders": {
                "post": {
                    "responses": {
                        200: {"content": {"application/json": {"schema": response}}}
                    }
                }
            }
        },
        "components": {"schemas": {"Node": node, "Unused": {"type": "string"}}},
    }
    original = copy.deepcopy(spec)
    definition = _definition(spec, CREATE)

    media = definition["operation"]["responses"]["200"]["content"]["application/json"]
    assert media["schema"] == response
    assert list(definition["components"]["schemas"]) == ["Node"]
    assert definition["components"]["schemas"]["Node"]["$defs"]["a/b"] == {
        "enum": ["x"],
        "example": "2024-01-02",
    }
    assert spec == original


def test_schema_definition_keeps_swagger_v2_shared_responses_apart() -> None:
    responses = {
        "200": {"description": "ok"},
        "404": {"$ref": "#/responses/NotFound"},
    }
    spec = {
        "swagger": "2.0",
        "paths": {"/orders": {"post": {"responses": responses}}},
        "responses": {"NotFound": {"description": "Not found"}},
    }

    assert _definition(spec, CREATE) == {
        "operation": {"responses": responses},
        "responses": {"NotFound": {"description": "Not found"}},
    }


@pytest.mark.parametrize(
    "example",
    [
        pytest.param("&a {self: *a}", id="cycle"),
        pytest.param(
            "{a0: &a0 [x, x, x, x, x, x, x, x, x, x], "
            + ", ".join(
                f"a{i}: &a{i} [{', '.join([f'*a{i - 1}'] * 10)}]" for i in range(1, 12)
            )
            + "}",
            id="exponential aliases",
        ),
    ],
)
def test_yaml_aliases_do_not_hang_schema_definition(example: str) -> None:
    spec = yaml.safe_load(
        f"""
openapi: 3.0.0
paths:
  /orders:
    post:
      responses:
        "400": {{description: bad, content: {{application/json: {{example: {example}}}}}}}
    get:
      responses:
        "200": {{description: ok}}
"""
    )
    signatures = _aspects(_run(_source(), spec), ApiSignatureClass)

    assert signatures[CREATE].schemaDefinition is None
    assert signatures["urn:li:api:order_service/GET/orders"].schemaDefinition


def test_path_parameter_wins_over_body_property_of_the_same_name() -> None:
    spec = {
        **SPEC,
        "paths": {
            "/orders/{id}": {
                "parameters": [{"$ref": "#/components/parameters/OrderId"}],
                "put": {
                    "requestBody": {"$ref": "#/components/requestBodies/Order"},
                    "responses": {"200": {"description": "ok"}},
                },
            }
        },
    }
    (signature,) = _aspects(_run(_source(), spec), ApiSignatureClass).values()

    assert [f.fieldPath for f in signature.inputFields or []] == ["id", "lines", "note"]
    assert _fields(signature.inputFields)["id"] == ("integer", False)


def test_swagger_v2_parameters_and_response() -> None:
    spec = {
        "swagger": "2.0",
        "definitions": {"Order": ORDER},
        "paths": {
            "/orders": {
                "post": {
                    "parameters": [
                        {"name": "dry_run", "in": "query", "type": "boolean"},
                        {
                            "name": "body",
                            "in": "body",
                            "schema": {"$ref": "#/definitions/Order"},
                        },
                    ],
                    "responses": {200: {"schema": {"$ref": "#/definitions/Order"}}},
                }
            }
        },
    }
    signature = _aspects(_run(_source(), spec), ApiSignatureClass)[CREATE]

    assert list(_fields(signature.inputFields)) == ["dry_run", "id", "lines", "note"]
    assert _fields(signature.inputFields)["dry_run"] == ("boolean", True)
    assert list(_fields(signature.outputFields)) == ["id", "lines", "note"]


def test_ignore_endpoints() -> None:
    mcps = _run(_source(ignore_endpoints=["/orders/{id}"]), SPEC)
    assert set(_aspects(mcps, ApiPropertiesClass)) == {CREATE}


def test_malformed_fragments_are_reported_and_do_not_stop_other_operations() -> None:
    source = _source()
    spec = {
        **SPEC,
        "paths": {
            **SPEC["paths"],
            "/broken": None,
            "/bad-method": {"get": "oops"},
            "/bad-tags": {"get": {"tags": "x", "responses": {}}},
            "/cycle": {"get": {"parameters": [{"$ref": "#/components/parameters/A"}]}},
        },
        "components": {
            **SPEC["components"],
            "parameters": {
                **SPEC["components"]["parameters"],
                "A": {"$ref": "#/components/parameters/A"},
            },
        },
    }
    urns = set(_aspects(_run(source, spec), ApiPropertiesClass))

    assert urns == {
        CREATE,
        READ,
        DELETE,
        "urn:li:api:order_service/GET/bad-tags",
        "urn:li:api:order_service/GET/cycle",
    }
    assert dict(source.report.malformed_spec_fragments_by_kind) == {
        "path item": 1,
        "method spec": 1,
        "tags": 1,
    }
    assert [w.title for w in source.report.warnings] == [
        "Malformed OpenAPI Spec Fragments Skipped"
    ]


def test_spec_without_paths_is_a_failure() -> None:
    source = _source()
    assert _run(source, {"openapi": "3.0.0"}) == []
    assert [f.title for f in source.report.failures] == ["Failed to Fetch OpenAPI Spec"]


def test_default_still_emits_datasets() -> None:
    mcps = _run(_source(endpoint_entity_type="dataset"), SPEC)
    assert _aspects(mcps, DatasetPropertiesClass)
    assert not _aspects(mcps, ApiPropertiesClass)
    assert OpenApiConfig.model_fields["endpoint_entity_type"].default == "dataset"


def test_rejects_unknown_entity_type() -> None:
    with pytest.raises(ValidationError):
        _source(endpoint_entity_type="service")
