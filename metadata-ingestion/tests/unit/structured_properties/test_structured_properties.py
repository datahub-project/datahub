import json
from unittest.mock import Mock

import pydantic
import pytest
import yaml

from datahub.api.entities.structuredproperties.structuredproperties import (
    AllowedValue,
    StructuredProperties,
    StructuredPropertySettings,
    TypeQualifierAllowedTypes,
)
from datahub.configuration.common import OperationalError
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    GenericAspectClass,
    PropertyValueClass,
    StructuredPropertyDefinitionClass,
    StructuredPropertySettingsClass,
)
from datahub.specific.structured_property import StructuredPropertyPatchBuilder


@pytest.fixture
def sample_yaml_content():
    return """
- id: test_property
  type: string
  description: Test description
  display_name: Test Property
  entity_types:
    - dataset
  cardinality: SINGLE
  allowed_values:
    - value: test_value
      description: Test value description
- id: test_property_int
  type: number
  description: Test description int
  display_name: Test Property int
  entity_types:
    - dataset
  cardinality: SINGLE
  allowed_values:
    - value: 1
      description: Test value description
- id: test_property_float
  type: number
  description: Test description float
  display_name: Test Property float
  entity_types:
    - dataset
  cardinality: SINGLE
  allowed_values:
    - value: 2.1
      description: Test value description

"""


@pytest.fixture
def sample_yaml_file(tmp_path, sample_yaml_content):
    yaml_file = tmp_path / "test_properties.yaml"
    yaml_file.write_text(sample_yaml_content)
    return str(yaml_file)


@pytest.fixture
def mock_graph():
    return Mock(spec=DataHubGraph)


def _aspects_by_class(*aspects):
    """A get_aspect side_effect that returns the given aspect of the requested class."""
    by_class = {type(aspect): aspect for aspect in aspects}
    return lambda urn, aspect_type: by_class.get(aspect_type)


def _emitted_settings(graph: Mock) -> StructuredPropertySettingsClass:
    emitted = [
        call.args[0].aspect
        for call in graph.emit_mcp.call_args_list
        if isinstance(call.args[0].aspect, StructuredPropertySettingsClass)
    ]
    assert len(emitted) == 1
    return emitted[0]


def test_structured_properties_basic_creation():
    props = StructuredProperties(
        id="test_prop", type="string", description="Test description"
    )
    assert props.id == "test_prop"
    assert props.type == "urn:li:dataType:datahub.string"
    assert props.description == "Test description"
    assert props.urn == "urn:li:structuredProperty:test_prop"


def test_structured_properties_validate_type():
    # Test valid types
    props = StructuredProperties(id="test", type="string")
    assert props.type == "urn:li:dataType:datahub.string"

    # Test invalid type
    with pytest.raises(ValueError, match="Type .* is not allowed"):
        StructuredProperties(id="test", type="invalid_type")


def test_structured_properties_validate_entity_types():
    # Test valid entity type
    props = StructuredProperties(id="test", type="string", entity_types=["dataset"])
    assert props.entity_types
    assert "urn:li:entityType:datahub.dataset" in props.entity_types

    # Test invalid entity type
    with pytest.raises(ValueError, match="not a valid entity type"):
        StructuredProperties(id="test", type="string", entity_types=["invalid_entity"])


def test_structured_properties_from_yaml(sample_yaml_file):
    props = StructuredProperties.from_yaml(sample_yaml_file)
    assert len(props) == 3
    assert props[0].id == "test_property"
    assert props[0].type == "urn:li:dataType:datahub.string"
    assert props[0].description == "Test description"
    assert props[0].display_name
    assert props[0].display_name == "Test Property"
    assert props[0].allowed_values
    assert len(props[0].allowed_values) == 1
    assert props[0].allowed_values[0].value == "test_value"

    assert props[1].id == "test_property_int"
    assert props[1].type == "urn:li:dataType:datahub.number"
    assert props[1].description == "Test description int"
    assert props[1].display_name
    assert props[1].display_name == "Test Property int"
    assert props[1].allowed_values
    assert len(props[1].allowed_values) == 1
    assert props[1].allowed_values[0].value == 1

    assert props[2].id == "test_property_float"
    assert props[2].type == "urn:li:dataType:datahub.number"
    assert props[2].description == "Test description float"
    assert props[2].display_name
    assert props[2].display_name == "Test Property float"
    assert props[2].allowed_values
    assert len(props[2].allowed_values) == 1
    assert props[2].allowed_values[0].value == 2.1


def test_structured_properties_generate_mcps():
    props = StructuredProperties(
        id="test_prop",
        type="string",
        description="Test description",
        display_name="Test Property",
        entity_types=["dataset"],
        allowed_values=[
            AllowedValue(value="test_value", description="Test value description")
        ],
    )

    mcps = props.generate_mcps()
    assert len(mcps) == 1
    mcp = mcps[0]

    assert mcp.entityUrn == "urn:li:structuredProperty:test_prop"
    assert isinstance(mcp.aspect, StructuredPropertyDefinitionClass)
    assert mcp.aspect.valueType == "urn:li:dataType:datahub.string"
    assert mcp.aspect.description == "Test description"
    assert mcp.aspect.allowedValues
    assert len(mcp.aspect.allowedValues) == 1
    assert mcp.aspect.allowedValues[0].value == "test_value"


def test_structured_properties_from_datahub(mock_graph):
    mock_aspect = StructuredPropertyDefinitionClass(
        qualifiedName="test_prop",
        valueType="urn:li:dataType:datahub.string",
        displayName="Test Property",
        description="Test description",
        entityTypes=["urn:li:entityType:datahub.dataset"],
        cardinality="SINGLE",
        allowedValues=[
            PropertyValueClass(value="test_value", description="Test description")
        ],
    )

    mock_graph.get_aspect.side_effect = _aspects_by_class(mock_aspect)

    props = StructuredProperties.from_datahub(
        mock_graph, "urn:li:structuredProperty:test_prop"
    )

    assert props.qualified_name == "test_prop"
    assert props.type == "urn:li:dataType:datahub.string"
    assert props.display_name == "Test Property"
    assert props.allowed_values
    assert len(props.allowed_values) == 1
    assert props.allowed_values[0].value == "test_value"


def test_structured_properties_to_yaml(tmp_path):
    props = StructuredProperties(
        id="test_prop",
        type="string",
        description="Test description",
        allowed_values=[
            AllowedValue(value="test_value", description="Test value description")
        ],
    )

    yaml_file = tmp_path / "output.yaml"
    props.to_yaml(yaml_file)

    # Verify the yaml file was created and contains expected content
    assert yaml_file.exists()
    with open(yaml_file) as f:
        content = yaml.safe_load(f)
        assert content["id"] == "test_prop"
        assert content["type"] == "urn:li:dataType:datahub.string"
        assert content["description"] == "Test description"


@pytest.mark.parametrize(
    "input_type,expected_type",
    [
        ("string", "urn:li:dataType:datahub.string"),
        ("STRING", "urn:li:dataType:datahub.string"),
        ("number", "urn:li:dataType:datahub.number"),
        ("date", "urn:li:dataType:datahub.date"),
    ],
)
def test_structured_properties_type_normalization(input_type, expected_type):
    props = StructuredProperties(id="test_prop", type=input_type)
    assert props.type == expected_type


def test_structured_properties_type_qualifier():
    props = StructuredProperties(
        id="test_prop",
        type="urn",
        type_qualifier=TypeQualifierAllowedTypes(allowed_types=["dataset"]),
    )

    mcps = props.generate_mcps()
    assert mcps[0].aspect
    assert mcps[0].aspect.typeQualifier["allowedTypes"] == [  # type: ignore
        "urn:li:entityType:datahub.dataset"
    ]


def test_structured_properties_list(mock_graph):
    mock_graph.get_urns_by_filter.return_value = [
        "urn:li:structuredProperty:prop1",
        "urn:li:structuredProperty:prop2",
    ]

    mock_aspect = StructuredPropertyDefinitionClass(
        qualifiedName="test_prop",
        valueType="urn:li:dataType:string",
        entityTypes=["urn:li:entityType:datahub.dataset"],
    )
    mock_graph.get_aspect.side_effect = _aspects_by_class(mock_aspect)

    props = list(StructuredProperties.list(mock_graph))

    # Verify get_urns_by_filter was called with correct arguments
    mock_graph.get_urns_by_filter.assert_called_once_with(
        entity_types=["structuredProperty"]
    )

    assert len(props) == 2
    assert all(isinstance(prop, StructuredProperties) for prop in props)


def test_structured_property_settings_valid():
    settings = StructuredPropertySettings(
        is_hidden=True,
        show_as_asset_badge=False,
        show_in_asset_summary=False,
        show_in_columns_table=False,
        show_in_search_filters=False,
    )
    props = StructuredProperties(
        id="test_prop_settings",
        type="string",
        structured_property_settings=settings,
    )
    assert props.structured_property_settings is not None
    assert props.structured_property_settings.is_hidden is True
    assert props.structured_property_settings.show_as_asset_badge is False
    assert props.structured_property_settings.show_in_asset_summary is False
    assert props.structured_property_settings.show_in_columns_table is False
    assert props.structured_property_settings.show_in_search_filters is False


def test_structured_property_settings_generate_mcps():
    settings = StructuredPropertySettings(
        is_hidden=False,
        show_as_asset_badge=True,
        show_in_asset_summary=False,
        show_in_columns_table=False,
        show_in_search_filters=False,
    )
    props = StructuredProperties(
        id="test_prop_settings_mcp",
        type="string",
        structured_property_settings=settings,
    )
    mcps = props.generate_mcps()
    assert len(mcps) == 2  # One for definition, one for settings
    aspect = mcps[1].aspect
    assert aspect is not None
    assert getattr(aspect, "isHidden", None) is False
    assert getattr(aspect, "showAsAssetBadge", None) is True
    assert getattr(aspect, "showInAssetSummary", None) is False
    assert getattr(aspect, "showInColumnsTable", None) is False
    assert getattr(aspect, "showInSearchFilters", None) is False


def test_structured_properties_version_in_generate_mcps():
    """Test that version is correctly included when generating MCPs."""
    props = StructuredProperties(
        id="test_prop_versioned",
        type="string",
        description="A versioned property",
        version="v1",
        entity_types=["dataset"],
    )

    mcps = props.generate_mcps()
    assert len(mcps) == 1
    mcp = mcps[0]

    assert mcp.entityUrn == "urn:li:structuredProperty:test_prop_versioned"
    assert isinstance(mcp.aspect, StructuredPropertyDefinitionClass)
    assert mcp.aspect.version == "v1"


def test_structured_properties_version_none_in_generate_mcps():
    """Test that version is None when not specified."""
    props = StructuredProperties(
        id="test_prop_no_version",
        type="string",
        description="A property without version",
        entity_types=["dataset"],
    )

    mcps = props.generate_mcps()
    assert len(mcps) == 1
    mcp = mcps[0]

    assert mcp.aspect is not None
    assert isinstance(mcp.aspect, StructuredPropertyDefinitionClass)
    assert mcp.aspect.version is None


def test_structured_properties_version_from_datahub(mock_graph):
    """Test that version is correctly retrieved from DataHub."""
    mock_aspect = StructuredPropertyDefinitionClass(
        qualifiedName="test_prop_versioned",
        valueType="urn:li:dataType:datahub.string",
        displayName="Test Property",
        description="Test description",
        entityTypes=["urn:li:entityType:datahub.dataset"],
        cardinality="SINGLE",
        version="v2",
    )

    mock_graph.get_aspect.side_effect = _aspects_by_class(mock_aspect)

    props = StructuredProperties.from_datahub(
        mock_graph, "urn:li:structuredProperty:test_prop_versioned"
    )

    assert props.version == "v2"
    assert props.qualified_name == "test_prop_versioned"


def test_structured_properties_version_from_yaml(tmp_path):
    """Test that version is correctly parsed from YAML as a string."""
    yaml_content = """
- id: versioned_property
  type: string
  description: A versioned property
  display_name: Versioned Property
  entity_types:
    - dataset
  version: v1
"""
    yaml_file = tmp_path / "versioned_properties.yaml"
    yaml_file.write_text(yaml_content)

    props = StructuredProperties.from_yaml(str(yaml_file))
    assert len(props) == 1
    assert props[0].id == "versioned_property"
    assert props[0].version == "v1"

    # Verify the version is included in MCPs
    mcps = props[0].generate_mcps()
    assert mcps[0].aspect is not None
    assert isinstance(mcps[0].aspect, StructuredPropertyDefinitionClass)
    assert mcps[0].aspect.version == "v1"


def test_structured_properties_version_as_integer_from_yaml(tmp_path):
    """Test that version is correctly coerced from integer to string when parsed from YAML."""
    # When YAML parses a number without quotes, it becomes an int
    yaml_content = """
- id: versioned_property_int
  type: number
  description: A versioned property with integer version
  display_name: Versioned Property Int
  entity_types:
    - dataset
  version: 20240614080000
  cardinality: SINGLE
"""
    yaml_file = tmp_path / "versioned_properties_int.yaml"
    yaml_file.write_text(yaml_content)

    props = StructuredProperties.from_yaml(str(yaml_file))
    assert len(props) == 1
    assert props[0].id == "versioned_property_int"
    assert props[0].version == "20240614080000"
    assert isinstance(props[0].version, str)

    # Verify the version is included in MCPs
    mcps = props[0].generate_mcps()
    assert mcps[0].aspect is not None
    assert isinstance(mcps[0].aspect, StructuredPropertyDefinitionClass)
    assert mcps[0].aspect.version == "20240614080000"


def test_structured_properties_version_to_yaml(tmp_path):
    """Test that version is correctly written to YAML."""
    props = StructuredProperties(
        id="test_prop_versioned",
        type="string",
        description="Test description",
        version="v3",
    )

    yaml_file = tmp_path / "output_versioned.yaml"
    props.to_yaml(yaml_file)

    # Verify the yaml file was created and contains the version
    assert yaml_file.exists()
    with open(yaml_file) as f:
        content = yaml.safe_load(f)
        assert content["id"] == "test_prop_versioned"
        assert content["version"] == "v3"


def test_structured_property_patch_builder_set_version():
    """Test that StructuredPropertyPatchBuilder correctly sets version."""
    property_urn = "urn:li:structuredProperty:io.acryl.test.myProperty"

    patcher = StructuredPropertyPatchBuilder(property_urn).set_version("v1")

    mcps = patcher.build()
    assert len(mcps) == 1
    mcp = mcps[0]

    assert mcp.entityUrn == property_urn
    assert mcp.entityType == "structuredProperty"
    assert mcp.changeType == "PATCH"
    assert mcp.aspectName == "propertyDefinition"
    assert mcp.aspect is not None
    assert isinstance(mcp.aspect, GenericAspectClass)

    # Parse the patch operations and verify version is set
    patch_ops = json.loads(mcp.aspect.value)
    assert len(patch_ops) == 1
    assert patch_ops[0]["op"] == "add"
    assert patch_ops[0]["path"] == "/version"
    assert patch_ops[0]["value"] == "v1"


def test_structured_property_patch_builder_set_version_none():
    """Test that StructuredPropertyPatchBuilder does not add version when None."""
    property_urn = "urn:li:structuredProperty:io.acryl.test.myProperty"

    patcher = StructuredPropertyPatchBuilder(property_urn).set_version(None)

    mcps = patcher.build()
    # Should produce no MCPs since no patches were added
    assert len(mcps) == 0


def test_structured_property_patch_builder_combined_operations():
    """Test that StructuredPropertyPatchBuilder handles version with other fields."""
    property_urn = "urn:li:structuredProperty:io.acryl.test.myProperty"

    patcher = (
        StructuredPropertyPatchBuilder(property_urn)
        .set_display_name("My Test Property")
        .set_description("A test property description")
        .set_version("v2")
        .set_immutable(True)
    )

    mcps = patcher.build()
    assert len(mcps) == 1
    mcp = mcps[0]

    # Parse the patch operations
    assert mcp.aspect is not None
    assert isinstance(mcp.aspect, GenericAspectClass)
    patch_ops = json.loads(mcp.aspect.value)
    assert len(patch_ops) == 4

    # Verify all operations are present
    paths = [op["path"] for op in patch_ops]
    assert "/displayName" in paths
    assert "/description" in paths
    assert "/version" in paths
    assert "/immutable" in paths

    # Verify version value
    version_op = next(op for op in patch_ops if op["path"] == "/version")
    assert version_op["value"] == "v2"


@pytest.mark.parametrize(
    "relationship_type",
    ["reportsTo", "urn:li:relationshipType:reportsTo"],
)
def test_relationship_settings_in_generate_mcps(relationship_type):
    props = StructuredProperties.model_validate(
        {
            "id": "manager",
            "type": "urn",
            "entity_types": ["corpuser"],
            "structured_property_settings": {
                "is_relationship": True,
                "relationship_type": relationship_type,
            },
        }
    )

    settings_aspect = props.generate_mcps()[1].aspect
    assert isinstance(settings_aspect, StructuredPropertySettingsClass)
    assert settings_aspect.isRelationship is True
    assert settings_aspect.relationshipType == "urn:li:relationshipType:reportsTo"


def test_relationship_settings_default_to_not_a_relationship():
    props = StructuredProperties(
        id="plain",
        type="string",
        structured_property_settings=StructuredPropertySettings(is_hidden=True),
    )

    settings_aspect = props.generate_mcps()[1].aspect
    assert isinstance(settings_aspect, StructuredPropertySettingsClass)
    assert settings_aspect.isRelationship is False
    assert settings_aspect.relationshipType is None


@pytest.mark.parametrize(
    "settings",
    [
        {"is_relationship": True},
        {"relationship_type": "reportsTo"},
        {"is_relationship": False, "relationship_type": "reportsTo"},
        {"is_relationship": True, "relationship_type": "urn:li:corpuser:reportsTo"},
    ],
)
def test_relationship_settings_validation(settings):
    with pytest.raises(pydantic.ValidationError):
        StructuredPropertySettings.model_validate(settings)


def test_upsert_without_relationship_fields_sends_not_a_relationship(
    tmp_path, mock_graph
):
    """upsert sends exactly what the YAML says: without relationship fields the
    settings say isRelationship=false, and nothing is read from the server."""
    yaml_file = tmp_path / "properties.yaml"
    yaml_file.write_text(
        """
- id: manager
  type: urn
  entity_types:
    - corpuser
  structured_property_settings:
    show_in_asset_summary: true
"""
    )

    StructuredProperties.create(str(yaml_file), mock_graph)

    mock_graph.get_aspect.assert_not_called()
    emitted = _emitted_settings(mock_graph)
    assert emitted.isRelationship is False
    assert emitted.relationshipType is None
    assert emitted.showInAssetSummary is True


def test_upsert_immutable_relationship_error_gets_yaml_hint(tmp_path, mock_graph):
    yaml_file = tmp_path / "properties.yaml"
    yaml_file.write_text(
        """
- id: manager
  type: urn
  structured_property_settings:
    is_hidden: true
"""
    )
    server_message = (
        "structuredPropertySettings.isRelationship cannot be changed once set. "
        "Create a new structured property instead."
    )

    def emit(mcp):
        if isinstance(mcp.aspect, StructuredPropertySettingsClass):
            raise OperationalError(
                f"Unable to emit metadata to DataHub GMS: {server_message}",
                {"message": server_message},
            )

    mock_graph.emit_mcp.side_effect = emit

    with pytest.raises(OperationalError) as excinfo:
        StructuredProperties.create(str(yaml_file), mock_graph)

    assert server_message in excinfo.value.message
    assert "is_relationship" in excinfo.value.message
    assert "relationship_type" in excinfo.value.message
    assert excinfo.value.info == {"message": server_message}


def test_upsert_other_errors_are_unchanged(tmp_path, mock_graph):
    yaml_file = tmp_path / "properties.yaml"
    yaml_file.write_text("- id: plain\n  type: string\n")
    error = OperationalError("Unable to emit metadata to DataHub GMS", {})
    mock_graph.emit_mcp.side_effect = error

    with pytest.raises(OperationalError) as excinfo:
        StructuredProperties.create(str(yaml_file), mock_graph)

    assert excinfo.value is error


def test_upsert_relationship_settings_from_yaml(tmp_path, mock_graph):
    yaml_file = tmp_path / "properties.yaml"
    yaml_file.write_text(
        """
- id: manager
  type: urn
  entity_types:
    - corpuser
  structured_property_settings:
    is_relationship: true
    relationship_type: reportsTo
"""
    )

    StructuredProperties.create(str(yaml_file), mock_graph)

    mock_graph.get_aspect.assert_not_called()
    emitted = _emitted_settings(mock_graph)
    assert emitted.isRelationship is True
    assert emitted.relationshipType == "urn:li:relationshipType:reportsTo"


def test_relationship_settings_round_trip_through_datahub(tmp_path, mock_graph):
    mock_graph.get_aspect.side_effect = _aspects_by_class(
        StructuredPropertyDefinitionClass(
            qualifiedName="manager",
            valueType="urn:li:dataType:datahub.urn",
            entityTypes=["urn:li:entityType:datahub.corpuser"],
        ),
        StructuredPropertySettingsClass(
            isRelationship=True,
            relationshipType="urn:li:relationshipType:reportsTo",
            showInAssetSummary=True,
            hideInAssetSummaryWhenEmpty=True,
            showInSearchFilters=True,
        ),
    )

    props = StructuredProperties.from_datahub(
        mock_graph, "urn:li:structuredProperty:manager"
    )
    yaml_file = tmp_path / "manager.yaml"
    props.to_yaml(yaml_file)
    with open(yaml_file) as f:
        reloaded = StructuredProperties.model_validate(yaml.safe_load(f))

    settings_aspect = reloaded.generate_mcps()[1].aspect
    assert isinstance(settings_aspect, StructuredPropertySettingsClass)
    assert settings_aspect.isRelationship is True
    assert settings_aspect.relationshipType == "urn:li:relationshipType:reportsTo"
    assert settings_aspect.showInAssetSummary is True
    assert settings_aspect.hideInAssetSummaryWhenEmpty is True
    assert settings_aspect.showInSearchFilters is True
    assert settings_aspect.isHidden is False


def test_from_datahub_relationship_without_type(mock_graph):
    """Settings stored without a relationshipType still export, without the
    relationship fields, instead of failing get/list."""
    mock_graph.get_aspect.side_effect = _aspects_by_class(
        StructuredPropertyDefinitionClass(
            qualifiedName="legacy",
            valueType="urn:li:dataType:datahub.urn",
            entityTypes=["urn:li:entityType:datahub.corpuser"],
        ),
        StructuredPropertySettingsClass(isRelationship=True, isHidden=True),
    )

    props = StructuredProperties.from_datahub(
        mock_graph, "urn:li:structuredProperty:legacy"
    )

    assert props.structured_property_settings is not None
    assert props.structured_property_settings.is_hidden is True
    assert props.structured_property_settings.is_relationship is None


def test_from_datahub_without_settings(mock_graph):
    mock_graph.get_aspect.side_effect = _aspects_by_class(
        StructuredPropertyDefinitionClass(
            qualifiedName="plain",
            valueType="urn:li:dataType:datahub.string",
            entityTypes=["urn:li:entityType:datahub.dataset"],
        )
    )

    props = StructuredProperties.from_datahub(
        mock_graph, "urn:li:structuredProperty:plain"
    )

    assert props.structured_property_settings is None
