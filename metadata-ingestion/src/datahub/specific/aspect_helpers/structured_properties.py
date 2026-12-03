import warnings
from typing import List, Optional, Union

from typing_extensions import Self

from datahub.emitter.mcp_patch_builder import (
    UNIT_SEPARATOR,
    MetadataPatchProposal,
)
from datahub.errors import DataHubDeprecationWarning
from datahub.metadata.schema_classes import (
    StructuredPropertiesClass,
    StructuredPropertyValueAssignmentClass,
)
from datahub.metadata.urns import Urn
from datahub.utilities.urns.structured_properties_urn import (
    make_structured_property_urn,
)

# The server keeps at most one entry per property (StructuredPropertiesValidator), so sets and
# whole-property removes are keyed on the property urn alone: a set replaces the existing entry
# whoever wrote it, instead of appending a second entry that the server rejects.
_PROPERTIES_APK = {"properties": ["propertyUrn"]}
# Only a source-scoped remove needs the attribution source in the key, to match the entry only
# when that source wrote it.
_PROPERTIES_SOURCE_KEY_FIELDS = ["propertyUrn", f"attribution{UNIT_SEPARATOR}source"]


def _warn_attribution_source_ignored() -> None:
    warnings.warn(
        "attribution_source is deprecated and ignored: it is not recorded on the stored value."
        " To record an attribution, pass it on the assignment to set_structured_property_manual.",
        DataHubDeprecationWarning,
        # Point at the caller of set_/add_structured_property, not at this module.
        stacklevel=3,
    )


class HasStructuredPropertiesPatch(MetadataPatchProposal):
    def set_structured_property(
        self,
        key: str,
        value: Union[str, float, List[Union[str, float]]],
        attribution_source: Optional[Union[str, Urn]] = None,
    ) -> Self:
        """Add or update a structured property.

        Replaces any existing value of the property, including one set by another source or in
        the UI.

        Args:
            key: the name of the property (either bare or urn form)
            value: the value of the property (for multi-valued properties, this can be a list)
            attribution_source: Deprecated and ignored; passing it emits a
                ``DataHubDeprecationWarning``. To record an attribution, pass it on the
                assignment to ``set_structured_property_manual``.

        Returns:
            The patch builder instance.
        """
        if attribution_source is not None:
            _warn_attribution_source_ignored()
        property_urn = make_structured_property_urn(key)
        self._add_patch(
            StructuredPropertiesClass.ASPECT_NAME,
            "add",
            path=("properties", property_urn),
            value=StructuredPropertyValueAssignmentClass(
                propertyUrn=property_urn,
                values=value if isinstance(value, list) else [value],
            ),
            array_primary_keys=_PROPERTIES_APK,
        )
        return self

    def remove_structured_property(
        self,
        key: str,
        attribution_source: Optional[Union[str, Urn]] = None,
    ) -> Self:
        """Remove a structured property.

        Args:
            key: the name of the property (either bare or urn form)
            attribution_source: When set, the entry is removed only if that source wrote it.
                When omitted, the property is removed whoever wrote it.

        A source-scoped remove is keyed differently from the other operations, so it is sent
        as its own request, in call order with the requests around it.

        Returns:
            The patch builder instance.
        """
        property_urn = make_structured_property_urn(key)
        if attribution_source is None:
            self._add_patch(
                StructuredPropertiesClass.ASPECT_NAME,
                "remove",
                path=("properties", property_urn),
                value={},
                array_primary_keys=_PROPERTIES_APK,
            )
            return self
        self._add_patch(
            StructuredPropertiesClass.ASPECT_NAME,
            "remove",
            path=("properties", property_urn, str(attribution_source)),
            value={},
            array_primary_keys={"properties": _PROPERTIES_SOURCE_KEY_FIELDS},
        )
        return self

    def add_structured_property(
        self,
        key: str,
        value: Union[str, float, List[Union[str, float]]],
        attribution_source: Optional[Union[str, Urn]] = None,
    ) -> Self:
        """Add a structured property.

        Currently equivalent to set_structured_property: it replaces the property's values.
        To append values while keeping the existing ones, use
        ``DataHubGraph.add_structured_property_values``.

        Args:
            key: the name of the property (either bare or urn form)
            value: the value of the property (for multi-valued properties, pass a list; it replaces the existing values)
            attribution_source: Deprecated and ignored, as in ``set_structured_property``.

        Returns:
            The patch builder instance.
        """
        if attribution_source is not None:
            _warn_attribution_source_ignored()
        return self.set_structured_property(key, value)

    def set_structured_property_manual(
        self, property: StructuredPropertyValueAssignmentClass
    ) -> Self:
        """Add or update a structured property, using a StructuredPropertyValueAssignmentClass object.

        Replaces the property's existing entry, whoever wrote it, with ``property`` as given,
        including its attribution.
        """
        self._add_patch(
            StructuredPropertiesClass.ASPECT_NAME,
            "add",
            path=("properties", property.propertyUrn),
            value=property,
            array_primary_keys=_PROPERTIES_APK,
        )
        return self

    def add_structured_property_manual(
        self, property: StructuredPropertyValueAssignmentClass
    ) -> Self:
        """Add a structured property, using a StructuredPropertyValueAssignmentClass object.

        Currently equivalent to set_structured_property_manual: overwrites all values for the given property.
        """
        return self.set_structured_property_manual(property)
