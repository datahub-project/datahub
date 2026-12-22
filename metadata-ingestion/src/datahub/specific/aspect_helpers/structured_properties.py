import time
from typing import Dict, List, Optional, Union

from typing_extensions import Self

from datahub.emitter.mce_builder import SYSTEM_ACTOR
from datahub.emitter.mcp_patch_builder import (
    UNIT_SEPARATOR,
    MetadataPatchProposal,
)
from datahub.metadata.schema_classes import (
    MetadataAttributionClass,
    StructuredPropertiesClass,
    StructuredPropertyValueAssignmentClass,
)
from datahub.metadata.urns import Urn
from datahub.utilities.urns.structured_properties_urn import (
    make_structured_property_urn,
)

# Every set is keyed on the property urn alone, including one with an attribution source, which
# goes in the value: a server that keeps one entry per property rejects a second one.
_PROPERTIES_APK = {"properties": ["propertyUrn"]}
# A set with an attribution source sends no keys, so that it is a separate request from the
# operations without one. Servers key such a patch on the property urn too.
_SOURCE_SET_APK: Dict[str, List[str]] = {}
# A source-scoped remove keys on the source too, to match only what that source assigned.
_PROPERTIES_SOURCE_APK = {
    "properties": ["propertyUrn", f"attribution{UNIT_SEPARATOR}source"]
}


class HasStructuredPropertiesPatch(MetadataPatchProposal):
    def set_structured_property(
        self,
        key: str,
        value: Union[str, float, List[Union[str, float]]],
        attribution_source: Optional[Union[str, Urn]] = None,
    ) -> Self:
        """Add or update a structured property.

        Without ``attribution_source``, sets the property's values, replacing the values that
        apply now, including ones set by another source or in the UI.

        With ``attribution_source``, sets the values that source assigns. Values other sources
        assigned are kept. Whether this source's values apply depends on the property: a
        multi-valued property applies every source's values; a single-valued one applies the
        values set without a source, for example in the UI, before any source's. A source's
        values that do not apply are stored and apply once the values ahead of them are removed.
        Such a write is sent as its own request, in call order with the requests around it.
        A server without per-source values replaces the property's value instead.

        Args:
            key: the name of the property (either bare or urn form)
            value: the value of the property (for multi-valued properties, this can be a list)
            attribution_source: the source assigning the values, for example an action urn

        Returns:
            The patch builder instance.
        """
        property_urn = make_structured_property_urn(key)
        values = value if isinstance(value, list) else [value]
        if attribution_source is not None:
            return self.set_structured_property_manual(
                StructuredPropertyValueAssignmentClass(
                    propertyUrn=property_urn,
                    values=values,
                    attribution=MetadataAttributionClass(
                        source=str(attribution_source),
                        actor=SYSTEM_ACTOR,
                        time=int(time.time() * 1000),
                    ),
                )
            )
        self._add_patch(
            StructuredPropertiesClass.ASPECT_NAME,
            "add",
            path=("properties", property_urn),
            value=StructuredPropertyValueAssignmentClass(
                propertyUrn=property_urn,
                values=values,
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
            attribution_source: When set, removes only the values that source assigned; if they
                applied, values another source assigned apply instead. When omitted, removes
                the values that apply now, whoever set them.

        A source-scoped remove is keyed differently from the operations without a source, so
        it is sent as its own request, in call order with the requests around it.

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
            array_primary_keys=_PROPERTIES_SOURCE_APK,
        )
        return self

    def add_structured_property(
        self,
        key: str,
        value: Union[str, float, List[Union[str, float]]],
        attribution_source: Optional[Union[str, Urn]] = None,
    ) -> Self:
        """Add a structured property.

        Currently equivalent to set_structured_property: it replaces the values, the property's
        or, with ``attribution_source``, that source's. To append values while keeping the
        existing ones, use ``DataHubGraph.add_structured_property_values``.

        Args:
            key: the name of the property (either bare or urn form)
            value: the value of the property (for multi-valued properties, pass a list; it replaces the existing values)
            attribution_source: the source assigning the values, as in ``set_structured_property``.

        Returns:
            The patch builder instance.
        """
        return self.set_structured_property(key, value, attribution_source)

    def set_structured_property_manual(
        self, property: StructuredPropertyValueAssignmentClass
    ) -> Self:
        """Add or update a structured property, using a StructuredPropertyValueAssignmentClass object.

        When ``property.attribution`` has a source, sets the values that source assigns, as
        ``set_structured_property`` does with ``attribution_source``. Otherwise sets the
        property's values, replacing the values that apply now, whoever set them.
        """
        self._add_patch(
            StructuredPropertiesClass.ASPECT_NAME,
            "add",
            path=("properties", property.propertyUrn),
            value=property,
            array_primary_keys=(
                _SOURCE_SET_APK
                if property.attribution and property.attribution.source
                else _PROPERTIES_APK
            ),
        )
        return self

    def add_structured_property_manual(
        self, property: StructuredPropertyValueAssignmentClass
    ) -> Self:
        """Add a structured property, using a StructuredPropertyValueAssignmentClass object.

        Currently equivalent to set_structured_property_manual: overwrites the values it sets.
        """
        return self.set_structured_property_manual(property)
