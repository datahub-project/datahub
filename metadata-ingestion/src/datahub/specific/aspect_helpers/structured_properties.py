import time
from decimal import Decimal
from typing import Dict, List, Optional, Union

from typing_extensions import Self

from datahub.emitter.mce_builder import SYSTEM_ACTOR
from datahub.emitter.mcp_patch_builder import (
    UNIT_SEPARATOR,
    MetadataPatchProposal,
    PatchPath,
)
from datahub.metadata.schema_classes import (
    AttributedPropertyValueClass,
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
# A set with an attribution source, and an add or remove of one value, send no keys, so that they
# are a separate request from the operations without one. Servers key such a patch on the property
# urn too.
_SOURCE_VALUES_APK: Dict[str, List[str]] = {}
# A remove of all a source's values keys on the source too, to match only what it assigned.
_PROPERTIES_SOURCE_APK = {
    "properties": ["propertyUrn", f"attribution{UNIT_SEPARATOR}source"]
}


def _value_key(value: Union[str, float]) -> str:
    """How a patch path names a value: GMS writes numbers in the same plain decimal form."""
    if isinstance(value, str):
        return value
    return format(Decimal(repr(float(value))).normalize(), "f")


def _value_path(property_urn: str, source: str, value: Union[str, float]) -> PatchPath:
    return (
        "properties",
        property_urn,
        "allAttributedValues",
        source,
        _value_key(value),
    )


def _attributed_assignment(
    key: str,
    value: Union[str, float, List[Union[str, float]]],
    attribution_source: Union[str, Urn],
) -> StructuredPropertyValueAssignmentClass:
    return StructuredPropertyValueAssignmentClass(
        propertyUrn=make_structured_property_urn(key),
        values=value if isinstance(value, list) else [value],
        attribution=MetadataAttributionClass(
            source=str(attribution_source),
            actor=SYSTEM_ACTOR,
            time=int(time.time() * 1000),
        ),
    )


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
                _attributed_assignment(key, value, attribution_source)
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
        value: Optional[Union[str, float]] = None,
    ) -> Self:
        """Remove a structured property.

        Args:
            key: the name of the property (either bare or urn form)
            attribution_source: When set, removes only the values that source assigned; if they
                applied, values another source assigned apply instead. When omitted, removes
                the values that apply now, whoever set them.
            value: When set, removes only this value of ``attribution_source``, which is then
                required. This needs a server with per-source values.

        A source-scoped remove is keyed differently from the operations without a source, so
        it is sent as its own request, in call order with the requests around it.

        Returns:
            The patch builder instance.
        """
        if value is not None and attribution_source is None:
            raise ValueError("Removing one value requires an attribution_source")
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
        source = str(attribution_source)
        self._add_patch(
            StructuredPropertiesClass.ASPECT_NAME,
            "remove",
            path=(
                ("properties", property_urn, source)
                if value is None
                else _value_path(property_urn, source, value)
            ),
            value={},
            array_primary_keys=(
                _PROPERTIES_SOURCE_APK if value is None else _SOURCE_VALUES_APK
            ),
        )
        return self

    def add_structured_property(
        self,
        key: str,
        value: Union[str, float, List[Union[str, float]]],
        attribution_source: Optional[Union[str, Urn]] = None,
    ) -> Self:
        """Add a structured property.

        With ``attribution_source``, adds to the values that source assigns and keeps its other
        values. On a single-valued property only one value applies; the others are stored as
        backups. This needs a server with per-source values.

        Without ``attribution_source``, equivalent to set_structured_property: it replaces the
        property's values. To append values while keeping the existing ones, use
        ``DataHubGraph.add_structured_property_values``.

        Args:
            key: the name of the property (either bare or urn form)
            value: the value of the property (for multi-valued properties, this can be a list)
            attribution_source: the source assigning the values, for example an action urn

        Returns:
            The patch builder instance.
        """
        if attribution_source is None:
            return self.set_structured_property(key, value)
        return self.add_structured_property_manual(
            _attributed_assignment(key, value, attribution_source)
        )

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
                _SOURCE_VALUES_APK
                if property.attribution and property.attribution.source
                else _PROPERTIES_APK
            ),
        )
        return self

    def add_structured_property_manual(
        self, property: StructuredPropertyValueAssignmentClass
    ) -> Self:
        """Add a structured property, using a StructuredPropertyValueAssignmentClass object.

        When ``property.attribution`` has a source, adds to the values that source assigns, as
        ``add_structured_property`` does with ``attribution_source``. Otherwise equivalent to
        set_structured_property_manual.
        """
        attribution = property.attribution
        if not attribution or not attribution.source:
            return self.set_structured_property_manual(property)
        for value in property.values:
            self._add_patch(
                StructuredPropertiesClass.ASPECT_NAME,
                "add",
                path=_value_path(property.propertyUrn, attribution.source, value),
                value=AttributedPropertyValueClass(
                    value=value, attribution=attribution
                ),
                array_primary_keys=_SOURCE_VALUES_APK,
            )
        return self
