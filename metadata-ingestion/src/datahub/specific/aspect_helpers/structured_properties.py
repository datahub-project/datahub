import time
from decimal import Decimal
from typing import Dict, List, Optional, Union

from typing_extensions import Self

from datahub.emitter.mce_builder import SYSTEM_ACTOR
from datahub.emitter.mcp_patch_builder import (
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

_PROPERTIES_APK = {"properties": ["propertyUrn"]}


def _value_key(value: Union[str, float]) -> str:
    """How a patch path names a value: GMS writes numbers in the same plain decimal form."""
    if isinstance(value, str):
        return value
    return format(Decimal(repr(float(value))).normalize(), "f")


def _source_path(
    property_urn: str, source: Optional[Union[str, Urn]], *value_key: str
) -> PatchPath:
    """The values of one source, or of the writers without one, and optionally one of them."""
    return (
        "properties",
        property_urn,
        "allAttributedValues",
        str(source) if source is not None else "",
        *value_key,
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

        Without ``attribution_source``, a multi-valued property is set to exactly these values,
        whoever set the others. On a single-valued property, the value is stored next to those of
        named sources, and precedence decides which one applies.

        With ``attribution_source``, sets the values that source assigns. Values other sources
        assigned are kept.

        A multi-valued property applies every source's values. A single-valued one applies a
        value set in the UI first, then one that was not propagated, with or without a source,
        the latest write first, then a propagated one. Values that do not apply are stored and
        apply once the values ahead of them are removed. To add values and keep the existing
        ones, use ``add_structured_property``.

        On a server without per-source values, a set replaces the property's value, whoever set
        it.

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
    ) -> Self:
        """Remove a structured property.

        Args:
            key: the name of the property (either bare or urn form)
            attribution_source: When set, removes only the values that source assigned; if they
                applied, values another source assigned apply instead. When omitted, removes
                every value, whoever set it. To remove only the values set without a source, use
                ``remove_structured_property_values``.

        On a server without per-source values, a remove with ``attribution_source`` removes the
        property if that source wrote it.

        Returns:
            The patch builder instance.
        """
        property_urn = make_structured_property_urn(key)
        path: PatchPath = ("properties", property_urn)
        if attribution_source is not None:
            path = _source_path(property_urn, attribution_source)
        self._add_patch(
            StructuredPropertiesClass.ASPECT_NAME,
            "remove",
            path=path,
            value={},
            array_primary_keys=_PROPERTIES_APK,
        )
        return self

    def remove_structured_property_values(
        self,
        key: str,
        source: Optional[Union[str, Urn]] = None,
        value: Optional[Union[str, float, List[Union[str, float]]]] = None,
    ) -> Self:
        """Remove the values one source assigned to a structured property, and keep the others.

        Args:
            key: the name of the property (either bare or urn form)
            source: the source whose values to remove. When omitted, removes the values set
                without a source.
            value: When set, removes only this value, or these values, of the source.

        Removing a single value needs a server with per-source values. Without one, emitting the
        patch raises ``ValueError``.

        Returns:
            The patch builder instance.
        """
        if value is None and source is not None:
            return self.remove_structured_property(key, attribution_source=source)
        property_urn = make_structured_property_urn(key)
        if value is None:
            paths = [_source_path(property_urn, None)]
        else:
            paths = [
                _source_path(property_urn, source, _value_key(v))
                for v in (value if isinstance(value, list) else [value])
            ]
        for path in paths:
            self._add_patch(
                StructuredPropertiesClass.ASPECT_NAME,
                "remove",
                path=path,
                value={},
                array_primary_keys=_PROPERTIES_APK,
            )
        return self

    def add_structured_property(
        self,
        key: str,
        value: Union[str, float, List[Union[str, float]]],
        attribution_source: Optional[Union[str, Urn]] = None,
    ) -> Self:
        """Add values to a structured property, and keep the ones it has.

        The values are recorded under ``attribution_source`` or, without it, as set without a
        source. On a single-valued property only one value applies: a source's others are stored
        as backups, and a value without a source replaces the previous one without a source.

        To replace the property's values, use ``set_structured_property``. A server without
        per-source values replaces them in both cases; to add there too, use
        ``DataHubGraph.add_structured_property_values``.

        Args:
            key: the name of the property (either bare or urn form)
            value: the value of the property (for multi-valued properties, this can be a list)
            attribution_source: the source assigning the values, for example an action urn

        Returns:
            The patch builder instance.
        """
        return self.add_structured_property_manual(
            _attributed_assignment(key, value, attribution_source)
            if attribution_source is not None
            else StructuredPropertyValueAssignmentClass(
                propertyUrn=make_structured_property_urn(key),
                values=value if isinstance(value, list) else [value],
            )
        )

    def set_structured_property_manual(
        self, property: StructuredPropertyValueAssignmentClass
    ) -> Self:
        """Add or update a structured property, using a StructuredPropertyValueAssignmentClass object.

        When ``property.attribution`` has a source, sets the values that source assigns, as
        ``set_structured_property`` does with ``attribution_source``. Otherwise sets the
        property's values, as it does without one.
        """
        attribution = property.attribution
        path: PatchPath = ("properties", property.propertyUrn)
        value: Union[
            StructuredPropertyValueAssignmentClass,
            Dict[str, AttributedPropertyValueClass],
        ] = property
        if attribution and attribution.source:
            path = _source_path(property.propertyUrn, attribution.source)
            value = {
                _value_key(v): AttributedPropertyValueClass(
                    value=v, attribution=attribution
                )
                for v in property.values
            }
        self._add_patch(
            StructuredPropertiesClass.ASPECT_NAME,
            "add",
            path=path,
            value=value,
            array_primary_keys=_PROPERTIES_APK,
        )
        return self

    def add_structured_property_manual(
        self, property: StructuredPropertyValueAssignmentClass
    ) -> Self:
        """Add values to a structured property, using a StructuredPropertyValueAssignmentClass.

        Adds as ``add_structured_property`` does, under the source of ``property.attribution``
        if it has one.
        """
        attribution = property.attribution
        source = attribution.source if attribution else None
        for value in property.values:
            self._add_patch(
                StructuredPropertiesClass.ASPECT_NAME,
                "add",
                path=_source_path(property.propertyUrn, source, _value_key(value)),
                value=AttributedPropertyValueClass(
                    value=value, attribution=attribution
                ),
                array_primary_keys=_PROPERTIES_APK,
            )
        return self
