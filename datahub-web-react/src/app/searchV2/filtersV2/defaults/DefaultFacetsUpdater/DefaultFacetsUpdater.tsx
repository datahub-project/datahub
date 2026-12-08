import React, { useEffect, useMemo, useRef } from 'react';

import { useSearchFiltersContext } from '@app/searchV2/filtersV2/context';
import { FacetsUpdater } from '@app/searchV2/filtersV2/defaults/DefaultFacetsUpdater/FacetsUpdater';
import { FieldName, FieldToFacetStateMap } from '@app/searchV2/filtersV2/types';
import { convertFiltersMapToFilters } from '@app/searchV2/filtersV2/utils';
import {
    ENTITY_FILTER_NAME,
    ENTITY_SUB_TYPE_FILTER_NAME,
    ENTITY_TYPE_MAX_AGG_VALUES,
} from '@app/searchV2/utils/constants';

const ENTITY_TYPE_FIELD_NAMES: FieldName[] = [ENTITY_FILTER_NAME, ENTITY_SUB_TYPE_FILTER_NAME];

interface DynamicFacetsUpdaterProps {
    fieldNames: FieldName[];
    onFieldFacetsUpdated: (fieldToFacetStateMap: FieldToFacetStateMap) => void;
    query: string;
    viewUrn?: string | null;
    shouldUpdateFacetsForFieldsWithAppliedFilters?: boolean;
    shouldUpdateFacetsForFieldsWithoutAppliedFilters?: boolean;
    // Load entity type facets with a higher limit even when no type is applied.
    shouldUpdateEntityTypeFacets?: boolean;
}

export default ({
    fieldNames,
    query,
    viewUrn,
    onFieldFacetsUpdated,
    shouldUpdateFacetsForFieldsWithAppliedFilters,
    shouldUpdateFacetsForFieldsWithoutAppliedFilters,
    shouldUpdateEntityTypeFacets,
}: DynamicFacetsUpdaterProps) => {
    const { fieldToAppliedFiltersMap } = useSearchFiltersContext();

    const appliedFieldNames = useMemo(
        () =>
            Array.from(fieldToAppliedFiltersMap?.entries?.() || [])
                .filter(([_, filter]) => filter.filters.length > 0)
                .map(([fieldName, _]) => fieldName),
        [fieldToAppliedFiltersMap],
    );

    // Entity type fields get their own request with a higher limit, so rare types aren't cut off.
    const entityTypeFieldNames = useMemo(
        () =>
            fieldNames
                .filter((fieldName) => ENTITY_TYPE_FIELD_NAMES.includes(fieldName))
                .filter((fieldName) => {
                    if (shouldUpdateEntityTypeFacets) return true;
                    return appliedFieldNames.includes(fieldName)
                        ? shouldUpdateFacetsForFieldsWithAppliedFilters
                        : shouldUpdateFacetsForFieldsWithoutAppliedFilters;
                }),
        [
            fieldNames,
            appliedFieldNames,
            shouldUpdateEntityTypeFacets,
            shouldUpdateFacetsForFieldsWithAppliedFilters,
            shouldUpdateFacetsForFieldsWithoutAppliedFilters,
        ],
    );

    const idleEntityTypeFieldNames = useMemo(
        () =>
            fieldNames.filter(
                (fieldName) => ENTITY_TYPE_FIELD_NAMES.includes(fieldName) && !entityTypeFieldNames.includes(fieldName),
            ),
        [fieldNames, entityTypeFieldNames],
    );

    // Drop entity type facets loaded for an earlier query, so they don't show once they stop being updated.
    useEffect(() => {
        if (idleEntityTypeFieldNames.length === 0) return;
        onFieldFacetsUpdated(
            new Map(idleEntityTypeFieldNames.map((fieldName) => [fieldName, { facet: undefined, loading: false }])),
        );
    }, [idleEntityTypeFieldNames, onFieldFacetsUpdated]);

    // Until the new request returns, entity type facets from the previous query would win over the search's own.
    // Picking a type doesn't count: the search's facet then holds only that type, which would shrink the open list.
    const entityTypeRequestKey = useMemo(
        () =>
            JSON.stringify({
                query,
                viewUrn,
                filters: convertFiltersMapToFilters(fieldToAppliedFiltersMap, {
                    excludedFields: ENTITY_TYPE_FIELD_NAMES,
                }),
            }),
        [query, viewUrn, fieldToAppliedFiltersMap],
    );
    const previousEntityTypeRequestKey = useRef(entityTypeRequestKey);
    useEffect(() => {
        if (previousEntityTypeRequestKey.current === entityTypeRequestKey) return;
        previousEntityTypeRequestKey.current = entityTypeRequestKey;
        if (entityTypeFieldNames.length === 0) return;
        onFieldFacetsUpdated(
            new Map(entityTypeFieldNames.map((fieldName) => [fieldName, { facet: undefined, loading: true }])),
        );
    }, [entityTypeRequestKey, entityTypeFieldNames, onFieldFacetsUpdated]);

    const fieldNamesWithAppliedFilters = useMemo(
        () => appliedFieldNames.filter((fieldName) => !ENTITY_TYPE_FIELD_NAMES.includes(fieldName)),
        [appliedFieldNames],
    );

    const fieldNamesWithoutAppliedFilters = useMemo(
        () =>
            fieldNames.filter(
                (fieldName) =>
                    !fieldNamesWithAppliedFilters.includes(fieldName) && !ENTITY_TYPE_FIELD_NAMES.includes(fieldName),
            ),
        [fieldNames, fieldNamesWithAppliedFilters],
    );

    return (
        <>
            {entityTypeFieldNames.map((fieldName) => (
                <FacetsUpdater
                    fieldNames={fieldName}
                    key={fieldName}
                    query={query}
                    viewUrn={viewUrn}
                    maxAggValues={ENTITY_TYPE_MAX_AGG_VALUES}
                    onFacetsUpdated={onFieldFacetsUpdated}
                />
            ))}

            {shouldUpdateFacetsForFieldsWithAppliedFilters &&
                fieldNamesWithAppliedFilters.map((fieldName) => (
                    <FacetsUpdater
                        fieldNames={fieldName}
                        key={fieldName}
                        query={query}
                        viewUrn={viewUrn}
                        onFacetsUpdated={onFieldFacetsUpdated}
                    />
                ))}

            {shouldUpdateFacetsForFieldsWithoutAppliedFilters && (
                <FacetsUpdater
                    fieldNames={fieldNamesWithoutAppliedFilters}
                    query={query}
                    viewUrn={viewUrn}
                    onFacetsUpdated={onFieldFacetsUpdated}
                />
            )}
        </>
    );
};
