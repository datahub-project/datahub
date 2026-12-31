import React, { useEffect, useMemo, useRef } from 'react';

import { useSearchFiltersContext } from '@app/searchV2/filtersV2/context';
import { FacetsUpdater } from '@app/searchV2/filtersV2/defaults/DefaultFacetsUpdater/FacetsUpdater';
import { FieldName, FieldToFacetStateMap } from '@app/searchV2/filtersV2/types';

interface DynamicFacetsUpdaterProps {
    fieldNames: FieldName[];
    onFieldFacetsUpdated: (fieldToFacetStateMap: FieldToFacetStateMap) => void;
    query: string;
    viewUrn?: string | null;
    shouldUpdateFacetsForFieldsWithAppliedFilters?: boolean;
    shouldUpdateFacetsForFieldsWithoutAppliedFilters?: boolean;
    // Fields listed here (with a limit above 0) always get their own request with this many facet values, whether
    // or not they have applied filters, so values beyond the backend default limit aren't cut off.
    fieldMaxAggValues?: Partial<Record<FieldName, number>>;
}

export default ({
    fieldNames,
    query,
    viewUrn,
    onFieldFacetsUpdated,
    shouldUpdateFacetsForFieldsWithAppliedFilters,
    shouldUpdateFacetsForFieldsWithoutAppliedFilters,
    fieldMaxAggValues,
}: DynamicFacetsUpdaterProps) => {
    const { fieldToAppliedFiltersMap } = useSearchFiltersContext();

    const appliedFieldNames = useMemo(
        () =>
            Array.from(fieldToAppliedFiltersMap?.entries?.() || [])
                .filter(([_, filter]) => filter.filters.length > 0)
                .map(([fieldName, _]) => fieldName),
        [fieldToAppliedFiltersMap],
    );

    const limitedFieldNames = useMemo(
        () => fieldNames.filter((fieldName) => (fieldMaxAggValues?.[fieldName] ?? 0) > 0),
        [fieldNames, fieldMaxAggValues],
    );

    const fieldNamesWithAppliedFilters = useMemo(
        () => appliedFieldNames.filter((fieldName) => !limitedFieldNames.includes(fieldName)),
        [appliedFieldNames, limitedFieldNames],
    );

    const fieldNamesWithoutAppliedFilters = useMemo(
        () =>
            fieldNames.filter(
                (fieldName) => !appliedFieldNames.includes(fieldName) && !limitedFieldNames.includes(fieldName),
            ),
        [fieldNames, appliedFieldNames, limitedFieldNames],
    );

    // A field that loses its limit may stop being requested, now or after its applied filter is removed. Drop the
    // facet it loaded for an earlier query then, so it doesn't keep showing.
    const trackedFieldNamesRef = useRef<FieldName[]>([]);
    useEffect(() => {
        const updatedFieldNames = [
            ...limitedFieldNames,
            ...(shouldUpdateFacetsForFieldsWithAppliedFilters ? fieldNamesWithAppliedFilters : []),
            ...(shouldUpdateFacetsForFieldsWithoutAppliedFilters ? fieldNamesWithoutAppliedFilters : []),
        ];
        const trackedFieldNames = Array.from(new Set([...trackedFieldNamesRef.current, ...limitedFieldNames]));
        const staleFieldNames = trackedFieldNames.filter((fieldName) => !updatedFieldNames.includes(fieldName));
        trackedFieldNamesRef.current = trackedFieldNames.filter((fieldName) => updatedFieldNames.includes(fieldName));
        if (staleFieldNames.length === 0) return;
        onFieldFacetsUpdated(
            new Map(staleFieldNames.map((fieldName) => [fieldName, { facet: undefined, loading: false }])),
        );
    }, [
        limitedFieldNames,
        fieldNamesWithAppliedFilters,
        fieldNamesWithoutAppliedFilters,
        shouldUpdateFacetsForFieldsWithAppliedFilters,
        shouldUpdateFacetsForFieldsWithoutAppliedFilters,
        onFieldFacetsUpdated,
    ]);

    return (
        <>
            {limitedFieldNames.map((fieldName) => (
                <FacetsUpdater
                    fieldNames={fieldName}
                    key={fieldName}
                    query={query}
                    viewUrn={viewUrn}
                    maxAggValues={fieldMaxAggValues?.[fieldName]}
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
