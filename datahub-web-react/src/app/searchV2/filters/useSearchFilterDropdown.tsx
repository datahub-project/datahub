import { useEffect, useMemo } from 'react';

import {
    deduplicateAggregations,
    filterEmptyAggregations,
    getNewFilters,
    getNumActiveFiltersForFilter,
} from '@app/searchV2/filters/utils';
import useGetSearchQueryInputs from '@app/searchV2/useGetSearchQueryInputs';
import { ENTITY_FILTER_NAME } from '@app/searchV2/utils/constants';
import usePrevious from '@app/sharedV2/usePrevious';
import { useAggregateAcrossEntitiesLazyQuery } from '@src/graphql/search.generated';

import { EntityType, FacetFilterInput, FacetMetadata } from '@types';

interface Props {
    filter: FacetMetadata;
    activeFilters: FacetFilterInput[];
    onChangeFilters: (newFilters: FacetFilterInput[]) => void;
    aggregationsEntityTypes?: Array<EntityType>;
    shouldUseAggregationsFromFilter?: boolean;
    shouldApplyView?: boolean;
    fetchPolicy?: 'cache-first' | 'network-only' | 'cache-and-network';
}

export default function useSearchFilterDropdown({
    filter,
    activeFilters,
    onChangeFilters,
    aggregationsEntityTypes,
    shouldUseAggregationsFromFilter,
    shouldApplyView = true,
    fetchPolicy = 'cache-first',
}: Props) {
    const numActiveFilters = getNumActiveFiltersForFilter(activeFilters, filter);
    const shouldFetchAggregations: boolean = !!filter.field && numActiveFilters > 0 && !shouldUseAggregationsFromFilter;

    const { entityFilters, query, orFilters, viewUrn, searchTemplate, searchTemplateReady } = useGetSearchQueryInputs(
        useMemo(() => [filter.field], [filter.field]),
    );

    const [aggregateAcrossEntities, { data, loading }] = useAggregateAcrossEntitiesLazyQuery({
        fetchPolicy,
    });

    useEffect(() => {
        // Fetch the aggregates of the current facet only if there are active filters
        // Otherwise, the aggregates are already fetched by the search query
        if (shouldFetchAggregations && searchTemplateReady) {
            aggregateAcrossEntities({
                variables: {
                    input: {
                        types: aggregationsEntityTypes || (filter.field === ENTITY_FILTER_NAME ? null : entityFilters),
                        query,
                        orFilters,
                        ...(shouldApplyView ? { viewUrn } : {}),
                        facets: [filter.field],
                        // These counts describe the results shown, so they use the same template
                        ...(searchTemplate ? { searchFlags: { searchTemplate } } : {}),
                    },
                },
            });
        }
    }, [
        aggregateAcrossEntities,
        entityFilters,
        filter.field,
        orFilters,
        query,
        viewUrn,
        searchTemplate,
        searchTemplateReady,
        shouldFetchAggregations,
        aggregationsEntityTypes,
        shouldApplyView,
    ]);

    const newAggregations =
        data?.aggregateAcrossEntities?.facets?.find((f) => f.field === filter.field)?.aggregations || [];
    const searchAggregations = filter.aggregations;
    const activeAggregations = searchAggregations.filter((agg) =>
        activeFilters.find((f) => f.values?.includes(agg.value)),
    );

    const prevNewAggregations = usePrevious(newAggregations);
    // Avoid flicker while we fetch aggregations
    const fetchedAggregations = newAggregations.length > 0 ? newAggregations : prevNewAggregations || [];

    const aggregations = shouldFetchAggregations
        ? [...fetchedAggregations, ...deduplicateAggregations(fetchedAggregations, activeAggregations)]
        : searchAggregations;

    const finalAggregations = filterEmptyAggregations(aggregations || [], activeFilters);

    function updateFilters(newFilters) {
        onChangeFilters(
            getNewFilters(
                filter.field,
                activeFilters,
                newFilters.map((f) => f.value),
                // Pass this field's facet so getNewFilters can read the structured-property valueType
                // and pick the right default condition (free-form TEXT -> CONTAINS). Without it the
                // condition falls back to the backend default (EQUAL) even though the UI shows "contains".
                [filter],
            ),
        );
    }

    function manuallyUpdateFilters(newFilters: FacetFilterInput[]) {
        // remove any filters that are in newFilters to overwrite them
        const filtersNotInNewFilters = activeFilters.filter(
            (f) => !newFilters.find((newFilter) => newFilter.field === f.field),
        );
        // a new filter without values removes the field's filters
        onChangeFilters([...filtersNotInNewFilters, ...newFilters.filter((f) => f.values?.length !== 0)]);
    }

    return {
        updateFilters,
        finalAggregations,
        numActiveFilters,
        areFiltersLoading: loading,
        manuallyUpdateFilters,
    };
}
