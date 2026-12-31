import { GLOSSARY_ENTITY_TYPES } from '@app/entityV2/shared/constants';
import { MAX_AGGREGATION_VALUES } from '@app/searchV2/sidebar/constants';
import { useSidebarFilters } from '@app/searchV2/sidebar/useSidebarFilters';
import useGetSearchQueryInputs from '@app/searchV2/useGetSearchQueryInputs';
import { useIsSearchViewReady } from '@app/searchV2/useIsSearchViewReady';
import { ENTITY_FILTER_NAME, ORIGIN_FILTER_NAME, PLATFORM_FILTER_NAME } from '@app/searchV2/utils/constants';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useAggregateAcrossEntitiesQuery } from '@graphql/search.generated';
import { EntityType } from '@types';

type Props = {
    facets: string[];
    skip: boolean;
    excludeFilters?: boolean;
};

const useAggregationsQuery = ({ facets, excludeFilters = false, skip }: Props) => {
    const registry = useEntityRegistry();
    const sidebarFilters = useSidebarFilters();
    const { viewUrn: liveViewUrn, searchTemplate: liveSearchTemplate, searchTemplateReady } = useGetSearchQueryInputs();
    const isViewReady = useIsSearchViewReady();
    // useSidebarFilters copies the live inputs in an effect, so on the render where the
    // default view lands the copy still has no view. Hold view-scoped aggregations until
    // the copy matches, or the first request goes out unfiltered and a second follows.
    // The base aggregation does not send a view, so it does not wait for that copy.
    // A search template override is held the same way, and so is the wait for app config,
    // which decides whether the override applies.
    const sidebarMatchesLive =
        sidebarFilters.viewUrn === liveViewUrn && sidebarFilters.searchTemplate === liveSearchTemplate;

    const {
        data: newData,
        previousData,
        loading,
        error,
        refetch,
    } = useAggregateAcrossEntitiesQuery({
        skip: skip || !isViewReady || (!excludeFilters && (!sidebarMatchesLive || !searchTemplateReady)),
        fetchPolicy: 'cache-first',
        variables: {
            input: {
                ...(excludeFilters ? {} : { types: sidebarFilters.entityFilters || [] }),
                facets,
                ...(excludeFilters ? {} : { orFilters: sidebarFilters.orFilters }),
                ...(excludeFilters ? {} : { viewUrn: sidebarFilters.viewUrn }),
                query: excludeFilters ? '*' : sidebarFilters.query,
                searchFlags: {
                    maxAggValues: MAX_AGGREGATION_VALUES,
                    ...(!excludeFilters && sidebarFilters.searchTemplate
                        ? { searchTemplate: sidebarFilters.searchTemplate }
                        : {}),
                },
            },
        },
    });

    const retry = () => {
        if (refetch) refetch();
    };

    // This approach of falling back to previousData is needed to avoid a full re-mount of the sidebar entities
    const data = error ? null : (newData ?? previousData);
    const loaded = !!data || !!error;

    const entityAggregations = data?.aggregateAcrossEntities?.facets
        ?.find((facet) => facet.field === ENTITY_FILTER_NAME)
        ?.aggregations.filter((aggregation) => {
            const type = aggregation.value as EntityType;
            return (
                registry.getEntity(type).isBrowseEnabled() &&
                !GLOSSARY_ENTITY_TYPES.includes(type) &&
                EntityType.BusinessAttribute !== type
            );
        })
        .sort((a, b) => {
            const nameA = registry.getCollectionName(a.value as EntityType);
            const nameB = registry.getCollectionName(b.value as EntityType);
            return nameA.localeCompare(nameB);
        });

    const environmentAggregations = data?.aggregateAcrossEntities?.facets
        ?.find((facet) => facet.field === ORIGIN_FILTER_NAME)
        ?.aggregations.filter((aggregation) => aggregation.count)
        .sort((a, b) => a.value.localeCompare(b.value));

    const platformAggregations = data?.aggregateAcrossEntities?.facets
        ?.find((facet) => facet.field === PLATFORM_FILTER_NAME)
        ?.aggregations.filter((aggregation) => aggregation.count)
        .sort((a, b) => {
            const nameA = a.entity ? registry.getDisplayName(EntityType.DataPlatform, a.entity) : a.value;
            const nameB = b.entity ? registry.getDisplayName(EntityType.DataPlatform, b.entity) : b.value;
            return nameA.localeCompare(nameB);
        });

    return {
        loading,
        loaded,
        error,
        entityAggregations,
        environmentAggregations,
        platformAggregations,
        retry,
    } as const;
};

export default useAggregationsQuery;
