import { useCallback } from 'react';
import { useHistory } from 'react-router';

import { EXACT_AUTOCOMPLETE_OPTION_TYPE, RELEVANCE_QUERY_OPTION_TYPE } from '@app/searchV2/searchBarV2/constants';
import { Option } from '@app/searchV2/searchBarV2/types';
import filterSearchQuery from '@app/searchV2/utils/filterSearchQuery';
import { useAppConfig } from '@app/useAppConfig';
import analytics, { Event, EventType } from '@src/app/analytics';
import { getEntityPath } from '@src/app/entityV2/shared/containers/profile/entityData';
import { isEntityType } from '@src/app/entityV2/shared/utils';
import { useEntityRegistry } from '@src/app/useEntityRegistry';
import { FacetFilterInput } from '@src/types.generated';

type AutoCompleteSelectionAnalytics = {
    query?: string;
    searchId?: string;
    suggestionUrns?: string[];
};

export default function useSelectOption(
    onSearch: (query: string, filters?: FacetFilterInput[]) => void,
    filters: FacetFilterInput[],
    analyticsContext?: AutoCompleteSelectionAnalytics,
) {
    const history = useHistory();
    const entityRegistry = useEntityRegistry();
    const appConfig = useAppConfig();
    const searchAPIVariant = appConfig.config.searchBarConfig.apiVariant;
    const typedQuery = analyticsContext?.query;
    const searchId = analyticsContext?.searchId;
    const suggestionUrns = analyticsContext?.suggestionUrns;

    return useCallback(
        (value: string, option: Option) => {
            // If the autocomplete option type is NOT an entity, then render as a normal search query.
            if (option.type === EXACT_AUTOCOMPLETE_OPTION_TYPE || option.type === RELEVANCE_QUERY_OPTION_TYPE) {
                onSearch(`${filterSearchQuery(value)}`, filters);
                analytics.event({
                    type: EventType.SelectAutoCompleteOption,
                    optionType: option.type,
                    query: typedQuery,
                    searchId,
                    suggestionUrns,
                    showSearchBarAutocompleteRedesign: true,
                    apiVariant: searchAPIVariant,
                } as Event);
            } else if (isEntityType(option.type)) {
                // Navigate directly to the entity profile.
                history.push(getEntityPath(option.type, value, entityRegistry, false, false));
                analytics.event({
                    type: EventType.SelectAutoCompleteOption,
                    optionType: option.type,
                    entityType: option.type,
                    entityUrn: value,
                    query: typedQuery,
                    searchId,
                    suggestionUrns,
                    showSearchBarAutocompleteRedesign: true,
                    apiVariant: searchAPIVariant,
                } as Event);
            } else {
                console.warn('Unknown entity type', option.type);
            }
        },
        [onSearch, entityRegistry, filters, history, searchAPIVariant, typedQuery, searchId, suggestionUrns],
    );
}
