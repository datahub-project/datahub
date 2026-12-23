import * as QueryString from 'query-string';
import { RouteComponentProps } from 'react-router-dom';

import { SEARCH_TEMPLATE_PARAM, UnionType } from '@app/searchV2/utils/constants';
import filtersToQueryStringParams from '@app/searchV2/utils/filtersToQueryStringParams';
import { PageRoutes } from '@conf/Global';

import { FacetFilterInput } from '@types';

/**
 * The search template override of the search page being left, so a filter, page, sort, or new query
 * keeps it. Navigating to search from any other page starts without one. Whether the override
 * applies is decided where it is read.
 */
const currentSearchTemplate = (history: RouteComponentProps['history']): string | undefined => {
    const location = history?.location;
    if (!location?.pathname?.startsWith(PageRoutes.SEARCH)) return undefined;
    const value = QueryString.parse(location.search || '')[SEARCH_TEMPLATE_PARAM];
    return typeof value === 'string' && value ? value : undefined;
};

export const navigateToSearchUrl = ({
    query,
    filters,
    page = 1,
    unionType = UnionType.AND,
    selectedSortOption,
    history,
}: {
    query?: string;
    page?: number;
    filters?: Array<FacetFilterInput>;
    history: RouteComponentProps['history'];
    selectedSortOption?: string;
    unionType?: UnionType;
}) => {
    const search = QueryString.stringify(
        {
            ...filtersToQueryStringParams(filters || []),
            query: encodeURIComponent(query || ''),
            page,
            unionType,
            sortOption: selectedSortOption,
            [SEARCH_TEMPLATE_PARAM]: currentSearchTemplate(history),
        },
        { arrayFormat: 'comma' },
    );

    history.push({
        pathname: `${PageRoutes.SEARCH}`,
        search,
    });
};
