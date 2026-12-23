import * as QueryString from 'query-string';
import { useMemo } from 'react';
import { useLocation } from 'react-router';

import { SEARCH_TEMPLATE_PARAM } from '@app/searchV2/utils/constants';
import { useAppConfig } from '@app/useAppConfig';

/**
 * A testing and tuning tool: ?searchTemplate=<urn> names the template for the searches whose results
 * this page shows. Ignored unless Search V3 templates serve searches. The server checks that the
 * caller may read the template, so naming one the caller cannot read fails the search.
 */
export default function useSearchTemplateOverride(): { searchTemplate?: string; searchTemplateReady: boolean } {
    const location = useLocation();
    const { config, loaded: configLoaded } = useAppConfig();

    const rawTemplate = useMemo(
        () => QueryString.parse(location.search, { arrayFormat: 'comma' })[SEARCH_TEMPLATE_PARAM],
        [location.search],
    );
    // The comma array format splits a value that contains a comma, so join it back
    const requestedTemplate = (Array.isArray(rawTemplate) ? rawTemplate.join(',') : rawTemplate || '').trim();
    const templatesServeSearches = !!config?.searchFlagsConfig?.searchTemplatesEnabled;
    const searchTemplate: string | undefined = (templatesServeSearches && requestedTemplate) || undefined;
    // Until app config loads the templates switch reads as off, so a search sent then would leave
    // the override out and be repeated with it
    const searchTemplateReady = !requestedTemplate || configLoaded;

    return { searchTemplate, searchTemplateReady };
}
