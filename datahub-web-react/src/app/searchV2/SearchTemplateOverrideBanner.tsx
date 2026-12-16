import { Alert } from '@components';
import * as QueryString from 'query-string';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory, useLocation } from 'react-router';
import styled from 'styled-components';

import { SEARCH_TEMPLATE_PARAM } from '@app/searchV2/utils/constants';

const BannerContainer = styled.div`
    padding: 8px 12px 0 12px;
`;

type Props = {
    searchTemplate: string;
    /** The results query's error, so a template that cannot serve the search is explained. */
    error?: {
        graphQLErrors?: ReadonlyArray<{ message?: string; extensions?: { errorSource?: unknown } | null }>;
    } | null;
};

/**
 * Shown while the URL's search template override applies, so override results are not mistaken
 * for normal ones.
 */
export const SearchTemplateOverrideBanner = ({ searchTemplate, error }: Props) => {
    const { t } = useTranslation('search');
    const history = useHistory();
    const location = useLocation();

    // Not through navigateToSearchUrl, which keeps the parameter on the search page
    const clearOverride = () => {
        const params = QueryString.parse(location.search, { arrayFormat: 'comma' });
        delete params[SEARCH_TEMPLATE_PARAM];
        history.push({
            pathname: location.pathname,
            search: QueryString.stringify(params, { arrayFormat: 'comma' }),
        });
    };

    // Only a validation message is shown verbatim, as handleGraphQLError does: other errors may carry
    // server internals
    const firstError = error?.graphQLErrors?.[0];
    const validationMessage =
        firstError?.extensions?.errorSource === 'VALIDATION' ? firstError.message?.trim() : undefined;
    const errorMessage = error ? validationMessage || t('searchTemplateOverride.failed') : undefined;

    return (
        <BannerContainer>
            <Alert
                variant={errorMessage ? 'error' : 'info'}
                title={t('searchTemplateOverride.title', { urn: searchTemplate })}
                description={t('searchTemplateOverride.description')}
                errorMessage={errorMessage}
                action={{
                    label: t('searchTemplateOverride.clear'),
                    onClick: clearOverride,
                    dataTestId: 'search-template-override-clear',
                }}
                actionPlacement="topRight"
                data-testid="search-template-override-banner"
            />
        </BannerContainer>
    );
};
