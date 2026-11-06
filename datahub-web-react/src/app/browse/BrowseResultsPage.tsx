import * as QueryString from 'query-string';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Redirect, useHistory, useLocation, useParams } from 'react-router';
import styled from 'styled-components';

import { BrowseResults } from '@app/browse/BrowseResults';
import { LegacyBrowsePath } from '@app/browse/LegacyBrowsePath';
import { Message } from '@app/sharedV2/Message';
import { ErrorSection } from '@app/sharedV2/error/ErrorSection';
import { scrollToTop } from '@app/sharedV2/searchUtils';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { PageRoutes } from '@conf/Global';
import { BrowseCfg } from '@src/conf';

import { useGetBrowseResultsQuery } from '@graphql/browse.generated';

// Keeps the browse path pinned below the 60px header while the page scrolls.
const StickyHeader = styled.div`
    position: sticky;
    top: 60px;
    z-index: 10;
`;

type BrowseResultsPageParams = {
    type: string;
};

export const BrowseResultsPage = () => {
    const location = useLocation();
    const history = useHistory();
    const { type } = useParams<BrowseResultsPageParams>();
    const { t: tf } = useTranslation('common.feedback');

    const entityRegistry = useEntityRegistry();

    const rootPath = location.pathname;
    const params = QueryString.parse(location.search);
    const entityType = entityRegistry.getTypeFromPathName(type);
    const path = rootPath.split('/').slice(3);
    const page: number = params.page && Number(params.page as string) > 0 ? Number(params.page as string) : 1;

    const { data, loading, error } = useGetBrowseResultsQuery({
        variables: {
            input: {
                type: entityType,
                path,
                start: (page - 1) * BrowseCfg.RESULTS_PER_PAGE,
                count: BrowseCfg.RESULTS_PER_PAGE,
                filters: null,
            },
        },
        fetchPolicy: 'cache-first',
    });

    const onChangePage = (newPage: number) => {
        scrollToTop();
        history.push({
            pathname: rootPath,
            search: `&page=${newPage}`,
        });
    };

    if (page < 0 || page === undefined || Number.isNaN(page)) {
        return <Redirect to={`${PageRoutes.BROWSE}`} />;
    }

    return (
        <>
            <StickyHeader>
                <LegacyBrowsePath type={entityType} path={path} isBrowsable />
            </StickyHeader>
            {error && <ErrorSection />}
            {loading && <Message type="loading" content={tf('loading')} style={{ marginTop: '10%' }} />}
            {data && data.browse && !loading && (
                <BrowseResults
                    type={entityType}
                    rootPath={rootPath}
                    title={path.length > 0 ? path[path.length - 1] : entityRegistry.getCollectionName(entityType)}
                    page={page}
                    pageSize={BrowseCfg.RESULTS_PER_PAGE}
                    groups={data.browse.groups}
                    entities={data.browse.entities}
                    totalResults={data.browse.total}
                    onChangePage={onChangePage}
                />
            )}
        </>
    );
};
