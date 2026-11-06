import { Text } from '@components';
import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import { ArrowsClockwise } from '@phosphor-icons/react/dist/csr/ArrowsClockwise';
import React, { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled, { useTheme } from 'styled-components';

// import AddOutputPortCard from './AddOutputPortCard';
import { StyledHeaderWrapper } from '@app/entityV2/dataProduct/AssetsSections';
import { SCREEN_WIDTH_BREAK_POINT } from '@app/entityV2/dataProduct/constants';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { SummaryTabHeaderTitle } from '@app/entityV2/shared/summary/HeaderComponents';
import { HorizontalList } from '@app/entityV2/shared/summary/ListComponents';
import { OUTPUT_PORTS_FIELD } from '@app/search/utils/constants';
import SummaryEntityCard from '@app/sharedV2/cards/SummaryEntityCard';
import { Card } from '@app/sharedV2/cards/components';

import { useListDataProductAssetsLazyQuery, useListDataProductAssetsQuery } from '@graphql/search.generated';
import { SearchResult } from '@types';

const OutputPortsWrapper = styled.div`
    display: flex;
    flex-direction: column;
    flex: 1;
    min-width: 100px;
    @media (max-width: ${SCREEN_WIDTH_BREAK_POINT}px) {
        margin: 16px 0 0 0;
    }
`;

const StyledHorizontalList = styled(HorizontalList)`
    flex: 1;
`;

const LoadMoreButton = styled(Card)`
    padding: 10px 14px;
`;

const COUNT = 10;

export const OutputPortsSection = () => {
    const { t } = useTranslation('entity.types');
    const theme = useTheme();
    const [additionalResults, setAdditionalResults] = useState<SearchResult[]>([]);
    const [hasFetchedNewData, setHasFetchedNewData] = useState(false);
    const [start, setStart] = useState(0);
    const { urn } = useEntityData();
    const [listDataProductAssets, { data: additionalData }] = useListDataProductAssetsLazyQuery();
    const variables = {
        urn,
        input: {
            query: '*',
            start: 0,
            count: COUNT,
            filters: [{ field: OUTPUT_PORTS_FIELD, values: ['true'] }], // we use this filter hardcoded in list data product assets resolver
        },
    };

    const { data, loading } = useListDataProductAssetsQuery({ variables });
    const numResults = data?.listDataProductAssets?.total;
    const showLoadMoreButton = (numResults || 0) > start + COUNT;
    const finalResults = [...(data?.listDataProductAssets?.searchResults || []), ...additionalResults];

    function loadMore() {
        const newStart = start + COUNT;
        listDataProductAssets({
            variables: {
                ...variables,
                input: {
                    ...variables.input,
                    start: newStart,
                },
            },
        });
        setStart(newStart);
        setHasFetchedNewData(true);
    }

    useEffect(() => {
        if (additionalData && additionalData.listDataProductAssets?.searchResults && hasFetchedNewData) {
            setAdditionalResults([...additionalResults, ...additionalData.listDataProductAssets.searchResults]);
            setHasFetchedNewData(false);
        }
    }, [additionalData, additionalResults, hasFetchedNewData]);

    if (!data || !finalResults?.length) return null;

    return (
        <OutputPortsWrapper>
            <StyledHeaderWrapper>
                <SummaryTabHeaderTitle
                    icon={<ArrowSquareOut size={16} color={theme.colors.textSecondary} />}
                    title={t('dataProduct.outputPortsCountTitle', { count: numResults })}
                />
            </StyledHeaderWrapper>
            <StyledHorizontalList>
                {!loading &&
                    finalResults.map((searchResult) => {
                        const { entity } = searchResult;
                        return <SummaryEntityCard key={entity.urn} entity={entity} />;
                    })}
                {showLoadMoreButton && (
                    <LoadMoreButton onClick={loadMore}>
                        <Text type="span" size="lg" color="textSecondary">
                            <ArrowsClockwise style={{ marginRight: 4 }} />
                            {t('dataProduct.loadMore')}
                        </Text>
                    </LoadMoreButton>
                )}
                {/* KEEPING THIS COMMENTED UNTIL DESIGN IS READY FOR OUTPUT PORT */}
                {/* <AddOutputPortCard /> */}
            </StyledHorizontalList>
        </OutputPortsWrapper>
    );
};
