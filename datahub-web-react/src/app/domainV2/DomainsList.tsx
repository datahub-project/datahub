import { Button, EmptyState, Pagination, Table, Text } from '@components';
import { Plus } from '@phosphor-icons/react/dist/csr/Plus';
import * as QueryString from 'query-string';
import React, { useEffect, useState } from 'react';
import { Trans, useTranslation } from 'react-i18next';
import { useLocation } from 'react-router';
import styled, { useTheme } from 'styled-components';

import CreateDomainModal from '@app/domainV2/CreateDomainModal';
import DomainIcon from '@app/domainV2/DomainIcon';
import { DomainListMenuColumn, DomainNameColumn, DomainOwnersColumn } from '@app/domainV2/DomainListColumns';
import { addToListDomainsCache, removeFromListDomainsCache } from '@app/domainV2/utils';
import TabToolbar from '@app/entityV2/shared/components/styled/TabToolbar';
import { getElasticCappedTotalValueText } from '@app/entityV2/shared/constants';
import { OnboardingTour } from '@app/onboarding/OnboardingTour';
import { DOMAINS_CREATE_DOMAIN_ID, DOMAINS_INTRO_ID } from '@app/onboarding/config/DomainsOnboardingConfig';
import { SearchBar } from '@app/search/SearchBar';
import { Message } from '@app/sharedV2/Message';
import { scrollToTop } from '@app/sharedV2/searchUtils';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useListDomainsQuery } from '@graphql/domain.generated';
import { Domain, EntityType, Maybe, Ownership } from '@types';

const DomainsContainer = styled.div``;

const DomainsPaginationContainer = styled.div`
    display: flex;
    justify-content: center;
    padding: 12px;
    padding-left: 16px;
    border-bottom: 1px solid;
    display: flex;
    justify-content: space-between;
    align-items: center;
`;

const DEFAULT_PAGE_SIZE = 25;

type DomainRow = {
    urn: string;
    name: string;
    entities: string;
    ownership?: Maybe<Ownership>;
    url: string;
    domain?: Domain;
};

export const DomainsList = () => {
    const { t } = useTranslation('governance.domain');
    const { t: tl } = useTranslation('common.labels');
    const entityRegistry = useEntityRegistry();
    const theme = useTheme();
    const location = useLocation();
    const params = QueryString.parse(location.search, { arrayFormat: 'comma' });
    const paramsQuery = (params?.query as string) || undefined;
    const [query, setQuery] = useState<undefined | string>(undefined);
    useEffect(() => setQuery(paramsQuery), [paramsQuery]);

    const [page, setPage] = useState(1);
    const [isCreatingDomain, setIsCreatingDomain] = useState(false);

    const pageSize = DEFAULT_PAGE_SIZE;
    const start = (page - 1) * pageSize;

    const { loading, error, data, client, refetch } = useListDomainsQuery({
        variables: {
            input: {
                start,
                count: pageSize,
                query,
            },
        },
        fetchPolicy: query && query.length > 0 ? 'no-cache' : 'cache-first',
    });

    const totalDomains = data?.listDomains?.total || 0;
    const lastResultIndex = start + pageSize > totalDomains ? totalDomains : start + pageSize;
    const domains = data?.listDomains?.domains || [];

    const onChangePage = (newPage: number) => {
        scrollToTop();
        setPage(newPage);
    };

    const handleDelete = (urn: string) => {
        removeFromListDomainsCache(client, urn, page, pageSize);
        setTimeout(() => {
            refetch?.();
        }, 2000);
    };

    const allColumns = [
        {
            title: tl('name'),
            key: 'name',
            sorter: (sourceA: DomainRow, sourceB: DomainRow) => {
                return sourceA.name.localeCompare(sourceB.name);
            },
            render: DomainNameColumn(
                <DomainIcon
                    style={{
                        fontSize: 12,
                        color: theme.colors.icon,
                    }}
                />,
                t,
            ),
        },
        {
            title: tl('owners'),
            width: '10%',
            key: 'ownership',
            render: (record: DomainRow) => DomainOwnersColumn(record.ownership ?? null),
        },
        {
            title: '',
            width: '5%',
            alignment: 'right' as const,
            key: 'menu',
            render: DomainListMenuColumn(handleDelete),
        },
    ];

    const tableData: DomainRow[] = domains.map((domain) => {
        const displayName = entityRegistry.getDisplayName(EntityType.Domain, domain);
        const totalEntitiesText = getElasticCappedTotalValueText(domain.entities?.total || 0);
        const url = entityRegistry.getEntityUrl(EntityType.Domain, domain.urn);

        return {
            urn: domain.urn,
            name: displayName,
            entities: totalEntitiesText,
            // The list query selects a subset of Ownership; the owners column only reads that subset.
            ownership: domain.ownership as Maybe<Ownership>,
            url,
            domain: domain as Domain,
        };
    });

    return (
        <>
            {!data && loading && <Message type="loading" content={t('list.loading')} />}
            {error && <Message type="error" content={t('list.loadError')} />}
            <OnboardingTour stepIds={[DOMAINS_INTRO_ID, DOMAINS_CREATE_DOMAIN_ID]} />
            <DomainsContainer>
                <TabToolbar>
                    <Button
                        id={DOMAINS_CREATE_DOMAIN_ID}
                        variant="text"
                        icon={{ icon: Plus }}
                        onClick={() => setIsCreatingDomain(true)}
                    >
                        {t('list.newDomain')}
                    </Button>
                    <SearchBar
                        initialQuery={query || ''}
                        placeholderText={t('list.searchPlaceholder')}
                        suggestions={[]}
                        style={{
                            maxWidth: 220,
                            padding: 0,
                        }}
                        inputStyle={{
                            height: 32,
                            fontSize: 12,
                        }}
                        onSearch={() => null}
                        onQueryChange={(q) => setQuery(q && q.length > 0 ? q : undefined)}
                        entityRegistry={entityRegistry}
                        hideRecommendations
                    />
                </TabToolbar>
                <Table
                    columns={allColumns}
                    data={tableData}
                    rowKey="urn"
                    emptyState={<EmptyState title={t('list.empty')} size="sm" />}
                />
                <DomainsPaginationContainer>
                    <Text>
                        <Trans
                            t={t}
                            i18nKey="list.paginationRange"
                            values={{
                                startIndex: lastResultIndex > 0 ? (page - 1) * pageSize + 1 : 0,
                                lastResultIndex,
                                totalDomains,
                            }}
                            components={{ bold: <b /> }}
                        />
                    </Text>
                    <Pagination
                        currentPage={page}
                        itemsPerPage={pageSize}
                        total={totalDomains}
                        showLessItems
                        onPageChange={onChangePage}
                        showSizeChanger={false}
                    />
                    <span />
                </DomainsPaginationContainer>
                {isCreatingDomain && (
                    <CreateDomainModal
                        onClose={() => setIsCreatingDomain(false)}
                        onCreate={(urn, _, name, description) => {
                            addToListDomainsCache(
                                client,
                                {
                                    urn,
                                    properties: {
                                        name,
                                        description: description || null,
                                    },
                                    ownership: null,
                                    entities: null,
                                    institutionalMemory: null,
                                },
                                pageSize,
                            );
                            setTimeout(() => refetch(), 2000);
                        }}
                    />
                )}
            </DomainsContainer>
        </>
    );
};
