import { Button, Drawer, Input, Menu, OverflowText, Pagination, Table, Text } from '@components';
import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import { DotsThreeVertical } from '@phosphor-icons/react/dist/csr/DotsThreeVertical';
import { MagnifyingGlass } from '@phosphor-icons/react/dist/csr/MagnifyingGlass';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import { useDebounce } from 'react-use';
import styled from 'styled-components';

import { ItemType } from '@components/components/Menu/types';
import { StructuredPopover } from '@components/components/StructuredPopover';

import { useEntityContext, useEntityData } from '@app/entityV2/shared/EntityContext';
import LifecycleStageBadge from '@app/entityV2/shared/containers/profile/header/LifecycleStageBadge';
import { VersionPill } from '@app/entityV2/shared/versioning/common';
import { getLiveVersion } from '@app/entityV2/shared/versioning/utils';
import { SimpleCopyLinkMenuItem } from '@app/sharedV2/share/v2/items/CopyLinkMenuItem';
import { useEntityRegistry } from '@app/useEntityRegistry';
import dayjs from '@utils/dayjs';

import { useSearchAcrossVersionsQuery } from '@graphql/versioning.generated';
import { FilterOperator } from '@types';

const PAGE_SIZE = 10;
const TIMESTAMP_FORMAT = 'MMMM D, YYYY h:mm A';

const LinkOutIcon = styled(ArrowSquareOut)`
    width: 14px;
    height: 14px;
`;

const Contents = styled.div`
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 18px;
`;

const MenuItemText = styled(Text)`
    display: flex;
    align-items: center;
    gap: 12px;
`;

interface Props {
    versionSetUrn: string;
    open: boolean;
}

const VersionLabelCell = styled.div`
    display: flex;
    align-items: center;
    gap: 6px;
`;

export default function VersionsDrawer({ versionSetUrn, open }: Props) {
    const { t } = useTranslation('entity.shared.versioning');
    const { t: tc } = useTranslation('common.actions');
    const { t: tcl } = useTranslation('common.labels');
    const entityRegistry = useEntityRegistry();
    const { setDrawer } = useEntityContext();
    const { urn: entityProfileUrn, entityData } = useEntityData();

    const columns = [
        {
            title: tcl('name'),
            dataIndex: 'label',
            key: 'name',
        },
        {
            title: t('noteColumn'),
            dataIndex: 'comment',
            key: 'notes',
            width: '200px',
        },
        {
            title: tcl('created'),
            dataIndex: 'createdAt',
            key: 'created',
        },
        {
            title: '',
            dataIndex: 'menu',
            key: 'menu',
        },
    ];

    const [searchInput, setSearchInput] = useState<string>('');
    const [query, setQuery] = useState<string>('');
    const [page, setPage] = useState<number>(1);

    useDebounce(
        () => {
            setQuery(searchInput);
            setPage(1);
        },
        200,
        [searchInput],
    );

    // Pinned to the top of the first page, as HEAD sorts last, and kept out of the paged results so it isn't listed twice.
    const pinnedVersion = query ? undefined : getLiveVersion(entityData?.versionProperties?.versionSet);

    const { data } = useSearchAcrossVersionsQuery({
        skip: !open,
        variables: {
            versionSetUrn,
            input: {
                query: '*',
                count: PAGE_SIZE,
                start: (page - 1) * PAGE_SIZE,
                orFilters: [
                    {
                        and: [
                            {
                                field: 'version',
                                condition: FilterOperator.Contain,
                                values: [query],
                            }, // { field: 'sourceCreatedTimestamp', condition: FilterOperator.Between, values: query },
                            ...(pinnedVersion
                                ? [
                                      {
                                          field: 'urn',
                                          condition: FilterOperator.Equal,
                                          values: [pinnedVersion.urn],
                                          negated: true,
                                      },
                                  ]
                                : []),
                        ],
                    },
                ],
                searchFlags: { includeHiddenLifecycleStages: true },
            },
        },
    });

    const pageEntities = data?.versionSet?.versionsSearch?.searchResults?.map((result) => result.entity) ?? [];
    const rowEntities = pinnedVersion && page === 1 ? [pinnedVersion, ...pageEntities] : pageEntities;

    const tableData = rowEntities.map((entity) => {
        const { urn, type } = entity;
        const genericProps = entityRegistry.getGenericEntityProperties(type, entity);
        const versionProperties = genericProps?.versionProperties;
        const status = genericProps?.status;
        const isViewing = urn === entityProfileUrn;
        const items: ItemType[] = [
            {
                type: 'item',
                key: 'COPY',
                title: t('copyVersionLink'),
                render: () => <SimpleCopyLinkMenuItem urn={urn} entityType={type} text={t('copyVersionLink')} />,
            },
            {
                type: 'item',
                key: 'OPEN',
                title: tc('open'),
                render: () => (
                    <Link to={entityRegistry.getEntityUrl(type, urn)} onClick={() => setDrawer?.(undefined)}>
                        <MenuItemText>
                            <LinkOutIcon />
                            {tc('open')}
                        </MenuItemText>
                    </Link>
                ),
            },
        ];

        return {
            urn,
            label: (
                <VersionLabelCell>
                    <VersionPill versionProperties={versionProperties} />
                    {versionProperties?.isLatest && versionProperties.isSnapshot && (
                        <Text size="md" color="gray" colorLevel={1800}>
                            {t('latestVersion')}
                        </Text>
                    )}
                    <LifecycleStageBadge lifecycleStage={status?.lifecycleStage} />
                    {isViewing && (
                        <Text size="md" color="gray" colorLevel={1800} weight="semiBold">
                            {t('viewing')}
                        </Text>
                    )}
                </VersionLabelCell>
            ),
            comment: <OverflowText text={versionProperties?.comment || ''} />,
            createdAt: (
                <StructuredPopover
                    width={250}
                    placement="topRight"
                    sections={[
                        {
                            title: t('createdInSource'),
                            content: dayjs(versionProperties?.createdInSource?.time).format(TIMESTAMP_FORMAT),
                        },
                        {
                            title: t('syncedToDataHub'),
                            content: dayjs(versionProperties?.created?.time).format(TIMESTAMP_FORMAT),
                        },
                    ]}
                >
                    {dayjs(versionProperties?.created?.time).fromNow()}
                </StructuredPopover>
            ),
            menu: (
                <Menu items={items} trigger={['click']}>
                    <Button
                        variant="text"
                        icon={{ icon: DotsThreeVertical, weight: 'bold', size: 'xl', color: 'icon' }}
                        isCircle
                    />
                </Menu>
            ),
        };
    });

    return (
        <Drawer title={t('versionsTitle')} open={open} width="542px" onClose={() => setDrawer?.(undefined)}>
            <Contents>
                <Input
                    label=""
                    placeholder={t('searchPlaceholder')}
                    icon={{ icon: MagnifyingGlass }}
                    value={searchInput}
                    setValue={setSearchInput}
                />
                <Table data={tableData || []} columns={columns} />
                <Pagination
                    itemsPerPage={PAGE_SIZE}
                    currentPage={page}
                    onPageChange={setPage}
                    total={data?.versionSet?.versionsSearch?.total ?? 0}
                    hideOnSinglePage
                />
            </Contents>
        </Drawer>
    );
}
