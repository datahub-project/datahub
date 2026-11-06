import { Link as AlchemyLink, EmptyState, Heading, Table } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import type { Column } from '@components/components/Table/types';

import { useBaseEntity } from '@app/entityV2/shared/EntityContext';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { GetMlModelQuery } from '@graphql/mlModel.generated';
import { EntityType, MlModelGroup } from '@types';

const TabContent = styled.div`
    padding: 16px;
`;

const VerticalStack = styled.div`
    display: flex;
    flex-direction: column;
    gap: 24px;
    width: 100%;
`;

// alchemy table cells don't wrap by default; descriptions should.
const DescriptionCell = styled.div`
    white-space: normal;
    word-break: break-word;
`;

const TruncatedDescription = styled.div<{ isExpanded: boolean }>`
    display: -webkit-box;
    -webkit-line-clamp: ${({ isExpanded }) => (isExpanded ? 'unset' : '3')};
    -webkit-box-orient: vertical;
    overflow: hidden;
`;

export default function MLModelGroupsTab() {
    const baseEntity = useBaseEntity<GetMlModelQuery>();
    const model = baseEntity?.mlModel;
    const entityRegistry = useEntityRegistry();
    const [expandedRows, setExpandedRows] = useState<Set<string>>(new Set());
    const { t } = useTranslation('entity.types');
    const { t: tl } = useTranslation('common.labels');
    const { t: tc } = useTranslation('common.actions');
    const { t: ta } = useTranslation('alchemy');

    const propertyTableColumns: Column<MlModelGroup>[] = [
        {
            title: t('group.name'),
            key: 'name',
            render: (record) => {
                const { name } = record;
                return (
                    <div data-testid={`model-group-name-${record.properties?.name || name}`}>
                        <Link to={entityRegistry.getEntityUrl(EntityType.MlmodelGroup, record.urn)}>
                            {record.properties?.name || name}
                        </Link>
                    </div>
                );
            },
        },
        {
            title: tl('description'),
            key: 'description',
            render: (record) => {
                const editableDesc = record.editableProperties?.description;
                const originalDesc = record.description;
                const description = editableDesc || originalDesc;

                if (!description) return '-';

                const isExpanded = expandedRows.has(record.urn);
                const isLong = description.length > 150;

                if (!isLong) return <DescriptionCell>{description}</DescriptionCell>;

                return (
                    <DescriptionCell>
                        <TruncatedDescription isExpanded={isExpanded}>{description}</TruncatedDescription>
                        <AlchemyLink
                            onClick={() => {
                                const newExpanded = new Set(expandedRows);
                                if (isExpanded) {
                                    newExpanded.delete(record.urn);
                                } else {
                                    newExpanded.add(record.urn);
                                }
                                setExpandedRows(newExpanded);
                            }}
                        >
                            {isExpanded ? tc('showLess') : tc('readMore')}
                        </AlchemyLink>
                    </DescriptionCell>
                );
            },
        },
    ];

    return (
        <TabContent>
            <VerticalStack>
                <Heading type="h3" size="4xl" weight="semiBold">
                    {t('group.namePlural')}
                </Heading>
                <Table<MlModelGroup>
                    data-testid="mlmodel-groups-table"
                    columns={propertyTableColumns}
                    data={(model?.properties?.groups as MlModelGroup[] | undefined) ?? []}
                    rowKey="urn"
                    emptyState={<EmptyState title={ta('noData')} size="sm" />}
                    isScrollable
                />
            </VerticalStack>
        </TabContent>
    );
}
