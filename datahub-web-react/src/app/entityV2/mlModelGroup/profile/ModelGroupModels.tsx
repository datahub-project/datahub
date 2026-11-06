import { Link as AlchemyLink, Heading, Table, Text } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import type { Column } from '@components/components/Table/types';

import { useBaseEntity } from '@app/entityV2/shared/EntityContext';
import { EmptyTab } from '@app/entityV2/shared/components/styled/EmptyTab';
import { InfoItem } from '@app/entityV2/shared/components/styled/InfoItem';
import { notEmpty } from '@app/entityV2/shared/utils';
import { TimestampPopover } from '@app/sharedV2/TimestampPopover';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { Pill } from '@src/alchemy-components/components/Pills';

import { GetMlModelGroupQuery } from '@graphql/mlModelGroup.generated';
import { EntityType } from '@types';

const InfoItemContainer = styled.div<{ justifyContent }>`
    display: flex;
    position: relative;
    justify-content: ${(props) => props.justifyContent};
    padding: 12px 2px 20px 2px;
`;

const InfoItemContent = styled.div`
    padding-top: 8px;
    min-width: 100px;
`;

const NameContainer = styled.div`
    display: flex;
    align-items: center;
`;

const NameLink = styled(Link)`
    font-weight: 700;
    color: inherit;
    font-size: 0.9rem;

    &:hover {
        color: ${(props) => props.theme.colors.textInformation} !important;
    }
`;

const TagContainer = styled.div`
    display: inline-flex;
    margin-left: 0px;
    margin-top: 3px;
    flex-wrap: wrap;
    margin-right: 8px;
    background-color: ${(props) => props.theme.colors.bgSurface};
    gap: 5px;
`;

// alchemy table cells don't wrap by default; descriptions should.
const DescriptionCell = styled.div`
    white-space: normal;
    word-break: break-word;
`;

const ModelsContainer = styled.div`
    width: 100%;
    padding: 20px;
`;

const VersionContainer = styled.div`
    display: flex;
    align-items: center;
`;

const TruncatedDescription = styled.div<{ isExpanded: boolean }>`
    display: -webkit-box;
    -webkit-line-clamp: ${({ isExpanded }) => (isExpanded ? 'unset' : '3')};
    -webkit-box-orient: vertical;
    overflow: hidden;
`;

export default function MLGroupModels() {
    const baseEntity = useBaseEntity<GetMlModelGroupQuery>();
    const entityRegistry = useEntityRegistry();
    const modelGroup = baseEntity?.mlModelGroup;
    const [expandedRows, setExpandedRows] = useState<Set<string>>(new Set());
    const { t } = useTranslation('entity.types');
    const { t: tl } = useTranslation('common.labels');
    const { t: tc } = useTranslation('common.actions');

    const models =
        baseEntity?.mlModelGroup?.incoming?.relationships
            ?.map((relationship) => relationship.entity)
            .filter(notEmpty)
            // eslint-disable-next-line @typescript-eslint/dot-notation
            ?.sort((a, b) => b?.['properties']?.createdTS?.time - a?.['properties']?.createdTS?.time) || [];

    const columns: Column<any>[] = [
        {
            title: tl('name'),
            key: 'name',
            width: '300px',
            render: (record) => (
                <NameContainer>
                    <NameLink to={entityRegistry.getEntityUrl(EntityType.Mlmodel, record.urn)}>
                        {record?.properties?.propertiesName || record?.name}
                    </NameLink>
                </NameContainer>
            ),
        },
        {
            title: t('shared.versionLabel'),
            key: 'version',
            width: '70px',
            render: (record) => (
                <VersionContainer>{record.versionProperties?.version?.versionTag || '-'}</VersionContainer>
            ),
        },
        {
            title: tl('createdAt'),
            key: 'createdAt',
            width: '150px',
            render: (record) => (
                <TimestampPopover timestamp={record.properties?.createdTS?.time} title={tl('createdAt')} showPopover />
            ),
        },
        {
            title: t('mlModel.aliases'),
            key: 'aliases',
            width: '200px',
            render: (record) => {
                const aliases = record.versionProperties?.aliases || [];

                return (
                    <TagContainer>
                        {aliases.map((alias) => (
                            <Pill key={alias.versionTag} label={alias.versionTag} color="blue" clickable={false} />
                        ))}
                    </TagContainer>
                );
            },
        },
        {
            title: t('tab.properties'),
            key: 'properties',
            width: '200px',
            render: (record) => {
                const tags = record.properties?.tags || [];

                return (
                    <TagContainer>
                        {tags.map((tag) => (
                            <Pill key={tag} label={tag} clickable={false} />
                        ))}
                    </TagContainer>
                );
            },
        },
        {
            title: tl('description'),
            key: 'description',
            width: '300px',
            render: (record) => {
                const editableDesc = record.editableProperties?.description;
                const originalDesc = record.description;
                const description = editableDesc || originalDesc;

                if (!description) return '-';

                const isExpanded = expandedRows.has(record.urn);
                const isLong = description.length > 150;

                if (!isLong)
                    return (
                        <DescriptionCell>
                            <Text type="span">{description}</Text>
                        </DescriptionCell>
                    );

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
        <ModelsContainer>
            <Heading type="h3" size="4xl" weight="semiBold">
                {t('mlModelGroup.modelGroupDetails')}
            </Heading>
            <InfoItemContainer justifyContent="left">
                <InfoItem title={tl('createdAt')}>
                    <TimestampPopover timestamp={modelGroup?.properties?.created?.time} title={tl('createdAt')} />
                </InfoItem>
                <InfoItem title={tl('lastModifiedAt')}>
                    <TimestampPopover
                        timestamp={modelGroup?.properties?.lastModified?.time}
                        title={tl('lastModifiedAt')}
                    />
                </InfoItem>
                {modelGroup?.properties?.created?.actor && (
                    <InfoItem title={t('shared.createdBy')}>
                        <InfoItemContent>{modelGroup.properties.created?.actor}</InfoItemContent>
                    </InfoItem>
                )}
            </InfoItemContainer>
            <Heading type="h3" size="4xl" weight="semiBold">
                {t('mlModelGroup.modelsTab')}
            </Heading>
            <Table columns={columns} data={models} rowKey="urn" emptyState={<EmptyTab tab="mlModel" />} isScrollable />
        </ModelsContainer>
    );
}
