import { Text } from '@components';
import React, { useCallback, useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useUserContext } from '@app/context/useUserContext';
import { ALLOWED_RELATED_ASSET_TYPES, categorizeUrns } from '@app/document/utils/documentUtils';
import { AddRelatedEntityDropdown } from '@app/entityV2/document/summary/AddRelatedEntityDropdown';
import RelatedEntityPill from '@app/entityV2/document/summary/RelatedEntityPill';

import {
    AndFilterInput,
    DocumentRelatedAsset,
    DocumentRelatedDocument,
    Entity,
    EntityType,
    FilterOperator,
} from '@types';

// Document is appended separately since it's handled via relatedDocuments and is not
// in ALLOWED_RELATED_ASSET_TYPES.
const ALLOWED_ENTITY_TYPES: EntityType[] = [...Object.values(ALLOWED_RELATED_ASSET_TYPES), EntityType.Document];

// Default filter to exclude unpublished documents. For entity types without a "state"
// field, the backend should ignore or gracefully skip this filter.
const DEFAULT_FILTERS: AndFilterInput[] = [
    {
        and: [
            {
                field: 'state',
                condition: FilterOperator.Equal,
                negated: true,
                values: ['UNPUBLISHED'],
            },
        ],
    },
];

const Divider = styled.div`
    border-top: 1px solid ${(props) => props.theme.colors.border};
`;

const Section = styled.div`
    display: flex;
    flex-direction: column;
    gap: 4px;
`;

const SectionHeader = styled.div`
    display: flex;
    justify-content: space-between;
    align-items: center;
`;

const PillList = styled.div`
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
`;

interface RelatedSectionProps {
    relatedAssets?: DocumentRelatedAsset[];
    relatedDocuments?: DocumentRelatedDocument[];
    documentUrn: string;
    onAddEntities: (assetUrns: string[], documentUrns: string[]) => Promise<void>;
    onRemoveEntity?: (urn: string) => Promise<void>;
    canEdit?: boolean;
}

export const RelatedSection: React.FC<RelatedSectionProps> = ({
    relatedAssets,
    relatedDocuments,
    documentUrn,
    onAddEntities,
    onRemoveEntity,
    canEdit = true,
}) => {
    const { t } = useTranslation('entity.types');
    const userContext = useUserContext();

    const allRelatedEntities: Entity[] = useMemo(
        () => [
            ...(relatedAssets?.map((ra) => ra.asset as Entity) || []),
            ...(relatedDocuments?.map((rd) => rd.document as Entity) || []),
        ],
        [relatedAssets, relatedDocuments],
    );

    const existingUrns = useMemo(
        () =>
            new Set([
                ...(relatedAssets?.map((ra) => ra.asset.urn) || []),
                ...(relatedDocuments?.map((rd) => rd.document.urn) || []),
            ]),
        [relatedAssets, relatedDocuments],
    );

    const viewUrn = userContext?.localState?.selectedViewUrn || undefined;

    const handleConfirmAdd = useCallback(
        async (selectedUrns: string[]) => {
            const { assetUrns, documentUrns } = categorizeUrns(selectedUrns);
            await onAddEntities(assetUrns, documentUrns);
        },
        [onAddEntities],
    );

    return (
        <>
            <Divider />
            <Section>
                <SectionHeader>
                    <Text size="sm" weight="bold" color="text">
                        {t('document.relatedTitle')}
                    </Text>
                    {canEdit && (
                        <AddRelatedEntityDropdown
                            entityTypes={ALLOWED_ENTITY_TYPES}
                            existingUrns={existingUrns}
                            documentUrn={documentUrn}
                            onConfirm={handleConfirmAdd}
                            placeholder={t('document.findRelatedPlaceholder')}
                            defaultFilters={DEFAULT_FILTERS}
                            viewUrn={viewUrn}
                            initialSelectedUrns={Array.from(existingUrns)}
                        />
                    )}
                </SectionHeader>
                <PillList>
                    {allRelatedEntities.length > 0 ? (
                        allRelatedEntities.map((entity) => (
                            <RelatedEntityPill
                                key={entity.urn}
                                entity={entity}
                                onRemove={canEdit && onRemoveEntity ? () => onRemoveEntity(entity.urn) : undefined}
                            />
                        ))
                    ) : (
                        <Text size="sm" color="textTertiary">
                            {t('document.addRelatedEmpty')}
                        </Text>
                    )}
                </PillList>
            </Section>
        </>
    );
};
