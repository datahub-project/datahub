import { Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { useEntityRegistry } from '@app/useEntityRegistry';

import { EntityType } from '@types';

export const EntityTypeLabel = styled.div<{ showBorder?: boolean }>`
    font-size: 14px;
    color: ${(props) => props.theme.colors.textSecondary};
    ${(props) =>
        props.showBorder &&
        `
        border-bottom: 1px solid ${props.theme.colors.border};
        padding-bottom: 2px;
        `}
`;

const SubtypesDescription = styled(Text)`
    margin-left: 8px;
`;

interface Props {
    entityType: EntityType;
}

export default function SectionHeader({ entityType }: Props) {
    const { t } = useTranslation('search');
    const entityRegistry = useEntityRegistry();
    const isDatasetType = entityType === EntityType.Dataset;

    return (
        <EntityTypeLabel showBorder>
            {entityRegistry.getCollectionName(entityType)}
            {isDatasetType && (
                <SubtypesDescription type="span" size="sm" weight="normal" color="textTertiary">
                    {t('autoComplete.datasetsSubtypes')}
                </SubtypesDescription>
            )}
        </EntityTypeLabel>
    );
}
