import { Text } from '@components';
import { CheckCircle } from '@phosphor-icons/react/dist/csr/CheckCircle';
import React, { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import translateFieldPath from '@app/entityV2/dataset/profile/schema/utils/translateFieldPath';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { getNumPromptsCompletedForField } from '@app/entityV2/shared/containers/profile/sidebar/FormInfo/utils';
import { useEntityFormContext } from '@app/entityV2/shared/entityForm/EntityFormContext';

import { SchemaField } from '@types';

const HeaderWrapper = styled(Text).attrs({ type: 'div', size: 'lg' })`
    display: flex;
    justify-content: space-between;
    align-items: center;
`;

const PromptsRemainingText = styled(Text).attrs({
    type: 'span',
    size: 'md',
    weight: 'normal',
    color: 'textSecondary',
})``;

const PromptsCompletedText = styled(Text).attrs({ type: 'span', size: 'md', weight: 'semiBold', color: 'text' })``;

const GreenCheckCircle = styled(CheckCircle).attrs({ size: 16, weight: 'fill' })`
    color: ${(props) => props.theme.colors.iconSuccess};
    vertical-align: -2px;
`;

interface Props {
    field: SchemaField;
    numPrompts: number;
    isExpanded: boolean;
}

export default function DropdownHeader({ field, numPrompts, isExpanded }: Props) {
    const { t } = useTranslation('entity.form');
    const { entityData } = useEntityData();
    const { formUrn } = useEntityFormContext();
    const numPromptsCompletedForField = useMemo(
        () => getNumPromptsCompletedForField(field.fieldPath, entityData, formUrn),
        [entityData, field.fieldPath, formUrn],
    );
    const numPromptsRemaining = numPrompts - numPromptsCompletedForField;

    return (
        <HeaderWrapper>
            <span>{t('fieldLabel', { fieldPath: translateFieldPath(field.fieldPath) })}</span>
            {numPromptsRemaining > 0 && (
                <PromptsRemainingText>{t('promptsRemaining', { count: numPromptsRemaining })}</PromptsRemainingText>
            )}
            {numPromptsRemaining === 0 && !isExpanded && (
                <PromptsCompletedText>
                    <GreenCheckCircle /> {t('promptsCompleted', { count: numPrompts })}
                </PromptsCompletedText>
            )}
        </HeaderWrapper>
    );
}
