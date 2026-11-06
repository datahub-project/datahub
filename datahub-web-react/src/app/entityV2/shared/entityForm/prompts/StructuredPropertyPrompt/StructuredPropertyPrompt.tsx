import { Button, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import StructuredPropertyInput from '@app/entityV2/shared/components/styled/StructuredProperty/StructuredPropertyInput';
import CompletedPromptAuditStamp from '@app/entityV2/shared/entityForm/prompts/StructuredPropertyPrompt/CompletedPromptAuditStamp';
import useStructuredPropertyPrompt from '@app/entityV2/shared/entityForm/prompts/StructuredPropertyPrompt/useStructuredPropertyPrompt';
import usePromptCompletionInfo from '@app/entityV2/shared/entityForm/prompts/usePromptCompletionInfo';

import { FormPrompt, SchemaField, SubmitFormPromptInput } from '@types';

const PromptWrapper = styled.div<{ displayBulkStyles?: boolean }>`
    display: flex;
    justify-content: space-between;
    height: min-content;
    ${(props) => props.displayBulkStyles && `color: ${props.theme.colors.textOnFillDefault};`}
`;

const PromptTitle = styled(Text).attrs({ type: 'div', size: 'lg', weight: 'semiBold', lineHeight: 'sm' })``;

const RequiredText = styled(Text).attrs({ type: 'span', size: 'sm', color: 'textError' })`
    margin-left: 4px;
`;

export const PromptSubTitle = styled(Text).attrs({ type: 'div', size: 'md', weight: 'medium' })`
    line-height: 18px;
    margin-top: 4px;
`;

const InputSection = styled.div`
    margin-top: 8px;
    display: flex;
`;

const StyledButton = styled(Button)`
    margin-top: 16px;
`;

const PromptInputWrapper = styled.div`
    flex: 1;
    margin-right: 8px;
`;

interface Props {
    promptNumber?: number;
    prompt: FormPrompt;
    submitResponse: (input: SubmitFormPromptInput, onSuccess: () => void) => void;
    field?: SchemaField;
    optimisticCompletedTimestamp?: number | null;
}

export default function StructuredPropertyPrompt({
    promptNumber,
    prompt,
    submitResponse,
    field,
    optimisticCompletedTimestamp,
}: Props) {
    const { t } = useTranslation('entity.form');
    const { t: tc } = useTranslation('common.actions');
    const {
        hasEdited,
        selectedValues,
        selectSingleValue,
        toggleSelectedValue,
        submitStructuredPropertyResponse,
        updateSelectedValues,
    } = useStructuredPropertyPrompt({ prompt, submitResponse, field });
    const { isComplete, completedByName, completedByTime } = usePromptCompletionInfo({
        prompt,
        field,
        optimisticCompletedTimestamp,
    });

    const structuredProperty = prompt.structuredPropertyParams?.structuredProperty;
    if (!structuredProperty) return null;

    const { displayName, description } = structuredProperty.definition;
    const showSaveButton = hasEdited && selectedValues.length > 0;
    const showConfirmButton = !hasEdited && !isComplete && selectedValues.length > 0;

    return (
        <>
            <PromptWrapper>
                <PromptInputWrapper>
                    <PromptTitle>
                        {promptNumber !== undefined && t('promptNumberPrefix', { number: promptNumber })}
                        {displayName}
                        {prompt.required && <RequiredText>{t('required')}</RequiredText>}
                    </PromptTitle>
                    {description && <PromptSubTitle>{description}</PromptSubTitle>}
                    <InputSection>
                        <StructuredPropertyInput
                            structuredProperty={structuredProperty}
                            selectedValues={selectedValues}
                            selectSingleValue={selectSingleValue}
                            toggleSelectedValue={toggleSelectedValue}
                            updateSelectedValues={updateSelectedValues}
                        />
                    </InputSection>
                </PromptInputWrapper>
                {isComplete && !hasEdited && (
                    <CompletedPromptAuditStamp completedByName={completedByName} completedByTime={completedByTime} />
                )}
            </PromptWrapper>
            {(showSaveButton || showConfirmButton) && (
                <StyledButton onClick={submitStructuredPropertyResponse}>
                    {showSaveButton ? tc('save') : tc('confirm')}
                </StyledButton>
            )}
        </>
    );
}
