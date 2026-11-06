import { toast } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useEntityContext, useMutationUrn } from '@app/entityV2/shared/EntityContext';
import StructuredPropertyPrompt from '@app/entityV2/shared/entityForm/prompts/StructuredPropertyPrompt/StructuredPropertyPrompt';

import { useSubmitFormPromptMutation } from '@graphql/form.generated';
import { FormPromptType, FormPrompt as PromptEntity, SchemaField, SubmitFormPromptInput } from '@types';

export const PromptWrapper = styled.div`
    background-color: ${(props) => props.theme.colors.bg};
    border-radius: 8px;
    padding: 24px;
    margin-bottom: 8px;
`;

interface Props {
    promptNumber?: number;
    prompt: PromptEntity;
    field?: SchemaField;
    associatedUrn?: string;
}

export default function Prompt({ promptNumber, prompt, field, associatedUrn }: Props) {
    const { t } = useTranslation('entity.form');
    const [optimisticCompletedTimestamp, setOptimisticCompletedTimestamp] = useState<number | null>(null);
    const urn = useMutationUrn();
    const { refetch, refetchForms } = useEntityContext();
    const [submitFormPrompt] = useSubmitFormPromptMutation();

    function submitResponse(input: SubmitFormPromptInput, onSuccess: () => void) {
        submitFormPrompt({ variables: { urn: associatedUrn || urn, input } })
            .then(() => {
                onSuccess();
                setOptimisticCompletedTimestamp(Date.now());
                refetch();
                refetchForms?.();
            })
            .catch(() => {
                toast.error(t('submitError'));
            });
    }

    return (
        <PromptWrapper>
            {prompt.type === FormPromptType.StructuredProperty && (
                <StructuredPropertyPrompt
                    key={prompt.id}
                    promptNumber={promptNumber}
                    prompt={prompt}
                    submitResponse={submitResponse}
                    optimisticCompletedTimestamp={optimisticCompletedTimestamp}
                />
            )}
            {prompt.type === FormPromptType.FieldsStructuredProperty && (
                <StructuredPropertyPrompt
                    key={prompt.id}
                    promptNumber={promptNumber}
                    prompt={prompt}
                    submitResponse={submitResponse}
                    field={field}
                    optimisticCompletedTimestamp={optimisticCompletedTimestamp}
                />
            )}
        </PromptWrapper>
    );
}
