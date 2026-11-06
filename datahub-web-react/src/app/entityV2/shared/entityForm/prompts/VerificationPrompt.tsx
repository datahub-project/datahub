import { Button, Divider, toast } from '@components';
import React, { useEffect, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useEntityContext, useMutationUrn } from '@app/entityV2/shared/EntityContext';
import { PromptWrapper } from '@app/entityV2/shared/entityForm/prompts/Prompt';

import { useVerifyFormMutation } from '@graphql/form.generated';

const ContentWrapper = styled.div`
    display: flex;
    flex-direction: column;
    justify-content: center;
    align-items: center;
    font-size: 16px;
    font-weight: 600;
`;

const VerifyButton = styled(Button)`
    justify-content: center;
    margin-top: 16px;
    width: 60%;
    max-width: 600px;
    font-size: 16px;
    font-weight: 600;
    height: auto;
`;

interface Props {
    formUrn: string;
    associatedUrn?: string;
}

export default function VerificationPrompt({ formUrn, associatedUrn }: Props) {
    const { t } = useTranslation('entity.form');
    const urn = useMutationUrn();
    const { refetch, refetchForms } = useEntityContext();
    const [verifyFormMutation] = useVerifyFormMutation();

    function verifyForm() {
        verifyFormMutation({ variables: { input: { entityUrn: associatedUrn || urn || '', formUrn } } })
            .then(() => {
                refetch();
                refetchForms?.();
            })
            .catch(() => {
                toast.error(t('verifyError'));
            });
    }

    const verificationPrompt = useRef<HTMLDivElement>(null);
    useEffect(() => {
        verificationPrompt.current?.scrollIntoView({
            behavior: 'smooth',
            block: 'start',
            inline: 'nearest',
        });
    }, []);

    return (
        <>
            <Divider />
            <PromptWrapper ref={verificationPrompt}>
                <ContentWrapper>
                    <span>{t('verificationComplete')}</span>
                    <VerifyButton variant="filled" onClick={verifyForm}>
                        {t('verifyResponses')}
                    </VerifyButton>
                </ContentWrapper>
            </PromptWrapper>
        </>
    );
}
