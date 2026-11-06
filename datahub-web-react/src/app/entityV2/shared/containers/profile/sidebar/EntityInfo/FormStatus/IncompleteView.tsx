import { Button } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import {
    CTAWrapper,
    FlexWrapper,
    GrayWarningCircle,
    PurpleSealCheck,
    StyledReadFilled,
    Title,
} from '@app/entityV2/shared/containers/profile/sidebar/EntityInfo/FormStatus/components';
import OptionalPromptsRemaining from '@app/entityV2/shared/containers/profile/sidebar/FormInfo/OptionalPromptsRemaining';
import RequiredPromptsRemaining from '@app/entityV2/shared/containers/profile/sidebar/FormInfo/RequiredPromptsRemaining';

const StyledButton = styled(Button)`
    width: 100%;
    margin-top: 12px;
    font-size: 14px;
    display: flex;
    align-items: center;
    justify-content: center;
`;

interface Props {
    showVerificationStyles: boolean;
    numOptionalPromptsRemaining: number;
    numRequiredPromptsRemaining: number;
    isUserAssigned: boolean;
    openFormModal?: () => void;
}

export default function IncompleteView({
    showVerificationStyles,
    numOptionalPromptsRemaining,
    numRequiredPromptsRemaining,
    isUserAssigned,
    openFormModal,
}: Props) {
    const { t } = useTranslation('entity.shared.containers');
    return (
        <CTAWrapper shouldDisplayBackground={isUserAssigned}>
            <FlexWrapper>
                {isUserAssigned && (
                    <>{showVerificationStyles ? <PurpleSealCheck /> : <StyledReadFilled addLineHeight />}</>
                )}
                {!isUserAssigned && <GrayWarningCircle />}
                <div>
                    <Title>
                        {showVerificationStyles
                            ? t('sidebar.formInfo.awaitingVerificationTitle')
                            : t('sidebar.formInfo.awaitingDocumentationTitle')}
                    </Title>
                    {isUserAssigned && (
                        <>
                            {t('sidebar.formInfo.assignedBodyText')}
                            <RequiredPromptsRemaining numRemaining={numRequiredPromptsRemaining} />
                            <OptionalPromptsRemaining numRemaining={numOptionalPromptsRemaining} />
                        </>
                    )}
                </div>
            </FlexWrapper>
            {!!openFormModal && isUserAssigned && (
                <StyledButton variant="filled" onClick={openFormModal}>
                    {showVerificationStyles
                        ? t('sidebar.formInfo.completeVerificationButton')
                        : t('sidebar.formInfo.completeDocumentationButton')}
                </StyledButton>
            )}
        </CTAWrapper>
    );
}
