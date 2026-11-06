import { Modal } from '@components';
import React, { useCallback, useContext, useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import OnboardingContext from '@app/onboarding/OnboardingContext';

// This modal has no title or footer, so hide the alchemy Modal's header bar.
const ModalStyle = styled(Modal)`
    &&&& .ant-modal-content {
        border-radius: 8px;
        border: 1px solid ${(props) => props.theme.colors.border};
        border-bottom: unset;
    }

    &&&& .ant-modal-header {
        display: none;
    }

    &&&& .ant-modal-body {
        padding: 0;
    }
`;

const ProgressTrack = styled.div`
    width: 100%;
    height: 4px;
    margin-top: 8px;
    border-radius: 12px;
    background-color: ${(props) => props.theme.colors.bg};
    overflow: hidden;
`;

const ProgressFill = styled.div<{ $percent: number }>`
    width: ${(props) => props.$percent}%;
    height: 100%;
    border-radius: 12px;
    background-color: ${(props) => props.theme.colors.buttonFillBrand};
    transition: width 0.3s ease;
`;

const ModalContent = styled.span`
    font-weight: 700;
    display: flex;
    justify-content: center;
    color: ${(props) => props.theme.colors.text};
    padding: 25px 0 0;
    font-size: 16px;
`;

const modalMaskStyle = {
    backgroundColor: 'var(--theme-overlayLight)',
};

export default function PersonalizationLoadingModal() {
    const { t } = useTranslation('home.v2');
    const { isUserInitializing, setIsUserInitializing } = useContext(OnboardingContext);
    const [percent, setPercent] = React.useState(0);

    const increaseProgress = useCallback(
        (intervalId: NodeJS.Timeout) => {
            const newPercent = Math.min(percent + 20, 100);
            setPercent(newPercent);
            if (newPercent === 100) {
                clearInterval(intervalId);
                setIsUserInitializing(false);
            }
        },
        [percent, setIsUserInitializing],
    );

    useEffect(() => {
        const intervalId = setInterval(() => increaseProgress(intervalId), 1000);
        return () => clearInterval(intervalId);
    }, [increaseProgress]);

    return (
        <ModalStyle
            open={isUserInitializing}
            footer={null}
            title={null}
            closable={false}
            wrapClassName="popup-modal"
            centered
            maskStyle={modalMaskStyle}
        >
            <ModalContent>{t('personalizationModal.loadingText')}</ModalContent>
            <ProgressTrack role="progressbar" aria-valuenow={percent} aria-valuemin={0} aria-valuemax={100}>
                <ProgressFill $percent={percent} />
            </ProgressTrack>
        </ModalStyle>
    );
}
