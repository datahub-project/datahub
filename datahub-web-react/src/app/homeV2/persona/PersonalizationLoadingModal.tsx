import { Modal, Progress } from 'antd';
import React, { useCallback, useContext, useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import OnboardingContext from '@app/onboarding/OnboardingContext';

const ModalStyle = styled(Modal)`
    .ant-modal-container {
        border-radius: 8px;
        border: 1px solid ${(props) => props.theme.colors.border};
        border-bottom: unset;
    }

    .ant-modal-body {
        padding: 0;
    }
`;

const ProgressStyle = styled(Progress)`
    .ant-progress-rail {
        border-radius: 12px;
        vertical-align: bottom;
    }

    .ant-progress-track {
        border-radius: 12px;
        background-color: ${(props) => props.theme.colors.buttonFillBrand};
        height: 4px !important;
    }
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
            wrapClassName="popup-modal"
            centered
            closable={false}
            maskStyle={modalMaskStyle}
        >
            <ModalContent>{t('personalizationModal.loadingText')}</ModalContent>
            <ProgressStyle percent={percent} showInfo={false} />
        </ModalStyle>
    );
}
