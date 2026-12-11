import { Camera } from '@phosphor-icons/react/dist/csr/Camera';
import React from 'react';
import { useTranslation } from 'react-i18next';

import LineageControlIcon from '@app/lineageV3/controls/legacy/LineageControlIcon';
import { StyledPanelButton } from '@app/lineageV3/controls/legacy/StyledPanelButton';
import useDownloadLineageScreenshot from '@app/lineageV3/controls/useDownloadLineageScreenshot';

type Props = {
    showExpandedText: boolean;
    isExpanded: boolean;
};

export default function DownloadLineageScreenshotButton({ showExpandedText, isExpanded }: Props) {
    const { t } = useTranslation('lineage');
    const downloadScreenshot = useDownloadLineageScreenshot();

    return (
        <StyledPanelButton $showText={isExpanded} onClick={downloadScreenshot}>
            <LineageControlIcon icon={Camera} color="icon" />
            {showExpandedText ? t('controls.screenshotButton.label') : null}
        </StyledPanelButton>
    );
}
