import { Popover } from '@components';
import { CheckCircle } from '@phosphor-icons/react/dist/csr/CheckCircle';
import { WarningCircle } from '@phosphor-icons/react/dist/csr/WarningCircle';
import React from 'react';
import styled from 'styled-components';

import HealthPopover from '@app/previewV2/HealthPopover';
import { isHealthy, isUnhealthy } from '@app/sharedV2/health/healthUtils';

import { Health } from '@types';

const IconContainer = styled.div`
    display: flex;
    align-items: center;
`;

const UnhealthyIcon = styled(WarningCircle)`
    color: ${(props) => props.theme.colors.textError};
    font-size: 20px;
`;

const HealthyIcon = styled(CheckCircle)`
    color: ${(props) => props.theme.colors.textSuccess};
    font-size: 20px;
`;

const popoverStyles = {
    zIndex: 1200,
};

interface Props {
    urn: string;
    health: Health[];
    baseUrl: string;
    className?: string;
    isSnapshot?: boolean;
}

const HealthIcon = ({ urn, health, baseUrl, className, isSnapshot }: Props) => {
    let icon: JSX.Element;
    if (isUnhealthy(health)) {
        icon = <UnhealthyIcon weight="regular" />;
    } else if (isHealthy(health)) {
        icon = <HealthyIcon weight="regular" />;
    } else {
        return null;
    }

    return (
        <Popover
            content={<HealthPopover health={health} baseUrl={baseUrl} isSnapshot={isSnapshot} />}
            placement="bottom"
            showArrow={false}
            overlayStyle={popoverStyles}
        >
            <IconContainer className={className} data-testid={`${urn}-health-icon`}>
                {icon}
            </IconContainer>
        </Popover>
    );
};

export default HealthIcon;
