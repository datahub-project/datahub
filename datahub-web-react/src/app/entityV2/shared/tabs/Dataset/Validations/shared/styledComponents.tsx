import { Icon } from '@components';
import { Check } from '@phosphor-icons/react/dist/csr/Check';
import { Clock } from '@phosphor-icons/react/dist/csr/Clock';
import { WarningCircle } from '@phosphor-icons/react/dist/csr/WarningCircle';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React from 'react';
import styled from 'styled-components';

import { IconProps } from '@components/components/Icon/types';

const StatusIcon = styled(Icon)`
    margin-right: 4px;
    margin-left: 4px;
`;

type StatusIconProps = Omit<IconProps, 'icon' | 'color' | 'size'>;

export const StyledCheckOutlined = (props: StatusIconProps) => (
    <StatusIcon icon={Check} color="green" size="lg" {...props} />
);

export const StyledCloseOutlined = (props: StatusIconProps) => <StatusIcon icon={X} color="red" size="lg" {...props} />;

export const StyledExclamationOutlined = (props: StatusIconProps) => (
    <StatusIcon icon={WarningCircle} color="yellow" size="lg" {...props} />
);

export const StyledClockCircleOutlined = (props: StatusIconProps) => (
    <StatusIcon icon={Clock} color="iconDisabled" size="lg" {...props} />
);
