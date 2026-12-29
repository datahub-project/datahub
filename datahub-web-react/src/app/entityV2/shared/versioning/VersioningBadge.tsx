import { Popover } from '@components';
import { Space } from 'antd';
import React from 'react';

import { PillStyleProps } from '@components/components/Pills/types';

import VersionsPreview from '@app/entityV2/shared/versioning/VersionsPreview';
import { VersionPill } from '@app/entityV2/shared/versioning/common';
import { getVersionLabel } from '@app/entityV2/shared/versioning/utils';

import { VersionProperties } from '@types';

interface Props {
    versionProperties?: VersionProperties;
    showPopover: boolean;
    className?: string;
}

export default function VersioningBadge({
    showPopover,
    versionProperties,
    className,
    ...props
}: Props & Partial<PillStyleProps>) {
    const label = getVersionLabel(versionProperties);
    if (!versionProperties || !label) {
        return null;
    }

    return (
        <Popover content={showPopover && <VersionsPreview versionSet={versionProperties.versionSet ?? undefined} />}>
            <Space>
                <VersionPill
                    {...props}
                    label={label}
                    isLatest={versionProperties.isLatest}
                    isHead={versionProperties.isHead}
                    clickable={showPopover}
                    className={className}
                />
            </Space>
        </Popover>
    );
}
