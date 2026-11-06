import React, { useState } from 'react';

import SharedPlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { getPlatformName } from '@src/app/entityV2/shared/utils';
import { DataPlatform } from '@src/types.generated';

// The caller (DefaultEntityIcon) draws the circular surface, so the logo renders bare inside it.
const BARE_ICON_STYLES = { padding: 0, background: 'transparent' };

interface Props {
    platform: DataPlatform;
    size: number;
}

export function PlatformIcon({ platform, size }: Props) {
    const [isBrokenPlatformLogoUrl, setIsBrokenPlatformLogoUrl] = useState<boolean>(false);
    const platformLogoUrl = platform?.properties?.logoUrl;
    const platformName = getPlatformName(platform) || '';

    return platformLogoUrl && !isBrokenPlatformLogoUrl ? (
        <SharedPlatformIcon
            platform={platform}
            size={size}
            alt={platformName}
            styles={BARE_ICON_STYLES}
            onError={() => setIsBrokenPlatformLogoUrl(true)}
        />
    ) : null;
}
