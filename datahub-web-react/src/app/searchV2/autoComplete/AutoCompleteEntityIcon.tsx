import React from 'react';

import { IconStyleType } from '@app/entityV2/Entity';
import { getPlatformName } from '@app/entityV2/shared/utils';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity } from '@types';

// Inline in the autocomplete row header beside the platform names, so the logo sits flush
// without the shared icon's tile padding.
const INLINE_ICON_STYLES = { padding: 0 };

type Props = {
    entity: Entity;
};

const AutoCompleteEntityIcon = ({ entity }: Props) => {
    const entityRegistry = useEntityRegistry();

    const genericEntityProps = entityRegistry.getGenericEntityProperties(entity.type, entity);
    const platform = genericEntityProps?.platform;
    const platformLogoUrl = platform?.properties?.logoUrl;
    const platformName = getPlatformName(platform);
    return (
        (platformLogoUrl && (
            <PlatformIcon platform={platform} size={16} alt={platformName || ''} styles={INLINE_ICON_STYLES} />
        )) ||
        entityRegistry.getIcon(entity.type, 12, IconStyleType.ACCENT)
    );
};

export default AutoCompleteEntityIcon;
