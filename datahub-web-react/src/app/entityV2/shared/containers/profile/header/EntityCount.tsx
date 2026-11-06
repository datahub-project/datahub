import { Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { formatNumber } from '@app/sharedV2/formatNumber';

const EntityCountText = styled(Text).attrs({ type: 'span', size: 'sm', weight: 'normal', color: 'textTertiary' })`
    display: inline-block;
`;

interface Props {
    entityCount?: number;
    displayAssetsText?: boolean;
}

function EntityCount(props: Props) {
    const { t } = useTranslation('entity.shared.containers');
    const { entityCount, displayAssetsText } = props;

    return (
        <EntityCountText className="entityCount">
            {displayAssetsText
                ? t('entityCount.asset', { count: entityCount ?? 0, formattedCount: formatNumber(entityCount ?? 0) })
                : t('entityCount.entity', { count: entityCount ?? 0, formattedCount: formatNumber(entityCount ?? 0) })}
        </EntityCountText>
    );
}

export default EntityCount;
