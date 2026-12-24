import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { filterForAssetBadge } from '@app/entityV2/shared/containers/profile/header/utils';
import { mapStructuredPropertyToPropertyRow } from '@app/entityV2/shared/tabs/Properties/useStructuredProperties';
import { getStructuredPropertyValue } from '@app/entityV2/shared/utils';
import HoverCardAttributionDetails from '@app/sharedV2/propagation/HoverCardAttributionDetails';
import { Pill, Text, Tooltip } from '@src/alchemy-components';
import { getDisplayName } from '@src/app/govern/structuredProperties/utils';
import { StructuredProperties } from '@src/types.generated';

export const MAX_PROP_BADGE_WIDTH = 150;

const StyledTooltip = styled(Tooltip)`
    .alchemy-floating-overlay-inner {
        border-radius: 8px;
        box-shadow: ${(props) => props.theme.colors.shadowSm};
    }
`;

const TooltipContainer = styled.div`
    display: flex;
    flex-direction: column;
    gap: 16px;
`;

const ValueContainer = styled.div`
    gap: 4px;
`;

const BadgeContainer = styled.div`
    max-width: ${MAX_PROP_BADGE_WIDTH}px;
    display: flex;
`;

interface Props {
    structuredProperties?: StructuredProperties | null;
    platformUrn?: string | null;
    /** Raise the tooltip when the badge itself sits inside another overlay (e.g. the entity hover card). */
    zIndex?: number;
}

const StructuredPropertyBadge = ({ structuredProperties, platformUrn, zIndex }: Props) => {
    const { t } = useTranslation('entity.shared.containers');
    const badgeStructuredProperty = structuredProperties?.properties?.find((prop) =>
        filterForAssetBadge(prop, platformUrn),
    );

    const propRow = badgeStructuredProperty ? mapStructuredPropertyToPropertyRow(badgeStructuredProperty) : undefined;

    if (!badgeStructuredProperty) return null;

    const attribution = propRow?.values[0]?.attribution;
    const propertyValue = propRow?.values[0]?.value;
    const relatedDescription = propRow?.structuredProperty?.definition?.allowedValues?.find(
        (v) => getStructuredPropertyValue(v.value) === propertyValue,
    )?.description;

    const BadgeTooltip = () => {
        return (
            <TooltipContainer>
                <Text color="gray" weight="semiBold">
                    {getDisplayName(badgeStructuredProperty.structuredProperty)}
                </Text>
                <ValueContainer>
                    <Text color="gray" size="sm" weight="bold">
                        {t('structuredPropertyBadge.valueLabel')}
                    </Text>
                    <Text color="gray">{propertyValue}</Text>
                </ValueContainer>
                {relatedDescription && (
                    <ValueContainer>
                        <Text color="gray" size="sm" weight="bold">
                            {t('structuredPropertyBadge.descriptionLabel')}
                        </Text>
                        <Text color="gray">{relatedDescription}</Text>
                    </ValueContainer>
                )}
                {attribution && <HoverCardAttributionDetails propagationDetails={{ attribution }} />}
            </TooltipContainer>
        );
    };

    return (
        <StyledTooltip
            showArrow={false}
            title={<BadgeTooltip />}
            overlayInnerStyle={{ width: 250, padding: 16 }}
            zIndex={zIndex}
        >
            <BadgeContainer>
                <Pill label={propRow?.values[0]?.value?.toString() || ''} size="sm" color="primary" clickable={false} />
            </BadgeContainer>
        </StyledTooltip>
    );
};

export default StructuredPropertyBadge;
