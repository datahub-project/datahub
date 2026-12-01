import { Text, Tooltip } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { LinkWrapper } from '@app/sharedV2/LinkWrapper';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { DataPlatform, EntityType } from '@types';

const PlatformContainer = styled.div<{ noRightMargin?: boolean }>`
    margin-right: ${(props) => (props.noRightMargin ? '0px' : '8px')};
`;

const PlatformName = styled(Text)`
    word-break: break-word;
`;

type Props = {
    platform: DataPlatform;
    externalUrl?: string;
    noRightMargin?: boolean;
};

export const AssertionPlatformAvatar = ({ platform, externalUrl, noRightMargin }: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    const entityRegistry = useEntityRegistry();
    const platformName = entityRegistry.getDisplayName(EntityType.DataPlatform, platform);
    return (
        <Tooltip
            title={t('profile.runByPlatform', {
                platformName,
            })}
        >
            <PlatformContainer noRightMargin={noRightMargin}>
                <LinkWrapper to={externalUrl} target="_blank" onClick={(e) => e.stopPropagation()}>
                    {(platform.properties?.logoUrl && (
                        <PlatformIcon platform={platform} size={16} alt={platformName} />
                    )) || (
                        <PlatformName type="span" color="text" size="inherit">
                            {platformName}
                        </PlatformName>
                    )}
                </LinkWrapper>
            </PlatformContainer>
        </Tooltip>
    );
};
