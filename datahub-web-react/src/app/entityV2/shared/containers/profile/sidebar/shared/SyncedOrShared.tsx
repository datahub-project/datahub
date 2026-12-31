import { Icon, Pill, Popover } from '@components';
import { ArrowsLeftRight } from '@phosphor-icons/react/dist/csr/ArrowsLeftRight';
import React, { useState } from 'react';
import { Trans, useTranslation } from 'react-i18next';
import styled from 'styled-components';
import { v4 as uuidv4 } from 'uuid';

import SyncedOrSharedTooltip from '@app/entityV2/shared/containers/profile/sidebar/shared/SyncedOrSharedTooltip';
import { LabelText } from '@app/entityV2/shared/containers/profile/sidebar/shared/styledComponents';
import { ActionType, getRelativeTimeStatus } from '@app/entityV2/shared/containers/profile/sidebar/shared/utils';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { toRelativeTimeString } from '@app/sharedV2/time/timeUtils';

import { DataPlatform, Maybe } from '@types';

const DetailsContainer = styled.div`
    display: flex;
    gap: 5px;
    flex-direction: column;
    justify-content: center;
    padding: 5px 8px;
    background-color: ${(props) => props.theme.colors.bgSurface};
    border-radius: 8px;
`;

const SyncIcon = styled.div`
    color: ${(props) => props.theme.colors.icon};
    display: flex;
    align-items: center;
    justify-content: center;
`;

const DetailRow = styled.div`
    display: flex;
    gap: 6px;
    align-items: center;
    flex-wrap: wrap;
`;

const SyncedSharedText = styled.span`
    color: ${(props) => props.theme.colors.text};
    font-weight: 700;
    font-size: 12px;
`;

interface Props {
    labelText: string;
    time: number;
    platformName?: string;
    platform?: Maybe<DataPlatform> | undefined;
    type: ActionType;
}

const SyncedOrShared = ({ labelText, time, platformName, platform, type }: Props) => {
    const { t } = useTranslation('entity.shared.containers');
    const pillColor = getRelativeTimeStatus(time);
    // The visible text stays the row's accessible name; the open card describes it, the way a tooltip would.
    const [cardId] = useState(() => `synced-or-shared-${uuidv4()}`);
    const cardTitle =
        type === ActionType.SYNC
            ? t('sidebar.syncedOrShared.hoverCard.syncTitle')
            : t('sidebar.syncedOrShared.hoverCard.shareTitle');

    return (
        <Popover
            showArrow={false}
            placement="bottomLeft"
            ariaLabel={cardTitle}
            content={
                <SyncedOrSharedTooltip
                    id={cardId}
                    type={type}
                    time={time}
                    platformName={platformName}
                    platform={platform}
                />
            }
        >
            <DetailsContainer tabIndex={0} aria-describedby={cardId}>
                <DetailRow>
                    <SyncIcon>
                        <Icon icon={ArrowsLeftRight} size="lg" color="inherit" />
                    </SyncIcon>
                    <SyncedSharedText>{labelText}</SyncedSharedText>
                </DetailRow>
                <DetailRow>
                    <Pill label={toRelativeTimeString(time) || ''} variant="filled" color={pillColor} size="sm" />
                    {!!platform && (
                        <Trans
                            t={t}
                            i18nKey="sidebar.syncedOrShared.fromPlatform"
                            values={{ platformName }}
                            components={{
                                icon: <PlatformIcon platform={platform} size={16} />,
                                text: <LabelText />,
                            }}
                        />
                    )}
                </DetailRow>
            </DetailsContainer>
        </Popover>
    );
};

export default SyncedOrShared;
