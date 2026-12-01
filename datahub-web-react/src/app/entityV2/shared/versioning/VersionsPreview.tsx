import { Button, Pill, Text } from '@components';
import { ClockCounterClockwise } from '@phosphor-icons/react/dist/csr/ClockCounterClockwise';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import analytics, { EventType } from '@app/analytics';
import { useEntityContext, useEntityData } from '@app/entityV2/shared/EntityContext';
import LifecycleStageBadge from '@app/entityV2/shared/containers/profile/header/LifecycleStageBadge';
import { DrawerType } from '@app/entityV2/shared/types';
import { VersionPill } from '@app/entityV2/shared/versioning/common';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity, VersionSet } from '@types';

const Wrapper = styled.div`
    display: flex;
    flex-direction: column;
    gap: 4px;

    min-width: 200px;
`;

const Header = styled(Text)`
    display: flex;
    align-items: center;
    justify-content: start;
    gap: 6px;
    margin-bottom: 8px;
    width: 100%;
`;

const VersionsWrapper = styled.div`
    display: flex;
    flex-direction: column;
`;

const Footer = styled.div`
    display: flex;
    justify-content: end;
    padding: 4px 0;
`;

const HistoryButton = styled(Button)`
    margin-left: auto;
`;

interface Props {
    versionSet?: VersionSet;
}

export default function VersionsPreview({ versionSet }: Props) {
    const { t } = useTranslation('entity.shared.versioning');
    const { t: tc } = useTranslation('common.actions');
    const { urn, entityType, setDrawer } = useEntityContext();

    const count = versionSet?.versionsSearch?.count;
    const total = versionSet?.versionsSearch?.total;
    return (
        <Wrapper data-testid="versions-preview-panel">
            <Header size="md" color="text" type="div">
                <Text weight="semiBold">{t('versionsTitle')}</Text>
                {!!total && <Pill label={total.toString()} size="sm" clickable={false} />}
                {setDrawer && (
                    <HistoryButton
                        variant="text"
                        color="gray"
                        size="sm"
                        icon={{ icon: ClockCounterClockwise }}
                        title={t('viewHistory')}
                        aria-label={t('viewHistory')}
                        onClick={() => setDrawer(DrawerType.CHANGE_HISTORY)}
                    />
                )}
            </Header>
            <VersionsWrapper>
                {versionSet?.versionsSearch?.searchResults?.map((result) => (
                    <VersionPreviewRow entity={result.entity} />
                ))}
            </VersionsWrapper>
            {!!count && !!total && total > count && setDrawer && (
                <Footer>
                    <Button
                        variant="text"
                        color="gray"
                        onClick={() => {
                            analytics.event({
                                type: EventType.ShowAllVersionsEvent,
                                assetUrn: urn,
                                versionSetUrn: versionSet?.urn,
                                entityType,
                                numVersions: total,
                                uiLocation: 'preview',
                            });
                            setDrawer(DrawerType.VERSIONS);
                        }}
                    >
                        {tc('viewAll')}
                    </Button>
                </Footer>
            )}
        </Wrapper>
    );
}

const VersionPreviewEntry = styled.div<{ isViewing: boolean }>`
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding: 8px;

    ${(props) => props.isViewing && `background: ${props.theme.colors.bgSelectedSubtle}`};
`;

const VersionPreviewHeader = styled.span`
    display: flex;
    align-items: center;
    gap: 8px;
`;

interface VersionPreviewRowProps {
    entity: Entity;
}

function VersionPreviewRow({ entity }: VersionPreviewRowProps) {
    const { t } = useTranslation('entity.shared.versioning');
    const { t: tc } = useTranslation('common.actions');
    const entityRegistry = useEntityRegistry();
    const { urn: entityProfileUrn } = useEntityData();

    const genericProps = entityRegistry.getGenericEntityProperties(entity.type, entity);
    const versionProperties = genericProps?.versionProperties;
    const status = genericProps?.status;

    const isViewing = entity.urn === entityProfileUrn;
    return (
        <VersionPreviewEntry isViewing={isViewing}>
            <VersionPreviewHeader>
                {/* eslint-disable i18next/no-literal-string -- (untranslated-text) programmatic placeholder token, not natural-language UI */}
                <VersionPill
                    label={versionProperties?.version?.versionTag ?? '<unlabeled>'}
                    isLatest={versionProperties?.isLatest}
                />
                {/* eslint-enable i18next/no-literal-string */}
                {!!versionProperties?.isLatest && (
                    <Text size="md" color="textSecondary">
                        {t('latest')}
                    </Text>
                )}
                <LifecycleStageBadge lifecycleStage={status?.lifecycleStage} />
            </VersionPreviewHeader>
            {isViewing && (
                <Text size="md" weight="semiBold" color="textTertiary">
                    {t('viewing')}
                </Text>
            )}
            {!isViewing && (
                <Link to={entityRegistry.getEntityUrl(entity.type, entity.urn)}>
                    <Text size="md" color="primary" weight="semiBold">
                        {tc('view')}
                    </Text>
                </Link>
            )}
        </VersionPreviewEntry>
    );
}
