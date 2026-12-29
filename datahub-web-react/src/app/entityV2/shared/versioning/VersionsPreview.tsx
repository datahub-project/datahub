import { Pill, Text } from '@components';
import { ClockCounterClockwise } from '@phosphor-icons/react/dist/csr/ClockCounterClockwise';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled, { useTheme } from 'styled-components';

import analytics, { EventType } from '@app/analytics';
import { useEntityContext, useEntityData } from '@app/entityV2/shared/EntityContext';
import LifecycleStageBadge from '@app/entityV2/shared/containers/profile/header/LifecycleStageBadge';
import { DrawerType } from '@app/entityV2/shared/types';
import { VersionPill } from '@app/entityV2/shared/versioning/common';
import useVersionSetHead from '@app/entityV2/shared/versioning/useVersionSetHead';
import { getVersionLabel } from '@app/entityV2/shared/versioning/utils';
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

    color: ${(props) => props.theme.colors.text};
    font-size: 14px;
    line-height: 1.2;
`;

const VersionsCount = styled(Pill)`
    line-height: 1.2;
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

const ShowAllButton = styled(Text)`
    cursor: pointer;
`;

const HistoryButton = styled.button`
    display: inline-flex;
    align-items: center;
    margin-left: auto;
    padding: 2px 4px;
    background: none;
    border: none;
    cursor: pointer;
    color: ${(props) => props.theme.colors.textSecondary};
    border-radius: 4px;
    &:hover {
        color: ${(props) => props.theme.colors.text};
        background: ${(props) => props.theme.colors.bgHover};
    }
`;

interface Props {
    versionSet?: VersionSet;
}

export default function VersionsPreview({ versionSet }: Props) {
    const { t } = useTranslation('entity.shared.versioning');
    const { t: tc } = useTranslation('common.actions');
    const theme = useTheme();
    const { urn, entityType, setDrawer } = useEntityContext();

    const { head } = useVersionSetHead(versionSet?.urn);
    const versions = versionSet?.versionsSearch?.searchResults?.map((result) => result.entity) ?? [];
    // Versions are listed newest first and HEAD sorts last, so pin it to the top.
    const entities = head ? [head, ...versions.filter((entity) => entity.urn !== head.urn)] : versions;

    const count = versionSet?.versionsSearch?.count;
    const total = versionSet?.versionsSearch?.total;
    return (
        <Wrapper data-testid="versions-preview-panel">
            <Header size="xl" type="div">
                <Text weight="semiBold">{t('versionsTitle')}</Text>
                {!!total && <VersionsCount label={total.toString()} size="sm" clickable={false} />}
                {setDrawer && (
                    <HistoryButton title={t('viewHistory')} onClick={() => setDrawer(DrawerType.CHANGE_HISTORY)}>
                        <ClockCounterClockwise size={15} />
                    </HistoryButton>
                )}
            </Header>
            <VersionsWrapper>
                {entities.map((entity) => (
                    <VersionPreviewRow key={entity.urn} entity={entity} />
                ))}
            </VersionsWrapper>
            {!!count && !!total && total > count && setDrawer && (
                <Footer>
                    <ShowAllButton
                        size="md"
                        weight="bold"
                        style={{ color: theme.colors.textSecondary }}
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
                    </ShowAllButton>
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
    const theme = useTheme();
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
                    label={getVersionLabel(versionProperties) ?? '<unlabeled>'}
                    isLatest={versionProperties?.isLatest}
                    isHead={versionProperties?.isHead}
                />
                {/* eslint-enable i18next/no-literal-string */}
                {!!versionProperties?.isLatest && (
                    <Text size="md" style={{ color: theme.colors.textSecondary }}>
                        {versionProperties.isSnapshot ? t('latestVersion') : t('latest')}
                    </Text>
                )}
                <LifecycleStageBadge lifecycleStage={status?.lifecycleStage} />
            </VersionPreviewHeader>
            {isViewing && (
                <Text size="md" weight="semiBold" style={{ color: theme.colors.textTertiary }}>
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
