import { Pill, Text } from '@components';
import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import ChangeEventComponent from '@app/entityV2/shared/tabs/Dataset/Schema/history/ChangeEvent';
import { resolveActorName } from '@app/entityV2/shared/tabs/Dataset/Schema/history/HistorySidebar.utils';
import { formatTimestamp } from '@app/entityV2/shared/tabs/Dataset/Schema/history/historyUtils';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { ColorOptions } from '@src/alchemy-components/theme/config';

import { ChangeTransaction, DataPlatform } from '@types';

// ─── Shared timeline chrome ───────────────────────────────────────────────────

const ChangeTransactionContainer = styled.div`
    display: flex;
    flex-direction: row;
    width: 100%;
`;

const ChangeTransactionSidebar = styled.div`
    display: flex;
    flex-direction: column;
    width: 2px;
    margin-right: -2px;
    min-height: 100%;
`;

const ChangeTransactionMainContent = styled.div`
    display: flex;
    flex-direction: column;
    width: 100%;
    min-height: 100%;
    padding-bottom: 36px;
`;

const ChangeTransactionTitle = styled.div`
    display: flex;
    align-items: center;
    gap: 4px;
    margin-left: 15px;
`;

const TransactionDateHeader = styled.div`
    display: flex;
    align-items: center;
    justify-content: start;
`;

const ChangeEventCircle = styled.div`
    display: flex;
    align-items: center;
    justify-content: center;
    width: 14px;
    height: 14px;
    border-radius: 50%;
    background-color: ${(props) => props.theme.colors.bgSurface};
    margin-left: -3px;
`;

const InnerEventCircle = styled.div`
    display: flex;
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background-color: ${(props) => props.theme.colors.bgSurface};
`;

const ChangeEventVerticalLine = styled.div`
    width: 2px;
    height: 100%;
    margin-left: 3px;
    background-color: ${(props) => props.theme.colors.bgSurface};
`;

// ─── Version milestone styles ─────────────────────────────────────────────────

const VersionMilestoneCircle = styled.div<{ isCurrent?: boolean }>`
    display: flex;
    align-items: center;
    justify-content: center;
    width: 18px;
    height: 18px;
    border-radius: 50%;
    background: ${({ isCurrent, theme }) => (isCurrent ? theme.colors.borderBrand : theme.colors.bgSurfaceBrand)};
    border: 2px solid ${({ theme }) => theme.colors.borderBrand};
    margin-left: -5px;
    flex-shrink: 0;
`;

const VersionMilestoneInner = styled.div<{ isCurrent?: boolean }>`
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: ${({ isCurrent, theme }) => (isCurrent ? theme.colors.bgSurface : theme.colors.borderBrand)};
`;

const VersionMilestoneCard = styled.div<{ isCurrent?: boolean }>`
    margin-left: 14px;
    margin-top: 2px;
    padding: 10px 14px;
    background: ${({ isCurrent, theme }) =>
        isCurrent ? theme.colors.bgSurfaceBrandHover : theme.colors.bgSurfaceBrand};
    border: 1px solid ${({ theme }) => theme.colors.borderBrand};
    border-left: 3px solid ${({ theme }) => theme.colors.borderBrand};
    border-radius: 0 6px 6px 0;
    display: flex;
    flex-direction: column;
    gap: 4px;
`;

const VersionTagRow = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
`;

const VersionMetaRow = styled.div`
    display: flex;
    align-items: center;
    gap: 10px;
    margin-top: 2px;
`;

/** PUBLISHED reads as success, DEPRECATED as warning, anything else (DRAFT, unknown) as neutral. */
function stageColor(stage?: string | null): ColorOptions {
    if (stage === 'PUBLISHED') return 'green';
    if (stage === 'DEPRECATED') return 'yellow';
    return 'gray';
}

const ViewVersionLink = styled(Link)`
    display: inline-flex;
    align-items: center;
    gap: 4px;
    font-size: 11px;
    font-weight: 600;
    color: ${({ theme }) => theme.colors.textBrand};
    text-decoration: none;
    margin-left: auto;

    &:hover {
        color: ${({ theme }) => theme.colors.textHover};
        text-decoration: underline;
    }
`;

// ─── Types ────────────────────────────────────────────────────────────────────

/** Extra data attached to a timeline entry that represents a version milestone. */
export interface VersionEntry {
    /** GlossaryTerm URN for this version — used for navigation. */
    urn: string;
    /** Human-readable version tag, e.g. "FY2024", "v2". */
    tag: string;
    /** Optional comment explaining what changed in this version. */
    comment?: string | null;
    /** True when this version is the one currently being viewed. */
    isCurrent: boolean;
    /** Whether this version has isLatest=true in the VersionSet. */
    isLatest: boolean;
    /** Lifecycle stage URN last segment, e.g. "DRAFT", "PUBLISHED", "DEPRECATED". */
    lifecycleStage?: string | null;
    /** Absolute path to navigate to this version's entity page. */
    entityPath?: string;
}

export interface ChangeTransactionEntry {
    transaction: ChangeTransaction;
    semanticVersion?: string;
    platform?: DataPlatform;
    nameMap?: Map<string, string>;
    /** When present, this entry renders as a version-creation milestone instead of a change list. */
    versionEntry?: VersionEntry;
    /** In all-versions mode, the version this non-milestone event belongs to. */
    ownerVersion?: VersionEntry;
    /**
     * Client-computed previous description for Documentation ADD events in all-versions mode.
     * Carries the last known description from a prior version so the diff shows what changed
     * between versions rather than an all-green "added" view.
     */
    inheritedPreviousDescription?: string;
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

function lifecycleLabel(stage?: string | null): string | null {
    if (!stage) return null;
    const seg = stage.split(':').pop() ?? stage;
    return seg.charAt(0) + seg.slice(1).toLowerCase();
}

// ─── Version milestone ────────────────────────────────────────────────────────

function VersionMilestoneView({
    transaction,
    versionEntry,
    nameMap,
}: {
    transaction: ChangeTransaction;
    versionEntry: VersionEntry;
    nameMap?: Map<string, string>;
}) {
    const { t } = useTranslation('entity.profile.schema');
    const actorName = resolveActorName(transaction.actor, nameMap);
    const { isCurrent, tag, comment, isLatest, lifecycleStage, entityPath } = versionEntry;
    const stageSegment = lifecycleStage ? (lifecycleStage.split(':').pop() ?? lifecycleStage) : null;

    return (
        <ChangeTransactionContainer>
            <ChangeTransactionSidebar>
                <ChangeEventVerticalLine />
            </ChangeTransactionSidebar>
            <ChangeTransactionMainContent>
                <TransactionDateHeader>
                    <VersionMilestoneCircle isCurrent={isCurrent}>
                        <VersionMilestoneInner isCurrent={isCurrent} />
                    </VersionMilestoneCircle>
                    <ChangeTransactionTitle>
                        <Pill
                            label={formatTimestamp(transaction.timestampMillis)}
                            variant="filled"
                            color="gray"
                            size="sm"
                            clickable={false}
                        />
                        {actorName && (
                            <Text type="span" size="sm" color="textTertiary">
                                {t('historyTransaction.byActor', { actorName })}
                            </Text>
                        )}
                    </ChangeTransactionTitle>
                </TransactionDateHeader>

                <VersionMilestoneCard isCurrent={isCurrent}>
                    <VersionTagRow>
                        <Text type="span" size="sm" weight="semiBold" color="text">
                            {t('versionMilestone.created')}
                        </Text>
                        <Pill
                            label={tag}
                            variant={isCurrent ? 'filled' : 'outline'}
                            color="primary"
                            size="sm"
                            clickable={false}
                        />
                        {isCurrent && (
                            <Text type="span" size="xs" weight="bold" color="textBrand">
                                {t('versionMilestone.viewing')}
                            </Text>
                        )}
                        {entityPath && !isCurrent && (
                            <ViewVersionLink to={entityPath}>
                                {t('versionMilestone.view')} <ArrowSquareOut size={11} />
                            </ViewVersionLink>
                        )}
                    </VersionTagRow>
                    {comment && (
                        <Text type="span" size="sm" color="textSecondary">
                            {comment}
                        </Text>
                    )}
                    <VersionMetaRow>
                        {stageSegment && (
                            <Pill
                                label={lifecycleLabel(stageSegment) ?? ''}
                                variant="outline"
                                color={stageColor(stageSegment)}
                                size="sm"
                                clickable={false}
                            />
                        )}
                        {isLatest && !stageSegment && (
                            <Pill
                                label={t('versionMilestone.latest')}
                                variant="outline"
                                color={stageColor('PUBLISHED')}
                                size="sm"
                                clickable={false}
                            />
                        )}
                    </VersionMetaRow>
                </VersionMilestoneCard>
            </ChangeTransactionMainContent>
        </ChangeTransactionContainer>
    );
}

// ─── Main component ───────────────────────────────────────────────────────────

export default function ChangeTransactionView({
    transaction,
    platform,
    semanticVersion,
    nameMap,
    versionEntry,
    ownerVersion,
    inheritedPreviousDescription,
}: ChangeTransactionEntry) {
    const { t } = useTranslation('entity.profile.schema');

    // Render as a version milestone if version metadata is attached
    if (versionEntry) {
        return <VersionMilestoneView transaction={transaction} versionEntry={versionEntry} nameMap={nameMap} />;
    }

    const actorName = resolveActorName(transaction.actor, nameMap);

    return (
        <ChangeTransactionContainer>
            <ChangeTransactionSidebar>
                <ChangeEventVerticalLine />
            </ChangeTransactionSidebar>
            <ChangeTransactionMainContent>
                <TransactionDateHeader>
                    <ChangeEventCircle>
                        <InnerEventCircle />
                    </ChangeEventCircle>
                    <ChangeTransactionTitle>
                        {platform && <PlatformIcon platform={platform} size={14} />}
                        <Pill
                            label={formatTimestamp(transaction.timestampMillis)}
                            variant="filled"
                            color="gray"
                            size="sm"
                            clickable={false}
                        />
                        {semanticVersion && (
                            <Text type="span" size="sm" weight="semiBold" color="text">{`(${semanticVersion})`}</Text>
                        )}
                        {ownerVersion && (
                            <Pill
                                label={ownerVersion.tag}
                                variant="outline"
                                color="primary"
                                size="sm"
                                clickable={false}
                            />
                        )}
                        {actorName && (
                            <Text type="span" size="sm" color="textTertiary">
                                {t('historyTransaction.byActor', { actorName })}
                            </Text>
                        )}
                    </ChangeTransactionTitle>
                </TransactionDateHeader>
                <div>
                    {transaction?.changes?.map((change) => (
                        <ChangeEventComponent
                            key={`${change.category}-${change.operation}-${change.description}`}
                            changeEvent={change}
                            nameMap={nameMap}
                            inheritedPreviousDescription={inheritedPreviousDescription}
                        />
                    ))}
                </div>
            </ChangeTransactionMainContent>
        </ChangeTransactionContainer>
    );
}
