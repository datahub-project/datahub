import { Button, Icon, Link, Pill, Text, Tooltip, radius, spacing } from '@components';
import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import { SealCheck } from '@phosphor-icons/react/dist/csr/SealCheck';
import { Warning } from '@phosphor-icons/react/dist/csr/Warning';
import React, { Suspense, lazy, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import type { ColorOptions } from '@components/theme/config';

import { OkfEntriesTable } from '@app/entityV2/document/okf/OkfFrontmatterCard.components';
import {
    OKF_COLLAPSE_THRESHOLD,
    OKF_DEFAULT_STATUS,
    buildOkfSourceUrl,
    getOkfStaleness,
    getOkfTableEntries,
    getOkfVerification,
    parseOkfFrontmatter,
    shortenCommit,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';
import { ErrorBoundary } from '@app/sharedV2/ErrorHandling/ErrorBoundary';
import { toLocalDateString } from '@app/sharedV2/time/timeUtils';

import { OkfProperties } from '@types';

const OkfRawYaml = lazy(() => import('@app/entityV2/document/okf/OkfRawYaml'));

const STATUS_COLORS = new Map<string, ColorOptions>([
    ['stable', 'green'],
    ['draft', 'yellow'],
    ['deprecated', 'red'],
]);

const Card = styled.section`
    display: flex;
    flex-direction: column;
    gap: ${spacing.sm};
    padding: ${spacing.md};
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: ${radius.md};
    background: ${(props) => props.theme.colors.bg};
`;

const Stack = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.xsm};
`;

const Pills = styled.div`
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: ${spacing.xxsm};
`;

const Footer = styled(Stack)`
    gap: ${spacing.xxsm};
    padding-top: ${spacing.sm};
    border-top: 1px solid ${(props) => props.theme.colors.border};
`;

const FooterActions = styled.div`
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    column-gap: ${spacing.md};
    row-gap: ${spacing.xxsm};
`;

// Frontmatter descriptions often come from YAML block scalars, so keep their line breaks.
const PreservedLines = styled(Text)`
    white-space: pre-wrap;
    overflow-wrap: anywhere;
`;

// Concept ids and bundle paths have no spaces; let them break rather than overflow the card.
const FooterMeta = styled(Text)`
    overflow-wrap: anywhere;
`;

const SourceLink = styled(Link)`
    display: inline-flex;
    align-items: center;
    gap: ${spacing.xxsm};
`;

// If the highlighter chunk fails to load, show the YAML as plain text instead of losing the page.
function RawYamlFallback({ raw }: { raw: string }) {
    return (
        <PreservedLines type="pre" size="md" color="text" data-testid="okf-raw-yaml">
            {raw}
        </PreservedLines>
    );
}

type Props = {
    okfProperties?: OkfProperties | null;
};

function getBundleName(okfProperties: OkfProperties): string | undefined {
    const { bundle } = okfProperties;
    if (!bundle?.location) return undefined;
    let name = bundle.location;
    try {
        name = new URL(bundle.location).pathname.replace(/^\/+/, '');
    } catch {
        // Not a URL: show the location as written.
    }
    return bundle.rootPath && bundle.rootPath !== '.' ? `${name}/${bundle.rootPath}` : name;
}

export default function OkfFrontmatterCard({ okfProperties }: Props) {
    const { t } = useTranslation('entity.types');
    const frontmatter = useMemo(() => parseOkfFrontmatter(okfProperties?.frontmatter), [okfProperties?.frontmatter]);
    const entries = useMemo(() => getOkfTableEntries(frontmatter), [frontmatter]);
    // Only the user's choice is state: the default follows the data, which may arrive after the first render.
    const [userExpanded, setUserExpanded] = useState<boolean>();
    const expanded = userExpanded ?? entries.length <= OKF_COLLAPSE_THRESHOLD;
    const [showRaw, setShowRaw] = useState(false);

    // An okfProperties aspect without `raw` means the document is not (or no longer) an OKF concept.
    if (!okfProperties?.raw) return null;

    const { description, bundle, conceptId, revision } = okfProperties;
    // OKF defines `stable` as the default when a concept declares no status.
    const status = okfProperties.status || OKF_DEFAULT_STATUS;
    const staleness = getOkfStaleness(okfProperties.staleAfter, frontmatter);
    let staleTooltip: string | undefined;
    if (staleness.state === 'stale') {
        staleTooltip = t('document.okf.staleSince', { date: toLocalDateString(staleness.staleAfter) });
    } else if (staleness.state === 'unreadable') {
        staleTooltip = t('document.okf.staleUnreadable', { value: staleness.rawValue });
    }
    const generatedAt = okfProperties.generated?.at;
    const verification = getOkfVerification(okfProperties.verified, generatedAt);
    const sourceUrl = buildOkfSourceUrl(bundle, conceptId, revision);
    const bundleName = getBundleName(okfProperties);
    const commit = shortenCommit(revision?.commit) || revision?.ref;
    const footerMeta = [
        bundleName,
        conceptId,
        bundle?.okfVersion && t('document.okf.version', { version: bundle.okfVersion }),
        commit,
    ]
        .filter(Boolean)
        .join(' · ');

    return (
        <Card data-testid="okf-frontmatter-card" aria-label={t('document.okf.title')}>
            <Stack>
                <Text size="sm" weight="semiBold" color="textSecondary">
                    {t('document.okf.title')}
                </Text>
                <Pills>
                    <Pill
                        label={status}
                        size="sm"
                        variant="filled"
                        color={STATUS_COLORS.get(status.toLowerCase()) ?? 'gray'}
                        dataTestId="okf-status-pill"
                    />
                    {staleTooltip && (
                        <Tooltip title={staleTooltip}>
                            <Pill
                                label={t('document.okf.stale')}
                                size="sm"
                                variant="filled"
                                color="yellow"
                                leftIcon={Warning}
                                dataTestId="okf-stale-pill"
                            />
                        </Tooltip>
                    )}
                    {verification?.current && (
                        <Pill
                            label={t('document.okf.verifiedByOn', {
                                actor: verification.stamp.by,
                                date: toLocalDateString(verification.stamp.at),
                            })}
                            size="sm"
                            variant="outline"
                            color="blue"
                            leftIcon={SealCheck}
                            dataTestId="okf-verified-pill"
                        />
                    )}
                    {verification && !verification.current && generatedAt && (
                        <Tooltip
                            title={t('document.okf.verifiedStaleTooltip', {
                                actor: verification.stamp.by,
                                verifiedDate: toLocalDateString(verification.stamp.at),
                                generatedDate: toLocalDateString(generatedAt),
                            })}
                        >
                            <Pill
                                label={t('document.okf.verifiedStale')}
                                size="sm"
                                variant="outline"
                                color="yellow"
                                leftIcon={SealCheck}
                                dataTestId="okf-verified-stale-pill"
                            />
                        </Tooltip>
                    )}
                </Pills>
            </Stack>

            {description && (
                <PreservedLines size="md" color="text">
                    {description}
                </PreservedLines>
            )}

            {entries.length > 0 && expanded && <OkfEntriesTable entries={entries} dataTestId="okf-frontmatter-table" />}

            {showRaw && (
                <ErrorBoundary fallback={() => <RawYamlFallback raw={okfProperties.raw ?? ''} />}>
                    <Suspense fallback={null}>
                        <OkfRawYaml raw={okfProperties.raw} />
                    </Suspense>
                </ErrorBoundary>
            )}

            <Footer>
                {footerMeta && (
                    <FooterMeta size="sm" color="textTertiary" data-testid="okf-footer-meta">
                        {footerMeta}
                    </FooterMeta>
                )}
                <FooterActions>
                    {entries.length > OKF_COLLAPSE_THRESHOLD && (
                        <Button variant="link" size="md" onClick={() => setUserExpanded(!expanded)}>
                            {expanded
                                ? t('document.okf.hideFields')
                                : t('document.okf.showFields', { count: entries.length })}
                        </Button>
                    )}
                    <Button variant="link" size="md" onClick={() => setShowRaw((value) => !value)}>
                        {showRaw ? t('document.okf.hideRawYaml') : t('document.okf.viewRawYaml')}
                    </Button>
                    {sourceUrl && (
                        <SourceLink href={sourceUrl}>
                            <Text type="span" size="md">
                                {t('document.okf.viewSource')}
                            </Text>
                            <Icon icon={ArrowSquareOut} size="md" />
                        </SourceLink>
                    )}
                </FooterActions>
            </Footer>
        </Card>
    );
}
