import { Button, Icon, Link, Pill, Text, Tooltip, typography } from '@components';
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
    buildOkfSourceUrl,
    getLatestOkfVerification,
    getOkfTableEntries,
    isOkfStale,
    parseOkfFrontmatter,
    shortenCommit,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';
import { toLocalDateString } from '@app/sharedV2/time/timeUtils';

import { OkfProperties } from '@types';

const OkfRawYaml = lazy(() => import('@app/entityV2/document/okf/OkfRawYaml'));

const STATUS_COLORS: Record<string, ColorOptions> = {
    stable: 'green',
    draft: 'yellow',
    deprecated: 'red',
};

const Card = styled.section`
    display: flex;
    flex-direction: column;
    gap: 12px;
    padding: 16px;
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: 8px;
    background: ${(props) => props.theme.colors.bg};
`;

const Header = styled.div`
    display: flex;
    flex-direction: column;
    gap: 8px;
`;

const Title = styled(Text)`
    color: ${(props) => props.theme.colors.textSecondary};
`;

const Pills = styled.div`
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
`;

const Description = styled(Text)`
    color: ${(props) => props.theme.colors.text};
    white-space: pre-wrap;
`;

const Footer = styled.div`
    display: flex;
    flex-direction: column;
    gap: 4px;
    padding-top: 12px;
    border-top: 1px solid ${(props) => props.theme.colors.border};
`;

const FooterMeta = styled(Text)`
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    column-gap: 6px;
    row-gap: 2px;
    color: ${(props) => props.theme.colors.textTertiary};
`;

const MetaCode = styled.code`
    font-family: ${typography.fonts.mono};
    font-size: ${typography.fontSizes.sm};
    color: ${(props) => props.theme.colors.textSecondary};
    overflow-wrap: anywhere;
`;

const FooterActions = styled.div`
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    column-gap: 16px;
    row-gap: 4px;
    margin-left: -8px;
`;

const SourceLink = styled(Link)`
    display: inline-flex;
    align-items: center;
    gap: 4px;
    padding: 0 8px;
    font-size: ${typography.fontSizes.md};
    line-height: ${typography.lineHeights.md};
`;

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
    const entries = useMemo(
        () => getOkfTableEntries(parseOkfFrontmatter(okfProperties?.frontmatter)),
        [okfProperties?.frontmatter],
    );
    // Only the user's choice is state: the default follows the data, which may arrive after the first render.
    const [userExpanded, setUserExpanded] = useState<boolean>();
    const expanded = userExpanded ?? entries.length <= OKF_COLLAPSE_THRESHOLD;
    const [showRaw, setShowRaw] = useState(false);

    // An okfProperties aspect without `raw` means the document is not (or no longer) an OKF concept.
    if (!okfProperties?.raw) return null;

    const { status, staleAfter, description, bundle, conceptId, revision } = okfProperties;
    const stale = isOkfStale(staleAfter);
    const verification = getLatestOkfVerification(okfProperties.verified);
    let verifiedLabel: string | undefined;
    if (verification) {
        verifiedLabel = verification.at
            ? t('document.okf.verifiedByOn', { actor: verification.by, date: toLocalDateString(verification.at) })
            : t('document.okf.verifiedBy', { actor: verification.by });
    }
    const sourceUrl = buildOkfSourceUrl(bundle, conceptId, revision);
    const bundleName = getBundleName(okfProperties);
    const commit = shortenCommit(revision?.commit) || revision?.ref;
    const metaItems: { key: string; node: React.ReactNode }[] = [];
    if (bundleName) metaItems.push({ key: 'bundle', node: <span>{bundleName}</span> });
    if (conceptId) metaItems.push({ key: 'concept', node: <MetaCode>{conceptId}</MetaCode> });
    if (bundle?.okfVersion) {
        metaItems.push({
            key: 'version',
            node: <span>{t('document.okf.version', { version: bundle.okfVersion })}</span>,
        });
    }
    if (commit) metaItems.push({ key: 'commit', node: <MetaCode>{commit}</MetaCode> });

    return (
        <Card data-testid="okf-frontmatter-card" aria-label={t('document.okf.title')}>
            <Header>
                <Title size="sm" weight="semiBold">
                    {t('document.okf.title')}
                </Title>
                <Pills>
                    {status && (
                        <Pill
                            label={status}
                            size="sm"
                            variant="filled"
                            color={STATUS_COLORS[status.toLowerCase()] ?? 'gray'}
                            dataTestId="okf-status-pill"
                        />
                    )}
                    {stale && staleAfter && (
                        <Tooltip title={t('document.okf.staleSince', { date: toLocalDateString(staleAfter) })}>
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
                    {verifiedLabel && (
                        <Pill
                            label={verifiedLabel}
                            size="sm"
                            variant="outline"
                            color="blue"
                            leftIcon={SealCheck}
                            dataTestId="okf-verified-pill"
                        />
                    )}
                </Pills>
            </Header>

            {description && <Description size="md">{description}</Description>}

            {entries.length > 0 && expanded && <OkfEntriesTable entries={entries} dataTestId="okf-frontmatter-table" />}

            {showRaw && (
                <Suspense fallback={null}>
                    <OkfRawYaml raw={okfProperties.raw} />
                </Suspense>
            )}

            <Footer>
                {metaItems.length > 0 && (
                    <FooterMeta type="div" size="sm" data-testid="okf-footer-meta">
                        {metaItems.map((item, index) => (
                            <React.Fragment key={item.key}>
                                {/* eslint-disable-next-line i18next/no-literal-string -- decorative separator */}
                                {index > 0 && <span aria-hidden>·</span>}
                                {item.node}
                            </React.Fragment>
                        ))}
                    </FooterMeta>
                )}
                <FooterActions>
                    {entries.length > OKF_COLLAPSE_THRESHOLD && (
                        <Button variant="text" size="md" onClick={() => setUserExpanded(!expanded)}>
                            {expanded
                                ? t('document.okf.hideFields')
                                : t('document.okf.showFields', { count: entries.length })}
                        </Button>
                    )}
                    <Button variant="text" size="md" onClick={() => setShowRaw((value) => !value)}>
                        {showRaw ? t('document.okf.hideRawYaml') : t('document.okf.viewRawYaml')}
                    </Button>
                    {sourceUrl && (
                        <SourceLink href={sourceUrl}>
                            {t('document.okf.viewSource')}
                            <Icon icon={ArrowSquareOut} size="md" />
                        </SourceLink>
                    )}
                </FooterActions>
            </Footer>
        </Card>
    );
}
