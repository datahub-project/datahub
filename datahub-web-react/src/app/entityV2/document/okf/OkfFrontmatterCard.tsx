import { Button, Icon, Pill, Tooltip } from '@components';
import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import { SealCheck } from '@phosphor-icons/react/dist/csr/SealCheck';
import { Warning } from '@phosphor-icons/react/dist/csr/Warning';
import React, { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { CodeBlock } from '@components/components/CodeBlock';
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

const STATUS_COLORS: Record<string, ColorOptions> = {
    stable: 'green',
    draft: 'yellow',
    deprecated: 'red',
};

const Card = styled.section`
    display: flex;
    flex-direction: column;
    gap: 12px;
    padding: 12px 16px;
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: 8px;
    background: ${(props) => props.theme.colors.bg};
`;

const HeaderRow = styled.div`
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
`;

const Title = styled.span`
    font-size: 12px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: ${(props) => props.theme.colors.textSecondary};
    margin-right: 4px;
`;

const Description = styled.p`
    margin: 0;
    font-size: 14px;
    color: ${(props) => props.theme.colors.text};
    white-space: pre-wrap;
`;

const FooterRow = styled.div`
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 8px;
    font-size: 12px;
    color: ${(props) => props.theme.colors.textTertiary};
`;

const FooterMeta = styled.span`
    font-family: monospace;
    overflow-wrap: anywhere;
`;

const FooterActions = styled.div`
    display: flex;
    align-items: center;
    gap: 4px;
`;

const SourceLink = styled.a`
    display: inline-flex;
    align-items: center;
    gap: 4px;
    color: ${(props) => props.theme.colors.hyperlinks};
    font-size: 12px;

    &:hover {
        text-decoration: underline;
    }
`;

type Props = {
    okfProperties?: OkfProperties | null;
};

function getBundleLabel(okfProperties: OkfProperties): string | undefined {
    const { bundle, conceptId } = okfProperties;
    let bundleName = bundle?.location;
    try {
        if (bundle?.location) bundleName = new URL(bundle.location).pathname.replace(/^\/+/, '');
    } catch {
        // Not a URL: show the location as written.
    }
    const root = bundle?.rootPath && bundle.rootPath !== '.' ? bundle.rootPath : undefined;
    const parts = [bundleName, root, conceptId].filter(Boolean);
    return parts.length ? parts.join(' / ') : undefined;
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
    const footerMeta = [
        getBundleLabel(okfProperties),
        bundle?.okfVersion && t('document.okf.version', { version: bundle.okfVersion }),
        shortenCommit(revision?.commit) || revision?.ref,
    ]
        .filter(Boolean)
        .join(' · ');

    return (
        <Card data-testid="okf-frontmatter-card" aria-label={t('document.okf.title')}>
            <HeaderRow>
                <Title>{t('document.okf.title')}</Title>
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
            </HeaderRow>

            {description && <Description>{description}</Description>}

            {entries.length > 0 && expanded && <OkfEntriesTable entries={entries} dataTestId="okf-frontmatter-table" />}

            {showRaw && (
                <CodeBlock
                    code={okfProperties.raw}
                    language="yaml"
                    isReadOnly
                    showLineNumbers={false}
                    data-testid="okf-raw-yaml"
                />
            )}

            <FooterRow>
                <FooterMeta data-testid="okf-footer-meta">{footerMeta}</FooterMeta>
                <FooterActions>
                    {entries.length > OKF_COLLAPSE_THRESHOLD && (
                        <Button variant="text" size="sm" onClick={() => setUserExpanded(!expanded)}>
                            {expanded
                                ? t('document.okf.hideFields')
                                : t('document.okf.showFields', { count: entries.length })}
                        </Button>
                    )}
                    <Button variant="text" size="sm" onClick={() => setShowRaw((value) => !value)}>
                        {showRaw ? t('document.okf.hideRawYaml') : t('document.okf.viewRawYaml')}
                    </Button>
                    {sourceUrl && (
                        <SourceLink href={sourceUrl} target="_blank" rel="noopener noreferrer">
                            {t('document.okf.viewSource')}
                            <Icon icon={ArrowSquareOut} size="sm" />
                        </SourceLink>
                    )}
                </FooterActions>
            </FooterRow>
        </Card>
    );
}
