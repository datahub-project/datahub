import { Button, Card, Divider, Pill, Text, Tooltip, spacing } from '@components';
import React, { Suspense, lazy, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import {
    OkfActorPill,
    OkfEntriesTable,
    OkfLeadingItem,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.components';
import { useOkfReferences } from '@app/entityV2/document/okf/OkfFrontmatterCard.hooks';
import {
    buildOkfSourceUrl,
    formatOkfDate,
    getOkfActorName,
    getOkfStaleness,
    getOkfTableEntries,
    getOkfVerification,
    parseOkfFrontmatter,
    shortenCommit,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';
import { ErrorBoundary } from '@app/sharedV2/ErrorHandling/ErrorBoundary';

import { OkfProperties } from '@types';

const OkfRawYaml = lazy(() => import('@app/entityV2/document/okf/OkfRawYaml'));

const Body = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.sm};
`;

const Pills = styled.div`
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: ${spacing.xxsm};
`;

// Divider ships with antd's 24px vertical margin; the card's gap already spaces it.
const SectionDivider = styled(Divider)`
    margin: 0;
`;

const Footer = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.xsm};
`;

// Text buttons carry 12px of horizontal padding at size sm; pull the row back so the labels line up
// with the content above.
const FooterActions = styled.div`
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    margin-left: -12px;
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

function openInNewTab(url: string) {
    window.open(url, '_blank', 'noopener,noreferrer');
}

// If the highlighter chunk fails to load, show the YAML as plain text instead of losing the page.
function RawYamlFallback({ raw }: { raw: string }) {
    return (
        <PreservedLines type="pre" size="sm" color="text" data-testid="okf-raw-yaml">
            {raw}
        </PreservedLines>
    );
}

type Props = {
    okfProperties?: OkfProperties | null;
    /** Set where the page already shows the OKF description elsewhere (the About section). */
    hideDescription?: boolean;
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

export default function OkfFrontmatterCard({ okfProperties, hideDescription }: Props) {
    const { t } = useTranslation('entity.types');
    const frontmatter = useMemo(() => parseOkfFrontmatter(okfProperties?.frontmatter), [okfProperties?.frontmatter]);
    const entries = useMemo(() => getOkfTableEntries(frontmatter), [frontmatter]);
    const [showRaw, setShowRaw] = useState(false);
    // The document's own id and concept path name this page, so they aren't links.
    const ownIds = useMemo(
        () => [frontmatter.id, okfProperties?.conceptId].filter((id): id is string => typeof id === 'string'),
        [frontmatter.id, okfProperties?.conceptId],
    );
    const references = useOkfReferences(entries, okfProperties?.bundle, ownIds);

    // An okfProperties aspect without `raw` means the document is not (or no longer) an OKF concept.
    if (!okfProperties?.raw) return null;

    const { description, bundle, conceptId, revision } = okfProperties;
    const staleness = getOkfStaleness(okfProperties.staleAfter, frontmatter);
    let staleTooltip: string | undefined;
    if (staleness.state === 'stale') {
        staleTooltip = t('document.okf.staleSince', { date: formatOkfDate(staleness.staleAfter) });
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

    const leadingItems: OkfLeadingItem[] = verification?.current
        ? [
              {
                  key: 'verified-by',
                  label: t('document.okf.verifiedBy'),
                  dataTestId: 'okf-verified',
                  content: (
                      <OkfActorPill
                          actor={verification.stamp.by}
                          role={{
                              name: t('document.okf.verifiedOnLabel'),
                              description: formatOkfDate(verification.stamp.at),
                          }}
                          dataTestId="okf-verifier"
                      />
                  ),
              },
          ]
        : [];

    // The OKF status is shown next to the native Status in the summary properties row, not here.
    const showVerifiedStale = !!verification && !verification.current;
    const pills = (
        <Pills>
            {staleTooltip && (
                <Tooltip title={staleTooltip}>
                    <span>
                        <Pill
                            label={t('document.okf.stale')}
                            size="sm"
                            variant="filled"
                            color="yellow"
                            clickable={false}
                            dataTestId="okf-stale-pill"
                        />
                    </span>
                </Tooltip>
            )}
            {verification && !verification.current && (
                <Tooltip
                    title={t('document.okf.verifiedStaleTooltip', {
                        actor: getOkfActorName(verification.stamp.by),
                        verifiedDate: formatOkfDate(verification.stamp.at),
                        generatedDate: generatedAt ? formatOkfDate(generatedAt) : '',
                    })}
                >
                    <span>
                        <Pill
                            label={t('document.okf.verifiedStale')}
                            size="sm"
                            variant="filled"
                            color="yellow"
                            clickable={false}
                            dataTestId="okf-verified-stale-pill"
                        />
                    </span>
                </Tooltip>
            )}
        </Pills>
    );

    return (
        <Card
            title={t('document.okf.title')}
            pill={staleTooltip || showVerifiedStale ? pills : undefined}
            isCardClickable={false}
            size="sm"
            width="100%"
            dataTestId="okf-frontmatter-card"
        >
            <Body>
                {description && !hideDescription && (
                    <PreservedLines size="sm" color="text">
                        {description}
                    </PreservedLines>
                )}

                {(entries.length > 0 || leadingItems.length > 0) && (
                    <OkfEntriesTable
                        entries={entries}
                        references={references}
                        leadingItems={leadingItems}
                        dataTestId="okf-frontmatter-table"
                    />
                )}

                {showRaw && (
                    <ErrorBoundary fallback={() => <RawYamlFallback raw={okfProperties.raw ?? ''} />}>
                        <Suspense fallback={null}>
                            <OkfRawYaml raw={okfProperties.raw} />
                        </Suspense>
                    </ErrorBoundary>
                )}

                <SectionDivider />

                <Footer>
                    {footerMeta && (
                        <FooterMeta size="sm" color="textTertiary" data-testid="okf-footer-meta">
                            {footerMeta}
                        </FooterMeta>
                    )}
                    <FooterActions>
                        <Button variant="text" size="sm" onClick={() => setShowRaw((value) => !value)}>
                            {showRaw ? t('document.okf.hideRawYaml') : t('document.okf.viewRawYaml')}
                        </Button>
                        {sourceUrl && (
                            <Button
                                variant="text"
                                size="sm"
                                onClick={() => openInNewTab(sourceUrl)}
                                data-testid="okf-view-source"
                            >
                                {t('document.okf.viewSource')}
                            </Button>
                        )}
                    </FooterActions>
                </Footer>
            </Body>
        </Card>
    );
}
