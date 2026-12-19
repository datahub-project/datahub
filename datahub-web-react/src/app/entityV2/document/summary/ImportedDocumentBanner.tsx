import { Alert, Icon, Link, Text } from '@components';
import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { getImportedDocumentSource } from '@app/entityV2/document/importedDocument.utils';

import { Document } from '@types';

const Details = styled.div`
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    column-gap: 12px;
    row-gap: 4px;
`;

const SourceLink = styled(Link)`
    display: inline-flex;
    align-items: center;
    gap: 4px;
    white-space: nowrap;
`;

type Props = {
    document: Document | null | undefined;
};

/**
 * Read-only notice for documents a repository import keeps in sync: names the source, links to the file and
 * shows the revision it was synced at. Renders nothing for documents that aren't imported.
 */
export function ImportedDocumentBanner({ document }: Props) {
    const { t } = useTranslation('entity.types');
    const source = getImportedDocumentSource(document);
    if (!source) return null;

    const sourceLabel = source.label || t('document.sourceSystemFallback');
    const syncedFrom = source.revision
        ? t('document.imported.syncedFromAt', { source: sourceLabel, revision: source.revision })
        : t('document.imported.syncedFrom', { source: sourceLabel });

    return (
        <Alert
            variant="info"
            data-testid="imported-document-banner"
            title={t('document.imported.bannerTitle', { source: sourceLabel })}
            description={
                <Details>
                    <Text size="sm" type="span">
                        {syncedFrom}
                    </Text>
                    {source.url && (
                        <SourceLink href={source.url} data-testid="imported-document-source-link">
                            <Text size="sm" weight="semiBold" type="span">
                                {t('document.imported.viewIn', { source: sourceLabel })}
                            </Text>
                            <Icon icon={ArrowSquareOut} size="md" />
                        </SourceLink>
                    )}
                </Details>
            }
        />
    );
}
