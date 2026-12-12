import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it } from 'vitest';

import { ImportedDocumentBanner } from '@app/entityV2/document/summary/ImportedDocumentBanner';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { Document, DocumentSourceType } from '@types';

const GITHUB_URL = 'https://github.com/acme/handbook/blob/main/docs/onboarding.md';

function renderBanner(document: Partial<Document>) {
    return render(
        <MockedProvider mocks={[]}>
            <TestPageContainer>
                <ImportedDocumentBanner document={document as Document} />
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('ImportedDocumentBanner', () => {
    it('names the source, links to the file and shows the synced commit', () => {
        renderBanner({
            info: {
                source: { sourceType: DocumentSourceType.Native, externalUrl: GITHUB_URL },
            },
            okfProperties: { raw: 'title: Onboarding', revision: { commit: '0123456789abcdef' } },
        } as any);

        expect(screen.getByText(/This document is synced from GitHub/)).toBeInTheDocument();
        expect(screen.getByText('Synced from GitHub · 0123456')).toBeInTheDocument();
        const link = screen.getByTestId('imported-document-source-link');
        expect(link).toHaveAttribute('href', GITHUB_URL);
        expect(link).toHaveAttribute('target', '_blank');
        expect(link).toHaveTextContent('View in GitHub');
    });

    it('renders nothing for hand-written documents', () => {
        renderBanner({ info: { source: { sourceType: DocumentSourceType.Native } } } as any);
        expect(screen.queryByTestId('imported-document-banner')).not.toBeInTheDocument();
    });
});
