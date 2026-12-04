import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import OkfFrontmatterCard from '@app/entityV2/document/okf/OkfFrontmatterCard';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { OkfProperties } from '@types';

vi.mock('@components/components/CodeBlock', () => ({
    CodeBlock: ({ code }: { code: string }) => <pre data-testid="okf-raw-yaml">{code}</pre>,
}));

const RAW = '---\nid: guide:mau\ntype: Guide\naudience: analysts\n---\n';

function buildOkf(overrides: Partial<OkfProperties> = {}): OkfProperties {
    return {
        conceptId: 'guides/mau',
        status: 'stable',
        description: 'How MAU is defined.',
        staleAfter: Date.now() - 1000,
        verified: [{ by: 'human:alice', at: Date.UTC(2026, 5, 25) }],
        raw: RAW,
        frontmatter: JSON.stringify({
            id: 'guide:mau',
            type: 'Guide',
            title: 'Monthly active users',
            status: 'stable',
            owners: ['alice@example.com'],
            audience: 'analysts',
            depends_on: ['table:events', 'table:users'],
            generated: { by: 'reference_agent/model', at: '2026-06-20T22:53:05Z' },
        }),
        bundle: { location: 'https://github.com/acme/knowledge', rootPath: '.', okfVersion: '0.2' },
        revision: { ref: 'main', commit: '0123456789abcdef' },
        ...overrides,
    };
}

function renderCard(okfProperties?: OkfProperties | null) {
    return render(
        <MockedProvider mocks={[]}>
            <TestPageContainer>
                <OkfFrontmatterCard okfProperties={okfProperties} />
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('OkfFrontmatterCard', () => {
    it('renders nothing for documents without OKF frontmatter', () => {
        renderCard(null);
        expect(screen.queryByTestId('okf-frontmatter-card')).not.toBeInTheDocument();

        renderCard(buildOkf({ raw: null }));
        expect(screen.queryByTestId('okf-frontmatter-card')).not.toBeInTheDocument();
    });

    it('shows pills, description, unmapped keys and footer, hiding natively shown keys', () => {
        renderCard(buildOkf());

        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent('stable');
        expect(screen.getByTestId('okf-stale-pill')).toHaveTextContent('Stale');
        expect(screen.getByTestId('okf-verified-pill')).toHaveTextContent('Verified by human:alice');
        expect(screen.getByText('How MAU is defined.')).toBeInTheDocument();

        const table = screen.getByTestId('okf-frontmatter-table');
        expect(table).toHaveTextContent('audience');
        expect(table).toHaveTextContent('table:events, table:users');
        expect(table).toHaveTextContent('reference_agent/model');
        expect(table).not.toHaveTextContent('owners');
        expect(table).not.toHaveTextContent('Monthly active users');

        const footer = screen.getByTestId('okf-footer-meta');
        ['acme/knowledge', 'guides/mau', 'OKF 0.2', '0123456'].forEach((part) =>
            expect(footer).toHaveTextContent(part),
        );
        expect(footer).not.toHaveTextContent('0123456789');
        expect(screen.getByRole('link', { name: /View source/ })).toHaveAttribute(
            'href',
            'https://github.com/acme/knowledge/blob/0123456789abcdef/guides/mau.md',
        );
    });

    it('omits the stale pill before staleAfter and the source link when it cannot be built', () => {
        renderCard(buildOkf({ staleAfter: Date.now() + 86_400_000, revision: null }));
        expect(screen.queryByTestId('okf-stale-pill')).not.toBeInTheDocument();
        expect(screen.queryByRole('link', { name: /View source/ })).not.toBeInTheDocument();
    });

    it('toggles the raw YAML', async () => {
        renderCard(buildOkf());
        expect(screen.queryByTestId('okf-raw-yaml')).not.toBeInTheDocument();
        fireEvent.click(screen.getByText('View raw YAML'));
        expect(await screen.findByTestId('okf-raw-yaml')).toHaveTextContent('audience: analysts');
        fireEvent.click(screen.getByText('Hide raw YAML'));
        expect(screen.queryByTestId('okf-raw-yaml')).not.toBeInTheDocument();
    });

    it('starts collapsed when there are more than six table keys', () => {
        const frontmatter = Object.fromEntries(Array.from({ length: 7 }, (_, i) => [`key_${i}`, `value_${i}`]));
        renderCard(buildOkf({ frontmatter: JSON.stringify(frontmatter) }));

        expect(screen.queryByTestId('okf-frontmatter-table')).not.toBeInTheDocument();
        fireEvent.click(screen.getByText('Show 7 fields'));
        expect(screen.getByTestId('okf-frontmatter-table')).toHaveTextContent('value_6');
    });

    it('applies the collapsed default once data arrives after the first render', () => {
        const frontmatter = Object.fromEntries(Array.from({ length: 7 }, (_, i) => [`key_${i}`, `value_${i}`]));
        const { rerender } = renderCard(null);
        rerender(
            <MockedProvider mocks={[]}>
                <TestPageContainer>
                    <OkfFrontmatterCard okfProperties={buildOkf({ frontmatter: JSON.stringify(frontmatter) })} />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(screen.getByTestId('okf-frontmatter-card')).toBeInTheDocument();
        expect(screen.queryByTestId('okf-frontmatter-table')).not.toBeInTheDocument();
    });
});
