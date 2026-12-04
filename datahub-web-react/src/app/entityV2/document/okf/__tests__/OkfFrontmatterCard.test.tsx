import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import OkfFrontmatterCard from '@app/entityV2/document/okf/OkfFrontmatterCard';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { OkfProperties } from '@types';

const codeBlockState = vi.hoisted(() => ({ fail: false }));

vi.mock('@components/components/CodeBlock', () => ({
    CodeBlock: ({ code }: { code: string }) => {
        if (codeBlockState.fail) throw new Error('chunk failed to load');
        return (
            <pre data-testid="okf-raw-yaml" data-highlighted="true">
                {code}
            </pre>
        );
    },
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
        expect(footer).toHaveTextContent(/^acme\/knowledge · guides\/mau · OKF 0\.2 · 0123456$/);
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

    it('renders lists of objects and keeps line breaks in the description', () => {
        renderCard(
            buildOkf({
                description: 'Line one\nLine two',
                frontmatter: JSON.stringify({
                    sources: [
                        { table: 'events', role: 'primary' },
                        { table: 'users', role: 'lookup' },
                    ],
                }),
            }),
        );

        const table = screen.getByTestId('okf-frontmatter-table');
        expect(table.querySelectorAll('li')).toHaveLength(2);
        ['table', 'events', 'role', 'primary', 'users', 'lookup'].forEach((text) =>
            expect(table).toHaveTextContent(text),
        );
        expect(screen.getByText(/Line one\s+Line two/)).toHaveStyle({ whiteSpace: 'pre-wrap' });
    });

    it('shows a stable status pill when no status is declared', () => {
        renderCard(buildOkf({ status: null }));
        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent('stable');
    });

    it('shows an unknown status as written', () => {
        renderCard(buildOkf({ status: 'Experimental' }));
        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent('Experimental');
    });

    it('shows the stale pill when stale_after cannot be read', () => {
        renderCard(buildOkf({ staleAfter: null, frontmatter: JSON.stringify({ stale_after: 'not a date' }) }));
        expect(screen.getByTestId('okf-stale-pill')).toHaveTextContent('Stale');
    });

    it('marks a verification older than the last generation as stale', () => {
        renderCard(
            buildOkf({
                generated: { by: 'agent', at: Date.UTC(2026, 6, 1) },
                verified: [{ by: 'human:alice', at: Date.UTC(2026, 5, 25) }],
            }),
        );
        expect(screen.queryByTestId('okf-verified-pill')).not.toBeInTheDocument();
        expect(screen.getByTestId('okf-verified-stale-pill')).toHaveTextContent('Verified (stale)');
    });

    it('shows no verification pill when no event has both by and at', () => {
        renderCard(buildOkf({ verified: [{ by: 'human:alice' }] }));
        expect(screen.queryByTestId('okf-verified-pill')).not.toBeInTheDocument();
        expect(screen.queryByTestId('okf-verified-stale-pill')).not.toBeInTheDocument();
    });

    it('falls back to plain text when the YAML highlighter fails to load', async () => {
        codeBlockState.fail = true;
        vi.spyOn(console, 'error').mockImplementation(() => {});
        try {
            renderCard(buildOkf());
            fireEvent.click(screen.getByText('View raw YAML'));
            const fallback = await screen.findByTestId('okf-raw-yaml');
            expect(fallback).not.toHaveAttribute('data-highlighted');
            expect(fallback).toHaveTextContent('audience: analysts');
        } finally {
            codeBlockState.fail = false;
            vi.restoreAllMocks();
        }
    });
});
