import { render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { MermaidDiagram } from '@components/components/MermaidDiagram/MermaidDiagram';
import { sanitizeMermaidSvg } from '@components/components/MermaidDiagram/mermaidRenderer';

import themeV2 from '@conf/theme/themeV2';
import themeV2Dark from '@conf/theme/themeV2Dark';

const { initializeMock, parseMock, renderMock } = vi.hoisted(() => ({
    initializeMock: vi.fn(),
    parseMock: vi.fn(),
    renderMock: vi.fn(),
}));
vi.mock('mermaid', () => ({
    default: { initialize: initializeMock, parse: parseMock, render: renderMock },
}));

const SOURCE = 'graph TD; A-->B';

function wrap(element: React.ReactElement, theme = themeV2) {
    return <ThemeProvider theme={theme}>{element}</ThemeProvider>;
}

describe('MermaidDiagram', () => {
    beforeEach(() => {
        initializeMock.mockReset();
        parseMock.mockReset();
        renderMock.mockReset();
    });

    it('renders valid source as an svg with text labels and strict security', async () => {
        parseMock.mockResolvedValue(true);
        renderMock.mockResolvedValue({ svg: '<svg><g><text>A</text></g></svg>' });

        const { container } = render(wrap(<MermaidDiagram content={SOURCE} />));

        await waitFor(() => expect(container.querySelector('svg')).toBeInTheDocument());
        expect(initializeMock).toHaveBeenCalledWith(
            expect.objectContaining({ htmlLabels: false, securityLevel: 'strict' }),
        );
    });

    it('shows the fallback when the source does not parse', async () => {
        parseMock.mockRejectedValue(new Error('invalid'));

        render(wrap(<MermaidDiagram content={SOURCE} fallback={<code>fallback block</code>} />));

        expect(screen.getByText('fallback block')).toBeInTheDocument();
        await waitFor(() => expect(parseMock).toHaveBeenCalled());
        expect(screen.getByText('fallback block')).toBeInTheDocument();
        expect(renderMock).not.toHaveBeenCalled();
    });

    it('shows the source when there is no fallback', async () => {
        parseMock.mockRejectedValue(new Error('invalid'));

        render(wrap(<MermaidDiagram content={SOURCE} />));

        await waitFor(() => expect(parseMock).toHaveBeenCalled());
        expect(screen.getByText(SOURCE)).toBeInTheDocument();
    });

    it('renders again with the dark theme when the app theme switches', async () => {
        parseMock.mockResolvedValue(true);
        renderMock.mockImplementation((id: string) => Promise.resolve({ svg: `<svg id="${id}"><g></g></svg>` }));

        const { container, rerender } = render(wrap(<MermaidDiagram content={SOURCE} />));
        await waitFor(() => expect(container.querySelectorAll('svg')).toHaveLength(1));

        rerender(wrap(<MermaidDiagram content={SOURCE} />, themeV2Dark));

        await waitFor(() =>
            expect(initializeMock).toHaveBeenLastCalledWith(expect.objectContaining({ theme: 'dark' })),
        );
        await waitFor(() => expect(renderMock).toHaveBeenCalledTimes(2));
        expect(document.querySelectorAll('svg')).toHaveLength(1);
    });

    it('removes the temp nodes mermaid leaves in the body when a render fails', async () => {
        parseMock.mockResolvedValue(true);
        renderMock.mockImplementation((id: string) => {
            const temp = document.createElement('div');
            temp.id = `d${id}`;
            temp.innerHTML = `<svg id="${id}"></svg>`;
            document.body.appendChild(temp);
            return Promise.reject(new Error('draw failed'));
        });

        render(wrap(<MermaidDiagram content={SOURCE} />));

        await waitFor(() => expect(renderMock).toHaveBeenCalled());
        await waitFor(() => expect(document.body.querySelectorAll('[id^="dmermaid-diagram"]')).toHaveLength(0));
        expect(document.querySelectorAll('svg')).toHaveLength(0);
        expect(screen.getByText(SOURCE)).toBeInTheDocument();
    });

    it('stops showing the old diagram as soon as the source changes', async () => {
        parseMock.mockResolvedValue(true);
        renderMock.mockResolvedValueOnce({ svg: '<svg><g><text>Old</text></g></svg>' });

        const { container, rerender } = render(wrap(<MermaidDiagram content={SOURCE} />));
        await waitFor(() => expect(screen.getByText('Old')).toBeInTheDocument());

        // Hold the next render open, so only the source check can hide the old svg.
        let finishRender: (value: { svg: string }) => void = () => {};
        renderMock.mockReturnValueOnce(
            new Promise((resolve) => {
                finishRender = resolve;
            }),
        );
        rerender(wrap(<MermaidDiagram content="graph TD; C-->D" />));
        await waitFor(() => expect(renderMock).toHaveBeenCalledTimes(2));

        expect(screen.queryByText('Old')).not.toBeInTheDocument();
        expect(container.querySelector('svg')).not.toBeInTheDocument();
        expect(screen.getByText('graph TD; C-->D')).toBeInTheDocument();

        finishRender({ svg: '<svg><g><text>New</text></g></svg>' });
        await waitFor(() => expect(screen.getByText('New')).toBeInTheDocument());
    });

    it('sanitizes the rendered svg before putting it in the page', async () => {
        parseMock.mockResolvedValue(true);
        renderMock.mockResolvedValue({
            svg: '<svg><script>alert(1)</script><g onclick="alert(2)"><a href="javascript:alert(3)"><text>A</text></a></g></svg>',
        });

        const { container } = render(wrap(<MermaidDiagram content={SOURCE} />));
        await waitFor(() => expect(screen.getByText('A')).toBeInTheDocument());

        expect(container.querySelector('script')).toBeNull();
        expect(container.innerHTML).not.toContain('onclick');
        // eslint-disable-next-line no-script-url -- asserting the scheme is absent
        expect(container.innerHTML).not.toContain('javascript:');
    });
});

describe('sanitizeMermaidSvg', () => {
    it('keeps the style block and text labels mermaid emits', () => {
        const svg = [
            '<svg id="mermaid-diagram-1" xmlns="http://www.w3.org/2000/svg">',
            '<style>#mermaid-diagram-1 .node rect { stroke-width: 1px; }</style>',
            '<g class="node"><rect width="10" height="10"></rect>',
            '<g class="label"><text><tspan>Orders</tspan></text></g></g>',
            '</svg>',
        ].join('');

        const out = sanitizeMermaidSvg(svg);

        expect(out).toContain('.node rect { stroke-width: 1px; }');
        expect(out).toContain('<tspan');
        expect(out).toContain('Orders');
    });

    it('strips scripts, event handlers, javascript urls and foreignObject', () => {
        const hostile = [
            '<svg xmlns="http://www.w3.org/2000/svg">',
            '<script>window.pwned = true;</script>',
            '<g onclick="window.pwned = true"><text>label</text></g>',
            // eslint-disable-next-line no-script-url -- hostile input that the assertions below expect to be removed
            '<a href="javascript:window.pwned = true"><text>link</text></a>',
            '<foreignObject><body xmlns="http://www.w3.org/1999/xhtml">',
            '<img src="x" onerror="window.pwned = true" />',
            '</body></foreignObject>',
            '</svg>',
        ].join('');

        const out = sanitizeMermaidSvg(hostile);

        expect(out).not.toContain('<script');
        expect(out).not.toContain('onclick');
        // eslint-disable-next-line no-script-url -- asserting the scheme is absent
        expect(out).not.toContain('javascript:');
        expect(out).not.toContain('foreignObject');
        expect(out).not.toContain('onerror');
        expect(out).toContain('<text>label</text>');
    });
});
