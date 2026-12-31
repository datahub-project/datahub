import { afterEach, describe, expect, it, vi } from 'vitest';

afterEach(() => {
    vi.doUnmock('mermaid');
    vi.resetModules();
});

describe('renderMermaidSvg', () => {
    it('retries loading mermaid after a failed chunk load', async () => {
        vi.resetModules();
        vi.doMock('mermaid', () => {
            throw new Error('chunk load failed');
        });
        const { renderMermaidSvg, nextMermaidRenderId } = await import(
            '@components/components/MermaidDiagram/mermaidRenderer'
        );

        await expect(renderMermaidSvg('graph TD; A-->B', false, nextMermaidRenderId())).rejects.toThrow();

        vi.doMock('mermaid', () => ({
            default: {
                initialize: vi.fn(),
                parse: vi.fn().mockResolvedValue(true),
                render: vi.fn().mockResolvedValue({ svg: '<svg></svg>' }),
            },
        }));

        await expect(renderMermaidSvg('graph TD; A-->B', false, nextMermaidRenderId())).resolves.toBe('<svg></svg>');
    });
});
