import { render } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import CompactMarkdownViewer from '@app/entityV2/shared/tabs/Documentation/components/CompactMarkdownViewer';
import themeV2 from '@conf/theme/themeV2';

vi.mock('@components/components/Editor/Editor', async () => vi.importActual('@components/components/Editor/Editor'));

const LONG_TEXT = 'A rich-text structured property value long enough that it has to wrap in a narrow column.';

function renderWhiteSpace(lineLimit?: number): string {
    const { container, unmount } = render(
        <ThemeProvider theme={themeV2}>
            <CompactMarkdownViewer content={LONG_TEXT} lineLimit={lineLimit} />
        </ThemeProvider>,
    );
    const content = container.querySelector('.datahub-editor-content');
    const whiteSpace = content ? window.getComputedStyle(content).whiteSpace : '';
    unmount();
    return whiteSpace;
}

describe('CompactMarkdownViewer', () => {
    it('wraps multi-line rich text', () => {
        expect(renderWhiteSpace()).toBe('normal');
    });

    it('keeps a one-line viewer on a single line', () => {
        expect(renderWhiteSpace(1)).toBe('nowrap');
    });
});
