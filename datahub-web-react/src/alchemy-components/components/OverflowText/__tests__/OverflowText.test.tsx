import { OverflowText } from '@components';
import { render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { afterEach, describe, expect, it, vi } from 'vitest';

import themeV2 from '@conf/theme/themeV2';

const LONG_TEXT = 'A long description that does not fit. '.repeat(20);

// jsdom has no layout, so the width that makes the text overflow is set by hand
function overflow(truncated: boolean) {
    vi.spyOn(HTMLElement.prototype, 'scrollWidth', 'get').mockReturnValue(truncated ? 500 : 100);
    vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(100);
}

function renderOverflowText(props: Partial<React.ComponentProps<typeof OverflowText>> = {}) {
    render(
        <ThemeProvider theme={themeV2}>
            <OverflowText text={LONG_TEXT} {...props} />
        </ThemeProvider>,
    );
}

describe('OverflowText', () => {
    afterEach(() => {
        vi.restoreAllMocks();
    });

    it('shows the full text in a tooltip only when it is truncated', () => {
        overflow(true);
        renderOverflowText({ tooltipProps: { open: true } });

        expect(screen.getByRole('tooltip')).toHaveTextContent(LONG_TEXT.trim());
    });

    it('has no tooltip when the text fits', () => {
        overflow(false);
        renderOverflowText({ tooltipProps: { open: true } });

        expect(screen.queryByRole('tooltip')).not.toBeInTheDocument();
    });

    it('passes tooltip options through, such as turning off the line clamp', () => {
        overflow(true);
        renderOverflowText({ tooltipProps: { open: true, maxLines: 0 } });

        expect(screen.getByRole('tooltip').querySelector('.alchemy-floating-overlay-clamp')).not.toBeInTheDocument();
    });
});
