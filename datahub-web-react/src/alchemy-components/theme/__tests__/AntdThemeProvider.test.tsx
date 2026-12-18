import { render, screen } from '@testing-library/react';
import { theme as antdThemeApi } from 'antd';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { AntdThemeProvider } from '@components/theme/AntdThemeProvider';

import themeV2 from '@conf/theme/themeV2';

function MotionToken() {
    const { token } = antdThemeApi.useToken();
    return <span data-testid="motion">{String(token.motion)}</span>;
}

function renderWithReducedMotion(prefersReducedMotion: boolean) {
    vi.spyOn(window, 'matchMedia').mockImplementation(
        (query: string) =>
            ({
                matches: query === '(prefers-reduced-motion: reduce)' && prefersReducedMotion,
                addEventListener: vi.fn(),
                removeEventListener: vi.fn(),
            }) as unknown as MediaQueryList,
    );
    render(
        <ThemeProvider theme={themeV2}>
            <AntdThemeProvider>
                <MotionToken />
            </AntdThemeProvider>
        </ThemeProvider>,
    );
}

describe('AntdThemeProvider', () => {
    afterEach(() => {
        vi.restoreAllMocks();
    });

    it('keeps antd animations by default', () => {
        renderWithReducedMotion(false);
        expect(screen.getByTestId('motion')).toHaveTextContent('true');
    });

    it('turns antd animations off when reduced motion is requested', () => {
        renderWithReducedMotion(true);
        expect(screen.getByTestId('motion')).toHaveTextContent('false');
    });
});
