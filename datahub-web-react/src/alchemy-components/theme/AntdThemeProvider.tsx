import { ConfigProvider, type ThemeConfig } from 'antd';
import React, { useMemo } from 'react';
import { useTheme } from 'styled-components';

import { usePrefersReducedMotion } from '@components/theme/AntdThemeProvider.hooks';
import { antdTheme, getAntdTheme } from '@components/theme/antdTheme';

// message, notification and Modal.confirm render outside the React tree, so they don't see the
// ConfigProvider below. They read the active config from here each time they render.
let staticApiTheme: ThemeConfig = antdTheme;
ConfigProvider.config({
    holderRender: (children) => <ConfigProvider theme={staticApiTheme}>{children}</ConfigProvider>,
});

export function AntdThemeProvider({ children }: { children: React.ReactNode }) {
    const theme = useTheme();
    // Skip antd's animations for people who ask for reduced motion (E2E runs ask for it too).
    const prefersReducedMotion = usePrefersReducedMotion();
    const config = useMemo(() => {
        const themeConfig = getAntdTheme(theme);
        return { ...themeConfig, token: { ...themeConfig.token, motion: !prefersReducedMotion } };
    }, [theme, prefersReducedMotion]);
    staticApiTheme = config;
    return <ConfigProvider theme={config}>{children}</ConfigProvider>;
}
