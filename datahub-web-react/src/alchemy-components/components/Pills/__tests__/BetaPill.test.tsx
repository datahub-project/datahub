import { render, screen } from '@testing-library/react';
import i18n from 'i18next';
import React from 'react';
import { afterEach, describe, expect, it } from 'vitest';

import { BetaPill, useBetaLabel } from '@components/components/Pills/BetaPill';

import CustomThemeProvider from '@src/CustomThemeProvider';
import frAlchemy from '@src/i18n/locales/fr/alchemy.json';
import { renderHook } from '@utils/test-utils/renderHook';

function renderBetaPill(props: React.ComponentProps<typeof BetaPill> = {}) {
    return render(
        <CustomThemeProvider>
            <BetaPill {...props} />
        </CustomThemeProvider>,
    );
}

describe('BetaPill', () => {
    afterEach(async () => {
        await i18n.changeLanguage('en');
    });

    it('shows the translated Beta label as a static, non-interactive pill', () => {
        renderBetaPill();

        const pill = screen.getByTestId('pill-container');
        expect(pill).toHaveTextContent('Beta');
        expect(pill).not.toHaveAttribute('role', 'button');
    });

    it('uses the active locale', async () => {
        i18n.addResourceBundle('fr', 'alchemy', frAlchemy, true, true);
        await i18n.changeLanguage('fr');

        renderBetaPill();

        expect(screen.getByTestId('pill-container')).toHaveTextContent('Bêta');
    });

    it('accepts a custom test id', () => {
        renderBetaPill({ dataTestId: 'lineage-beta' });

        expect(screen.getByTestId('lineage-beta')).toHaveTextContent('Beta');
    });
});

describe('useBetaLabel', () => {
    it('returns the same label as the pill, for string-only pill slots', () => {
        const { result } = renderHook(() => useBetaLabel());

        expect(result.current).toBe('Beta');
    });
});
