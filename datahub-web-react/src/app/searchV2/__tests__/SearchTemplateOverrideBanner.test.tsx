import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { MemoryRouter, Route } from 'react-router';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import { SearchTemplateOverrideBanner } from '@app/searchV2/SearchTemplateOverrideBanner';
import themeV2 from '@conf/theme/themeV2';

vi.mock('react-i18next', () => ({
    useTranslation: () => ({
        t: (key: string, options?: { urn?: string }) => (options?.urn ? `${key} ${options.urn}` : key),
    }),
}));

const TEMPLATE = 'urn:li:searchTemplate:override';

const renderBanner = (error?: { graphQLErrors: Array<{ message: string; extensions?: { errorSource?: string } }> }) => {
    const location: { search?: string } = {};
    render(
        <ThemeProvider theme={themeV2}>
            <MemoryRouter
                initialEntries={[`/search?query=orders&page=2&searchTemplate=${encodeURIComponent(TEMPLATE)}`]}
            >
                <SearchTemplateOverrideBanner searchTemplate={TEMPLATE} error={error} />
                <Route
                    render={(props) => {
                        location.search = props.location.search;
                        return null;
                    }}
                />
            </MemoryRouter>
        </ThemeProvider>,
    );
    return location;
};

describe('SearchTemplateOverrideBanner', () => {
    it('names the override and clears it, keeping the rest of the search', () => {
        const location = renderBanner();

        expect(screen.getByText(`searchTemplateOverride.title ${TEMPLATE}`)).toBeInTheDocument();
        fireEvent.click(screen.getByTestId('search-template-override-clear'));

        expect(location.search).not.toContain('searchTemplate');
        expect(location.search).toContain('query=orders');
        expect(location.search).toContain('page=2');
    });

    it('shows a validation reason for a failed search', () => {
        renderBanner({
            graphQLErrors: [
                { message: 'searchTemplate must be a searchTemplate URN', extensions: { errorSource: 'VALIDATION' } },
            ],
        });

        expect(screen.getByText('searchTemplate must be a searchTemplate URN')).toBeInTheDocument();
    });

    it('shows a generic reason, not server text, for another failure', () => {
        renderBanner({ graphQLErrors: [{ message: 'java.lang.RuntimeException: internals' }] });

        expect(screen.getByText('searchTemplateOverride.failed')).toBeInTheDocument();
        expect(screen.queryByText('java.lang.RuntimeException: internals')).not.toBeInTheDocument();
    });
});
