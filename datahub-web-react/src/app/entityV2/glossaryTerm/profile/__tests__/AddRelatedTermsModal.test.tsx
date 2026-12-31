import { MockedProvider } from '@apollo/client/testing';
import { toast } from '@components';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';

import AddRelatedTermsModal from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal';
import CustomThemeProvider from '@src/CustomThemeProvider';

import { TermRelationshipType } from '@types';

const THIS_TERM = 'urn:li:glossaryTerm:this';
const { termSearch, searchState, addRelatedTerms, refreshTermRelationships, privileges } = vi.hoisted(() => ({
    termSearch: vi.fn(),
    addRelatedTerms: vi.fn(),
    refreshTermRelationships: vi.fn(),
    searchState: { data: undefined as { search?: { searchResults: unknown[] } } | undefined, loading: false },
    privileges: { canManageEntity: true },
}));

vi.mock('@graphql/search.generated', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@graphql/search.generated')>()),
    useGetSearchResultsLazyQuery: () => [termSearch, searchState],
}));

vi.mock('@graphql/glossaryTerm.generated', () => ({
    useAddRelatedTermsMutation: () => [addRelatedTerms],
}));

vi.mock('@app/entityV2/shared/EntityContext', async () => ({
    ...(await vi.importActual<object>('@app/entityV2/shared/EntityContext')),
    useEntityData: () => ({ urn: THIS_TERM, entityData: { privileges } }),
    useRefetch: () => vi.fn(),
}));

vi.mock('@app/entityV2/glossaryTerm/profile/refreshTermRelationships', () => ({ default: refreshTermRelationships }));

vi.mock('@app/glossaryV2/GlossaryBrowser/GlossaryBrowser', () => ({
    default: ({ selectTerm }: { selectTerm?: (urn: string, name: string, color: string) => void }) =>
        React.createElement(
            'div',
            null,
            React.createElement(
                'button',
                {
                    type: 'button',
                    'data-testid': 'glossary-browser',
                    onClick: () => selectTerm?.('urn:li:glossaryTerm:revenue', 'Revenue', '#123456'),
                },
                'Revenue',
            ),
            React.createElement(
                'button',
                {
                    type: 'button',
                    'data-testid': 'glossary-browser-profit',
                    onClick: () => selectTerm?.('urn:li:glossaryTerm:profit', 'Profit', '#654321'),
                },
                'Profit',
            ),
        ),
}));

beforeAll(() => {
    vi.stubGlobal(
        'IntersectionObserver',
        class {
            private readonly callback: IntersectionObserverCallback;

            constructor(callback: IntersectionObserverCallback) {
                this.callback = callback;
            }

            observe(target: Element) {
                this.callback(
                    [{ isIntersecting: true, target } as IntersectionObserverEntry],
                    this as unknown as IntersectionObserver,
                );
            }

            unobserve() {}

            disconnect() {}

            takeRecords() {
                return [];
            }
        },
    );
});

const renderModal = (relationshipKey: string | null = 'HasA', onClose = vi.fn()) =>
    render(
        <MockedProvider>
            <CustomThemeProvider>
                <AddRelatedTermsModal onClose={onClose} relationshipKey={relationshipKey ?? undefined} />
            </CustomThemeProvider>
        </MockedProvider>,
    );

describe('AddRelatedTermsModal', () => {
    beforeEach(() => {
        privileges.canManageEntity = true;
        termSearch.mockReset();
        addRelatedTerms.mockReset();
        refreshTermRelationships.mockReset();
        searchState.data = undefined;
        searchState.loading = false;
        termSearch.mockImplementation(() => {
            searchState.loading = true;
        });
    });

    it('shows the glossary browser when the term list opens', async () => {
        renderModal();

        fireEvent.click(screen.getByText('Search for Glossary Terms...'));

        expect(await screen.findByTestId('glossary-browser')).toBeInTheDocument();
    });

    it('shows a loader instead of no-results while term search is in flight', async () => {
        renderModal();

        fireEvent.click(screen.getByText('Search for Glossary Terms...'));
        fireEvent.change(await screen.findByPlaceholderText('Search...'), { target: { value: 'revenue' } });

        expect(screen.getByLabelText('Loading...')).toBeInTheDocument();
        expect(screen.queryByTestId('no-results-found')).not.toBeInTheDocument();
        expect(termSearch).toHaveBeenCalled();
    });

    it('filters relationship types by what is typed', async () => {
        renderModal(null);

        fireEvent.click(screen.getByText('Select relationship type...'));
        fireEvent.change(await screen.findByPlaceholderText('Search...'), { target: { value: 'syno' } });

        await waitFor(() => expect(screen.queryByText('Antonym')).not.toBeInTheDocument());
        expect(screen.getByText('Synonym')).toBeInTheDocument();
    });

    it('lists the built-in relationships from this term', async () => {
        renderModal(null);

        fireEvent.click(screen.getByText('Select relationship type...'));

        const options = (await screen.findAllByTestId(/^option-/)).map((option) => option.textContent);
        expect(options[0]).toBe('Synonym');
        expect(options).toContain('Contains (Has A)');
        expect(options).not.toContain('Contained by');
    });

    it('offers the reverse directions once something is typed', async () => {
        renderModal(null);

        fireEvent.click(screen.getByText('Select relationship type...'));
        fireEvent.change(await screen.findByPlaceholderText('Search...'), { target: { value: 'contain' } });

        expect(await screen.findByText('Contained by')).toBeInTheDocument();
        expect(screen.getByText('Contains (Has A)')).toBeInTheDocument();
    });

    it('offers no relationship to a viewer who cannot manage this term', async () => {
        privileges.canManageEntity = false;
        renderModal(null);

        fireEvent.click(screen.getByText('Select relationship type...'));

        await waitFor(() => expect(screen.queryAllByTestId(/^option-/)).toHaveLength(0));
    });

    it('adds a built-in relationship, then reloads the relationship views', async () => {
        addRelatedTerms.mockResolvedValue({});
        renderModal('HasA');

        expect(screen.getByText('Add Contained Terms')).toBeInTheDocument();
        fireEvent.click(screen.getByText('Search for Glossary Terms...'));
        fireEvent.click(await screen.findByTestId('glossary-browser'));
        fireEvent.click(screen.getByTestId('submit-button'));

        await waitFor(() =>
            expect(refreshTermRelationships).toHaveBeenCalledWith(expect.anything(), THIS_TERM, [
                'urn:li:glossaryTerm:revenue',
            ]),
        );
        expect(addRelatedTerms.mock.calls[0][0].variables.input).toEqual({
            urn: THIS_TERM,
            termUrns: ['urn:li:glossaryTerm:revenue'],
            relationshipType: TermRelationshipType.HasA,
        });
    });

    it('adds a reverse built-in relationship on the picked term, pointing back at this one', async () => {
        addRelatedTerms.mockResolvedValue({});
        renderModal(null);

        fireEvent.click(screen.getByText('Select relationship type...'));
        fireEvent.change(await screen.findByPlaceholderText('Search...'), { target: { value: 'contained' } });
        fireEvent.click(await screen.findByText('Contained by'));
        expect(screen.getByText('Add Contained by')).toBeInTheDocument();
        fireEvent.click(screen.getByText('Search for Glossary Terms...'));
        fireEvent.click(await screen.findByTestId('glossary-browser'));
        fireEvent.click(screen.getByTestId('submit-button'));

        await waitFor(() => expect(refreshTermRelationships).toHaveBeenCalled());
        expect(addRelatedTerms.mock.calls[0][0].variables.input).toEqual({
            urn: 'urn:li:glossaryTerm:revenue',
            termUrns: [THIS_TERM],
            relationshipType: TermRelationshipType.HasA,
        });
    });

    it('shows what was added and names the terms it could not be added on, when a reverse add partly fails', async () => {
        addRelatedTerms.mockResolvedValueOnce({}).mockRejectedValueOnce(new Error('denied'));
        const error = vi.spyOn(toast, 'error');
        renderModal(null);

        fireEvent.click(screen.getByText('Select relationship type...'));
        fireEvent.change(await screen.findByPlaceholderText('Search...'), { target: { value: 'contained' } });
        fireEvent.click(await screen.findByText('Contained by'));
        fireEvent.click(screen.getByText('Search for Glossary Terms...'));
        fireEvent.click(await screen.findByTestId('glossary-browser'));
        fireEvent.click(screen.getByTestId('glossary-browser-profit'));
        fireEvent.click(screen.getByTestId('submit-button'));

        await waitFor(() => expect(error).toHaveBeenCalledWith(expect.stringContaining('Profit'), expect.anything()));
        expect(refreshTermRelationships).toHaveBeenCalled();
    });
});
