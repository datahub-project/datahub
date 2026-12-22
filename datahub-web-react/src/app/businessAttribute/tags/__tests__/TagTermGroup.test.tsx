import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import React from 'react';

import TagTermGroup from '@app/businessAttribute/tags/TagTermGroup';
import { mocks } from '@src/Mocks';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType, GlobalTags, GlossaryTerms } from '@types';

const legacyTag = {
    urn: 'urn:li:tag:legacy',
    name: 'Legacy',
    description: 'this element is outdated',
    type: EntityType.Tag,
};

const ownershipTag = {
    urn: 'urn:li:tag:NeedsOwnership',
    name: 'NeedsOwnership',
    description: 'this element needs an owner',
    type: EntityType.Tag,
};

const globalTags1 = {
    tags: [{ tag: legacyTag }],
};

const globalTags2 = {
    tags: [{ tag: ownershipTag }],
};

const identifierTerm = {
    urn: 'urn:li:glossaryTerm:intruments.InstrumentIdentifier',
    name: 'InstrumentIdentifier',
    type: EntityType.GlossaryTerm,
};

const costTerm = {
    urn: 'urn:li:glossaryTerm:intruments.InstrumentCost',
    name: 'InstrumentCost',
    type: EntityType.GlossaryTerm,
};

const glossaryTerms = {
    terms: [{ term: identifierTerm }, { term: costTerm }],
};

describe('TagTermGroup', () => {
    it('renders editable tags', async () => {
        const { getByText, getByRole, findByRole, queryByRole, queryByText, queryAllByRole } = render(
            <MockedProvider mocks={mocks} addTypename={false}>
                <TestPageContainer>
                    <TagTermGroup editableTags={globalTags1 as GlobalTags} canRemove />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(queryByText('Add Tag')).not.toBeInTheDocument();
        expect(getByText('Legacy')).toBeInTheDocument();
        // The tag's close icon and the confirm dialog's close button are both "Close" buttons
        expect(queryAllByRole('button', { name: 'Close' })).toHaveLength(1);
        fireEvent.click(getByRole('button', { name: 'Close' }));
        const dialog = await findByRole('dialog');
        expect(dialog).toHaveTextContent('Do you want to remove Legacy tag?');

        fireEvent.click(within(dialog).getByRole('button', { name: 'Close' }));

        await waitFor(() => expect(queryByRole('dialog')).not.toBeInTheDocument());

        expect(getByText('Legacy')).toBeInTheDocument();
    });

    it('renders uneditable tags', () => {
        const { getByText, queryByRole, queryByText } = render(
            <MockedProvider mocks={mocks} addTypename={false}>
                <TestPageContainer>
                    <TagTermGroup uneditableTags={globalTags2 as GlobalTags} />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(queryByText('Add Tag')).not.toBeInTheDocument();
        expect(getByText('NeedsOwnership')).toBeInTheDocument();
        expect(queryByRole('button', { name: 'Close' })).not.toBeInTheDocument();
    });

    it('renders both together', () => {
        const { getByText, queryByText, queryAllByRole } = render(
            <MockedProvider mocks={mocks} addTypename={false}>
                <TestPageContainer>
                    <TagTermGroup
                        uneditableTags={globalTags1 as GlobalTags}
                        editableTags={globalTags2 as GlobalTags}
                        canRemove
                    />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(queryByText('Add Tag')).not.toBeInTheDocument();
        expect(getByText('Legacy')).toBeInTheDocument();
        expect(getByText('NeedsOwnership')).toBeInTheDocument();
        expect(queryAllByRole('button', { name: 'Close' })).toHaveLength(1);
    });

    it('renders create tag', () => {
        const { getByText, queryByText } = render(
            <MockedProvider mocks={mocks} addTypename={false}>
                <TestPageContainer>
                    <TagTermGroup
                        entityUrn="urn:li:chart:123"
                        entityType={EntityType.Chart}
                        uneditableTags={globalTags1 as GlobalTags}
                        editableTags={globalTags2 as GlobalTags}
                        canRemove
                        canAddTag
                    />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(queryByText('Add Tags')).toBeInTheDocument();
        // The modal portals out of the render container; query via `screen` and
        // assert against the SimpleSelect's container testid rather than its
        // placeholder text — the placeholder is gated by IntersectionObserver
        // (`useIsVisible`), which never fires in jsdom.
        expect(screen.queryByTestId('tag-term-modal-input')).not.toBeInTheDocument();
        const AddTagButton = getByText('Add Tags');
        fireEvent.click(AddTagButton);
        expect(screen.queryByTestId('tag-term-modal-input')).toBeInTheDocument();
    });

    it('renders create term', () => {
        const { getByText, queryByText } = render(
            <MockedProvider mocks={mocks} addTypename={false}>
                <TestPageContainer>
                    <TagTermGroup
                        entityUrn="urn:li:chart:123"
                        entityType={EntityType.Chart}
                        uneditableTags={globalTags1 as GlobalTags}
                        editableTags={globalTags2 as GlobalTags}
                        canRemove
                        canAddTerm
                    />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(queryByText('Add Terms')).toBeInTheDocument();
        expect(screen.queryByTestId('tag-term-modal-input')).not.toBeInTheDocument();
        const AddTagButton = getByText('Add Terms');
        fireEvent.click(AddTagButton);
        expect(screen.queryByTestId('tag-term-modal-input')).toBeInTheDocument();
    });

    it('renders terms', () => {
        const { getByText } = render(
            <MockedProvider mocks={mocks} addTypename={false}>
                <TestPageContainer>
                    <TagTermGroup
                        entityUrn="urn:li:chart:123"
                        entityType={EntityType.Chart}
                        uneditableGlossaryTerms={glossaryTerms as GlossaryTerms}
                    />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(getByText('InstrumentIdentifier')).toBeInTheDocument();
        expect(getByText('InstrumentCost')).toBeInTheDocument();
    });
});
