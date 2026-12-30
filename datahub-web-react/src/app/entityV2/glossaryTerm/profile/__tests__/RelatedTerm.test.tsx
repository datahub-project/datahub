import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import RelatedTerm from '@app/entityV2/glossaryTerm/profile/RelatedTerm';
import { RelatedTermItem } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const CARD_TERM_URN = 'urn:li:glossaryTerm:card_term';

vi.mock('@graphql/glossaryTerm.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useGetGlossaryTermQuery: () => ({
        loading: false,
        data: {
            glossaryTerm: {
                urn: 'urn:li:glossaryTerm:card_term',
                type: 'GLOSSARY_TERM',
                name: 'card_term',
                properties: { name: 'Card Term' },
            },
        },
    }),
}));

vi.mock('@app/entityV2/shared/EntityContext', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useEntityData: () => ({
        urn: 'urn:li:glossaryTerm:page_term',
        entityType: 'GLOSSARY_TERM',
        entityData: { urn: 'urn:li:glossaryTerm:page_term', properties: { name: 'Page Term' } },
    }),
    useEntityContext: () => ({ setShouldRefetchEmbeddedListSearch: vi.fn() }),
    useRefetch: () => vi.fn(),
}));

// Exposes the card's menu items instead of rendering the real dropdown, which needs a signed-in user.
vi.mock('@app/entityV2/shared/EntityDropdown/MoreOptionsMenuAction', () => ({
    default: ({ menuItems }: { menuItems: Set<number> }) => (
        <div data-testid="card-menu" data-items={JSON.stringify([...menuItems])} />
    ),
}));

// Heavier card children pull in hooks unrelated to this behavior.
vi.mock('@app/previewV2/EntityHeader', () => ({ default: () => null }));
vi.mock('@app/entityV2/shared/externalUrl/ViewInPlatform', () => ({ default: () => null }));
vi.mock('@app/previewV2/ContextPath', () => ({
    default: () => null,
    GenericPropertiesContextPath: () => null,
}));

const item = (isIncoming: boolean): RelatedTermItem => ({
    urn: CARD_TERM_URN,
    entity: { urn: CARD_TERM_URN, type: EntityType.GlossaryTerm } as RelatedTermItem['entity'],
    isIncoming,
    groupKey: 'HasA',
});

function renderCard(isIncoming: boolean, onRemove?: (displayName: string) => void) {
    return render(
        <MockedProvider mocks={[]} addTypename={false}>
            <TestPageContainer>
                <RelatedTerm item={item(isIncoming)} onRemove={onRemove} />
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('RelatedTerm', () => {
    beforeEach(() => {
        vi.clearAllMocks();
    });

    it('names the relationship as it reads from this term', () => {
        renderCard(false);
        expect(screen.getByTestId('related-term-relationship-badge')).toHaveTextContent('Contains');
    });

    it('names a relationship the other term stores by its reverse name', () => {
        renderCard(true);
        expect(screen.getByTestId('related-term-relationship-badge')).toHaveTextContent('Contained by');
    });

    it('asks to remove the relationship with the related term name', () => {
        const onRemove = vi.fn();
        renderCard(false, onRemove);

        fireEvent.click(screen.getByRole('button', { name: 'Remove Relationship' }));

        expect(onRemove).toHaveBeenCalledWith('Card Term');
    });

    it('offers no removal to a viewer who cannot edit the term', () => {
        renderCard(false);
        expect(screen.queryByRole('button', { name: 'Remove Relationship' })).not.toBeInTheDocument();
    });

    it('does not offer Delete in the card menu', () => {
        renderCard(false, vi.fn());

        const items: EntityMenuItems[] = JSON.parse(screen.getByTestId('card-menu').dataset.items || '[]');
        expect(items).toContain(EntityMenuItems.SHARE);
        expect(items).not.toContain(EntityMenuItems.DELETE);
    });
});
