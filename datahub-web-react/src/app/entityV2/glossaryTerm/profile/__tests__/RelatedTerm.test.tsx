import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import RelatedTerm from '@app/entityV2/glossaryTerm/profile/RelatedTerm';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { Entity, EntityType } from '@types';

const OTHER_TERM_URN = 'urn:li:glossaryTerm:other';

// The card offers removal on a glossary term's page.
vi.mock('@app/entityV2/shared/EntityContext', async () => ({
    ...(await vi.importActual<object>('@app/entityV2/shared/EntityContext')),
    useEntityData: () => ({ urn: 'urn:li:glossaryTerm:current', entityType: EntityType.GlossaryTerm }),
}));

const OTHER_TERM = {
    urn: OTHER_TERM_URN,
    type: EntityType.GlossaryTerm,
    name: 'other',
    properties: { name: 'Other Term' },
} as Entity;

// Exposes the card's menu items instead of rendering the real dropdown, which needs a signed-in user.
vi.mock('@app/entityV2/shared/EntityDropdown/MoreOptionsMenuAction', () => ({
    default: ({ menuItems }: { menuItems: Set<number> }) => (
        <div data-testid="card-menu" data-items={JSON.stringify([...menuItems])} />
    ),
}));

const renderRelatedTerm = (entity: Entity, onRemove?: (displayName: string) => void) =>
    render(
        <MockedProvider mocks={[]} addTypename={false}>
            <TestPageContainer>
                <RelatedTerm
                    item={{ urn: entity.urn, entity, isIncoming: false, groupKey: 'HasA' }}
                    typeBadge="Contains"
                    typePill={{ colorIndex: 0 }}
                    onRemove={onRemove}
                />
            </TestPageContainer>
        </MockedProvider>,
    );

describe('RelatedTerm', () => {
    it('offers no removal when the relationship cannot be removed here', () => {
        renderRelatedTerm(OTHER_TERM);
        expect(screen.getByText('Other Term')).toBeInTheDocument();
        expect(screen.queryByText('Remove Relationship')).not.toBeInTheDocument();
    });

    it('asks to remove the relationship, naming the term', () => {
        const onRemove = vi.fn();
        renderRelatedTerm(OTHER_TERM, onRemove);
        fireEvent.click(screen.getByText('Remove Relationship'));
        expect(onRemove).toHaveBeenCalledWith('Other Term');
    });

    it('does not offer Delete in the card menu', () => {
        renderRelatedTerm(OTHER_TERM);

        const items: EntityMenuItems[] = JSON.parse(screen.getByTestId('card-menu').dataset.items || '[]');
        expect(items).toContain(EntityMenuItems.SHARE);
        expect(items).not.toContain(EntityMenuItems.DELETE);
    });
});
