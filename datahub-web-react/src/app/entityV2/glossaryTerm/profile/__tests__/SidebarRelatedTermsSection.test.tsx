import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import SidebarRelatedTermsSection from '@app/entityV2/glossaryTerm/profile/SidebarRelatedTermsSection';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const TERM = 'urn:li:glossaryTerm:current';

const { relationshipsQuery, entityState } = vi.hoisted(() => ({
    relationshipsQuery: vi.fn(),
    entityState: { canManageEntity: true },
}));

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: () => ({ urn: TERM, entityData: { privileges: { canManageEntity: entityState.canManageEntity } } }),
    useRefetch: () => vi.fn(),
    useRouteToTab: () => vi.fn(),
}));

vi.mock('@graphql/glossary.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useGetTermRelationshipPagesQuery: relationshipsQuery,
}));

const term = (name: string) => ({
    entity: { urn: `urn:li:glossaryTerm:${name}`, type: EntityType.GlossaryTerm, name, properties: { name } },
});

/** Serves the term's relationships, as the pages of each type and direction. */
function serve(pages: Record<string, { total: number; relationships: ReturnType<typeof term>[] }>) {
    relationshipsQuery.mockReturnValue({ data: { glossaryTerm: { urn: TERM, ...pages } }, error: undefined });
}

function renderSection() {
    return render(
        <MockedProvider mocks={[]} addTypename={false}>
            <TestPageContainer>
                <SidebarRelatedTermsSection />
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('SidebarRelatedTermsSection', () => {
    beforeEach(() => {
        relationshipsQuery.mockReset();
        entityState.canManageEntity = true;
    });

    it('is hidden for a term with no relationships', () => {
        serve({});
        renderSection();
        expect(screen.queryByTestId(/^sidebar-relationship-group-/)).not.toBeInTheDocument();
    });

    it('lists each direction of a type under its own name when the type is opened', () => {
        serve({
            hasValue: { total: 1, relationships: [term('red')] },
            isValueOf: { total: 1, relationships: [term('color')] },
        });
        renderSection();

        fireEvent.click(screen.getByTestId('sidebar-relationship-group-Valid values / Valid value for'));

        expect(screen.getAllByTestId('sidebar-relationship-direction').map((label) => label.textContent)).toEqual([
            'Valid values',
            'Valid value for',
        ]);
        expect(screen.getByTestId('sidebar-related-term-red')).toBeInTheDocument();
        expect(screen.getByTestId('sidebar-related-term-color')).toBeInTheDocument();
    });

    it('shows how many relationships there are when some are not listed', () => {
        serve({ relatedTo: { total: 12, relationships: [term('profit')] } });
        const { container } = renderSection();

        fireEvent.click(screen.getByTestId('sidebar-relationship-group-Related to'));

        expect(container).toHaveTextContent('View all 12');
    });

    it('offers no add to a viewer who cannot manage the term', () => {
        entityState.canManageEntity = false;
        serve({ relatedTo: { total: 1, relationships: [term('profit')] } });
        renderSection();

        // The only buttons left are the ones that open a relationship type.
        screen
            .getAllByRole('button')
            .forEach((button) => expect(button.dataset.testid).toMatch(/^sidebar-relationship-group-/));
    });
});
