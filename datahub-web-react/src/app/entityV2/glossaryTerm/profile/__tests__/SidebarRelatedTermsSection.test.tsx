import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import SidebarRelatedTermsSection from '@app/entityV2/glossaryTerm/profile/SidebarRelatedTermsSection';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const THIS_URN = 'urn:li:glossaryTerm:current';

const { entityState, relatedTermsQuery } = vi.hoisted(() => ({
    entityState: { canManageEntity: true },
    relatedTermsQuery: vi.fn(),
}));

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: () => ({
        urn: THIS_URN,
        entityData: { privileges: { canManageEntity: entityState.canManageEntity } },
    }),
    useRouteToTab: () => vi.fn(),
}));
vi.mock('@graphql/glossary.generated', () => ({
    useGetRelatedTermsQuery: (...args: unknown[]) => relatedTermsQuery(...args),
}));
vi.mock('@app/entityV2/glossaryTerm/profile/useRemoveTermRelationship', () => ({
    default: () => ({ requestRemove: vi.fn(), removeConfirmationModal: null }),
}));

const term = (id: string) => ({
    entity: { urn: `urn:li:glossaryTerm:${id}`, type: EntityType.GlossaryTerm, name: id, properties: { name: id } },
});

function renderSection(relationships: Record<string, unknown>) {
    relatedTermsQuery.mockReturnValue({ data: { glossaryTerm: { urn: THIS_URN, ...relationships } }, loading: false });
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
        entityState.canManageEntity = true;
        relatedTermsQuery.mockReset();
    });

    it('is hidden for a term with no relationships', () => {
        renderSection({});
        expect(screen.queryByText('Related Terms')).not.toBeInTheDocument();
    });

    it('lists each direction of a type under its own name when the type is opened', () => {
        renderSection({
            hasValue: { total: 1, relationships: [term('red')] },
            isValueOf: { total: 1, relationships: [term('color')] },
        });

        fireEvent.click(screen.getByTestId('sidebar-relationship-group-HasValue'));

        expect(screen.getByText('Valid values')).toBeInTheDocument();
        expect(screen.getByText('Valid value for')).toBeInTheDocument();
        expect(screen.getByTestId('sidebar-related-term-red')).toBeInTheDocument();
        expect(screen.getByTestId('sidebar-related-term-color')).toBeInTheDocument();
    });

    it('offers no add to a viewer who cannot manage the term', () => {
        entityState.canManageEntity = false;
        renderSection({ relatedTerms: { total: 1, relationships: [term('profit')] } });

        expect(screen.getByText('Related Terms')).toBeInTheDocument();
        expect(screen.queryByTestId('sidebar-add-related-terms')).not.toBeInTheDocument();
    });
});
