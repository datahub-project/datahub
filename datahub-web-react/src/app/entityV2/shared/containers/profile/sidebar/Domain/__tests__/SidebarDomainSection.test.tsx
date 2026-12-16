import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { SidebarDomainSection } from '@app/entityV2/shared/containers/profile/sidebar/Domain/SidebarDomainSection';

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: vi.fn(),
    useMutationUrn: () => 'urn:li:repository:repo',
    useRefetch: () => vi.fn(),
}));
vi.mock('@graphql/mutations.generated', () => ({ useUnsetDomainMutation: () => [vi.fn()] }));
vi.mock('@app/sharedV2/reloadableContext/hooks/useReloadableContext', () => ({
    useReloadableContext: () => ({ reloadByKeyType: vi.fn() }),
}));
vi.mock('@app/entityV2/shared/containers/profile/sidebar/SidebarSection', () => ({
    SidebarSection: ({ content }: { content: React.ReactNode }) => <div>{content}</div>,
}));
vi.mock('@app/entityV2/shared/containers/profile/sidebar/SectionActionButton', () => ({ default: () => null }));
vi.mock('@app/entityV2/shared/containers/profile/sidebar/Domain/SetDomainModal', () => ({
    SetDomainModal: () => null,
}));
vi.mock('@app/sharedV2/modals/ConfirmationModal', () => ({ ConfirmationModal: () => null }));
vi.mock('@app/sharedV2/tags/DomainLink', () => ({
    DomainLink: ({ closable }: { closable?: boolean }) => (
        <div data-testid="domain-link" data-closable={String(!!closable)} />
    ),
}));

function renderSection(canEditDomains: boolean, props: React.ComponentProps<typeof SidebarDomainSection> = {}) {
    vi.mocked(useEntityData).mockReturnValue({
        urn: 'urn:li:repository:repo',
        entityType: 'REPOSITORY',
        entityData: {
            domain: { associatedUrn: 'urn:li:repository:repo', domain: { urn: 'urn:li:domain:d', type: 'DOMAIN' } },
            privileges: { canEditDomains },
        },
    } as unknown as ReturnType<typeof useEntityData>);
    render(<SidebarDomainSection {...props} />);
    return screen.getByTestId('domain-link').getAttribute('data-closable');
}

describe('SidebarDomainSection remove button', () => {
    it('lets a user who can edit domains remove the domain', () => {
        expect(renderSection(true)).toBe('true');
    });

    it('hides remove from a user who cannot edit domains', () => {
        expect(renderSection(false)).toBe('false');
    });

    it('hides remove for update-only sections such as data products', () => {
        expect(renderSection(true, { properties: { updateOnly: true } })).toBe('false');
    });
});
