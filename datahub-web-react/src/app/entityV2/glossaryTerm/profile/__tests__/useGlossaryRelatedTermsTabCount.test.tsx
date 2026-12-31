import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import useGlossaryRelatedTermsTabCount from '@app/entityV2/glossaryTerm/profile/useGlossaryRelatedTermsTabCount';

const { groupsState } = vi.hoisted(() => ({ groupsState: { total: 0, loaded: false } }));

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: () => ({ urn: 'urn:li:glossaryTerm:current' }),
}));

vi.mock('@app/entityV2/glossaryTerm/profile/useTermRelationshipGroups', () => ({
    default: () => groupsState,
}));

function CountProbe() {
    const count = useGlossaryRelatedTermsTabCount();
    return <div data-testid="count">{count === undefined ? 'none' : String(count)}</div>;
}

describe('useGlossaryRelatedTermsTabCount', () => {
    it('counts the related terms the tab lists, once they have loaded', () => {
        groupsState.loaded = false;
        const { rerender } = render(<CountProbe />);
        expect(screen.getByTestId('count')).toHaveTextContent('none');

        groupsState.loaded = true;
        groupsState.total = 5;
        rerender(<CountProbe />);
        expect(screen.getByTestId('count')).toHaveTextContent('5');
    });
});
