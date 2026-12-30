import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';

import { EntityContext } from '@app/entityV2/shared/EntityContext';
import SectionActionButton from '@app/entityV2/shared/containers/profile/sidebar/SectionActionButton';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

function renderButton(isSnapshot: boolean) {
    render(
        <MockedProvider mocks={[]}>
            <TestPageContainer>
                <EntityContext.Provider value={{ entityData: { versionProperties: { isSnapshot } } } as never}>
                    <SectionActionButton button="Edit" onClick={vi.fn()} />
                </EntityContext.Provider>
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('SectionActionButton', () => {
    it('is not shown on the page of a snapshot', () => {
        renderButton(true);
        expect(screen.queryByText('Edit')).not.toBeInTheDocument();
    });

    it('is shown on the page of a live entity', () => {
        renderButton(false);
        expect(screen.getByText('Edit')).toBeInTheDocument();
    });
});
