import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';

import EntityName from '@app/entityV2/shared/containers/profile/header/EntityName';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const updateName = vi.fn(() => Promise.resolve({}));

vi.mock('@graphql/mutations.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useUpdateNameMutation: () => [updateName, { loading: false }],
}));

vi.mock('@app/entityV2/shared/EntityContext', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useEntityData: () => ({
        urn: 'urn:li:dataProduct:product',
        entityType: EntityType.DataProduct,
        entityData: { urn: 'urn:li:dataProduct:product', properties: { name: 'Product' } },
    }),
    useRefetch: () => vi.fn(),
}));

function renameTo(value: string) {
    render(
        <MockedProvider>
            <TestPageContainer>
                <EntityName isNameEditable />
            </TestPageContainer>
        </MockedProvider>,
    );
    fireEvent.click(screen.getByRole('button', { name: /edit/i }));
    const input = screen.getByRole('textbox');
    fireEvent.change(input, { target: { value } });
    fireEvent.keyDown(input, { key: 'Enter', keyCode: 13 });
    fireEvent.keyUp(input, { key: 'Enter', keyCode: 13 });
}

describe('EntityName', () => {
    beforeEach(() => updateName.mockClear());

    it('does not save a blank name', () => {
        renameTo('   ');

        expect(updateName).not.toHaveBeenCalled();
        expect(screen.getByText('Product')).toBeInTheDocument();
    });

    it('saves a new name', () => {
        renameTo('New product');

        expect(updateName).toHaveBeenCalledWith({
            variables: { input: { name: 'New product', urn: 'urn:li:dataProduct:product' } },
        });
    });
});
