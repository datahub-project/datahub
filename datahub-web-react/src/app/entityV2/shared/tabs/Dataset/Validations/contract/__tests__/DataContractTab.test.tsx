import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';

import { DataContractTab } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/DataContractTab';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const NO_PERMISSION = "You do not have permission to edit this asset's contract";

const entityState = vi.hoisted(() => ({
    loading: false,
    entityData: null as { privileges: { canEditDataContract: boolean } } | null,
    contract: null as object | null,
}));

vi.mock('@app/entityV2/shared/EntityContext', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useEntityData: () => ({
        urn: 'urn:li:dataset:(urn:li:dataPlatform:hive,my_table,PROD)',
        entityData: entityState.entityData,
        loading: entityState.loading,
    }),
}));

vi.mock('@graphql/contract.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useGetDatasetContractQuery: () => ({ data: { dataset: { contract: entityState.contract } }, refetch: vi.fn() }),
}));

function renderTab({
    loading = false,
    canEditDataContract,
    contract = null,
}: {
    loading?: boolean;
    canEditDataContract?: boolean;
    contract?: object | null;
}) {
    entityState.loading = loading;
    entityState.entityData = canEditDataContract === undefined ? null : { privileges: { canEditDataContract } };
    entityState.contract = contract;
    render(
        <MockedProvider>
            <TestPageContainer>
                <DataContractTab />
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('DataContractTab', () => {
    it('disables Create and explains why when the user cannot edit the contract', async () => {
        renderTab({ canEditDataContract: false });

        const create = screen.getByTestId('create-contract-button');
        expect(create).toBeDisabled();
        fireEvent.mouseEnter(create.parentElement as HTMLElement);
        expect(await screen.findByText(NO_PERMISSION)).toBeInTheDocument();
    });

    it('enables Create when the user can edit the contract', () => {
        renderTab({ canEditDataContract: true });

        expect(screen.getByTestId('create-contract-button')).toBeEnabled();
    });

    it('does not show Create as disabled while the entity is loading', () => {
        renderTab({ loading: true });

        expect(screen.getByTestId('create-contract-button')).toBeEnabled();
    });

    it('disables Edit on an existing contract when the user cannot edit it', () => {
        renderTab({ canEditDataContract: false, contract: { urn: 'urn:li:dataContract:my_contract' } });

        expect(screen.getByRole('button', { name: /edit/i })).toBeDisabled();
    });
});
