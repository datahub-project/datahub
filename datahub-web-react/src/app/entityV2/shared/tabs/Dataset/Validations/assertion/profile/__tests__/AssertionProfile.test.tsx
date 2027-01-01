import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { AssertionProfile } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/AssertionProfile';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { AssertionType, EntityType } from '@types';

const { entityState, upsertDataContract } = vi.hoisted(() => ({
    entityState: { canEditDataContract: false },
    upsertDataContract: vi.fn(),
}));

vi.mock('@app/entityV2/shared/EntityContext', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useEntityData: () => ({
        urn: 'urn:li:dataset:(urn:li:dataPlatform:hive,my_table,PROD)',
        entityData: { privileges: { canEditDataContract: entityState.canEditDataContract } },
        loading: false,
    }),
}));

vi.mock('@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/actions/useIsContractsEnabled', () => ({
    useIsContractsEnabled: () => true,
}));

vi.mock('@graphql/contract.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useUpsertDataContractMutation: () => [upsertDataContract],
}));

vi.mock('@src/graphql/assertion.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useGetAssertionWithRunEventsQuery: () => ({
        loading: false,
        refetch: vi.fn(),
        data: {
            assertion: {
                urn: 'urn:li:assertion:1',
                type: EntityType.Assertion,
                info: { type: AssertionType.Custom, customAssertion: { type: 'My Custom Check' } },
                runEvents: { runEvents: [] },
            },
        },
    }),
}));

const renderProfile = () =>
    render(
        <MockedProvider>
            <TestPageContainer>
                <AssertionProfile urn="urn:li:assertion:1" close={() => {}} />
            </TestPageContainer>
        </MockedProvider>,
    );

describe('assertion profile contract action', () => {
    beforeEach(() => {
        upsertDataContract.mockReset();
        upsertDataContract.mockResolvedValue({ errors: undefined });
    });

    it('disables adding to the contract and explains why without permission', async () => {
        entityState.canEditDataContract = false;
        renderProfile();

        await userEvent.click(screen.getByTitle('You do not have permission to edit the contract'));

        expect(upsertDataContract).not.toHaveBeenCalled();
        expect(screen.queryByTitle('Add to contract')).not.toBeInTheDocument();
    });

    it('adds the assertion to the contract with permission', async () => {
        entityState.canEditDataContract = true;
        renderProfile();

        await userEvent.click(screen.getByTitle('Add to contract'));

        expect(upsertDataContract).toHaveBeenCalled();
    });
});
