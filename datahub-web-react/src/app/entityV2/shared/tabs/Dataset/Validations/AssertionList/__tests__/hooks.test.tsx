import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { useAssertionsTableColumns } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/hooks';
import { AssertionListTableRow } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/types';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { AssertionInfo, AssertionType } from '@types';

// The list's action column transitively imports the assertion builder, whose CronBuilder loads
// react-js-cron's stylesheet. Its `:has(> ...)` selector crashes jsdom's nwsapi.
vi.mock('@components/components/CronBuilder', () => ({ CronBuilder: () => null }));

const { entityState, upsertDataContract } = vi.hoisted(() => ({
    entityState: { loading: false, canEditDataContract: false },
    upsertDataContract: vi.fn(),
}));

vi.mock('@app/entityV2/shared/EntityContext', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useEntityData: () => ({
        urn: 'urn:li:dataset:(urn:li:dataPlatform:hive,my_table,PROD)',
        entityData: { privileges: { canEditDataContract: entityState.canEditDataContract } },
        loading: entityState.loading,
    }),
}));

vi.mock('@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/actions/useIsContractsEnabled', () => ({
    useIsContractsEnabled: () => true,
}));

vi.mock('@graphql/contract.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useUpsertDataContractMutation: () => [upsertDataContract],
}));

const buildRow = (info: Partial<AssertionInfo>): AssertionListTableRow =>
    ({
        urn: 'urn:li:assertion:1',
        type: info.type,
        assertion: { urn: 'urn:li:assertion:1', info },
    }) as unknown as AssertionListTableRow;

function Cell({ row, columnKey }: { row: AssertionListTableRow; columnKey: string }) {
    const columns = useAssertionsTableColumns({
        contract: undefined,
        refetch: () => {},
    });
    const column = columns.find((c) => c.key === columnKey);
    return <div data-testid="cell">{column?.render?.(row, 0)}</div>;
}

const renderCell = (info: Partial<AssertionInfo>, columnKey: string) =>
    render(
        <MockedProvider>
            <TestPageContainer>
                <Cell row={buildRow(info)} columnKey={columnKey} />
            </TestPageContainer>
        </MockedProvider>,
    );

const renderTypeCell = (info: Partial<AssertionInfo>) => renderCell(info, 'type');

describe('assertion list type column', () => {
    it('shows the custom type under Custom', () => {
        renderTypeCell({
            type: AssertionType.Custom,
            customAssertion: { type: 'My Custom Category' } as AssertionInfo['customAssertion'],
        });
        expect(screen.getByText('Custom')).toBeInTheDocument();
        expect(screen.getByText('My Custom Category')).toBeInTheDocument();
    });

    it('shows only Custom when the custom assertion has no custom type', () => {
        renderTypeCell({ type: AssertionType.Custom });
        expect(screen.getByTestId('cell')).toHaveTextContent(/^Custom$/);
    });

    it('leaves native types on one line', () => {
        renderTypeCell({ type: AssertionType.Volume });
        expect(screen.getByTestId('cell')).toHaveTextContent(/^Volume$/);
    });
});

describe('assertion list contract action', () => {
    beforeEach(() => {
        upsertDataContract.mockReset();
        upsertDataContract.mockResolvedValue({ errors: undefined });
        entityState.loading = false;
    });

    const openActionsMenu = async () => {
        renderCell({ type: AssertionType.Freshness }, 'actions');
        await userEvent.click(screen.getByTestId('assertion-more-options'));
        return screen.findByText('Add to contract');
    };

    it('disables adding to the contract and explains why without permission', async () => {
        entityState.canEditDataContract = false;
        const addToContract = await openActionsMenu();

        await userEvent.click(addToContract);
        expect(upsertDataContract).not.toHaveBeenCalled();

        fireEvent.mouseEnter(addToContract.parentElement as HTMLElement);
        expect(await screen.findByText('You do not have permission to edit the contract')).toBeInTheDocument();
    });

    it('adds the assertion to the contract with permission', async () => {
        entityState.canEditDataContract = true;
        const addToContract = await openActionsMenu();

        await userEvent.click(addToContract);
        expect(upsertDataContract).toHaveBeenCalled();
    });
});
