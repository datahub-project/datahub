import { toast } from '@components';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';

import { ActionsColumn } from '@app/entityV2/ownership/table/ActionsColumn';
import themes from '@conf/theme/themes';

import { EntityType, OwnershipTypeEntity } from '@types';

const { deleteOwnershipType } = vi.hoisted(() => ({
    deleteOwnershipType: vi.fn(),
}));

vi.mock('@graphql/ownership.generated', () => ({
    useDeleteOwnershipTypeMutation: () => [deleteOwnershipType],
}));

vi.mock('@components/components/Menu', () => ({
    Menu: ({
        items,
        children,
    }: {
        items: Array<{ key: string; title: string; onClick: () => void }>;
        children: React.ReactNode;
    }) => (
        <div>
            {children}
            {items.map((item) => (
                <button type="button" key={item.key} onClick={item.onClick}>
                    {item.title}
                </button>
            ))}
        </div>
    ),
}));

vi.mock('@app/sharedV2/modals/ConfirmationModal', () => ({
    ConfirmationModal: ({
        isOpen,
        handleConfirm,
        handleClose,
        modalTitle,
        modalText,
    }: {
        isOpen: boolean;
        handleConfirm: () => void;
        handleClose: () => void;
        modalTitle?: string;
        modalText?: string;
    }) =>
        isOpen ? (
            <div>
                <div>{modalTitle}</div>
                <div>{modalText}</div>
                <button type="button" aria-label="Cancel" data-testid="modal-cancel-button" onClick={handleClose} />
                <button type="button" aria-label="Confirm" data-testid="modal-confirm-button" onClick={handleConfirm} />
            </div>
        ) : null,
}));

const URN = 'urn:li:ownershipType:architect';

const buildOwnershipType = (urn: string, name: string): OwnershipTypeEntity =>
    ({
        urn,
        type: EntityType.CustomOwnershipType,
        info: { name },
    }) as OwnershipTypeEntity;

const renderActions = (ownershipType = buildOwnershipType(URN, 'Architect')) =>
    render(
        <ThemeProvider theme={themes.themeV2}>
            <ActionsColumn
                ownershipType={ownershipType}
                setIsOpen={vi.fn()}
                setOwnershipType={vi.fn()}
                refetch={vi.fn()}
            />
        </ThemeProvider>,
    );

describe('ActionsColumn', () => {
    beforeEach(() => {
        deleteOwnershipType.mockReset();
        deleteOwnershipType.mockResolvedValue({});
        vi.spyOn(toast, 'success').mockImplementation(() => 'id');
        vi.spyOn(toast, 'error').mockImplementation(() => 'id');
    });

    afterEach(() => {
        vi.restoreAllMocks();
    });

    it('asks for confirmation before deleting', async () => {
        renderActions();

        fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
        expect(screen.getByText('Delete Architect?')).toBeInTheDocument();
        expect(screen.getByText(/will be removed as an owner/)).toBeInTheDocument();
        expect(deleteOwnershipType).not.toHaveBeenCalled();

        fireEvent.click(screen.getByTestId('modal-confirm-button'));

        // The dialog closes on confirm, so the delete can't be sent twice while it is in flight.
        expect(screen.queryByTestId('modal-confirm-button')).not.toBeInTheDocument();
        await waitFor(() => expect(deleteOwnershipType).toHaveBeenCalledTimes(1));
        expect(deleteOwnershipType).toHaveBeenCalledWith({ variables: { urn: URN } });
    });

    it('tells the user that owners keep a built-in type', () => {
        renderActions(buildOwnershipType('urn:li:ownershipType:__system__technical_owner', 'Technical Owner'));

        fireEvent.click(screen.getByRole('button', { name: 'Delete' }));

        expect(screen.getByText(/Existing owners keep it/)).toBeInTheDocument();
        expect(screen.queryByText(/will be removed as an owner/)).not.toBeInTheDocument();
    });

    it('does not delete when the confirmation is cancelled', () => {
        renderActions();

        fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
        fireEvent.click(screen.getByTestId('modal-cancel-button'));

        expect(deleteOwnershipType).not.toHaveBeenCalled();
        expect(screen.queryByText('Delete Architect?')).not.toBeInTheDocument();
    });
});
