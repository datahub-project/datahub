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
    }: {
        isOpen: boolean;
        handleConfirm: () => void;
        handleClose: () => void;
        modalTitle?: string;
    }) =>
        isOpen ? (
            <div>
                <div>{modalTitle}</div>
                <button type="button" aria-label="Cancel" data-testid="modal-cancel-button" onClick={handleClose} />
                <button type="button" aria-label="Confirm" data-testid="modal-confirm-button" onClick={handleConfirm} />
            </div>
        ) : null,
}));

const URN = 'urn:li:ownershipType:architect';

const ownershipType: OwnershipTypeEntity = {
    urn: URN,
    type: EntityType.CustomOwnershipType,
    info: { name: 'Architect' },
} as OwnershipTypeEntity;

const renderActions = () =>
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
        expect(deleteOwnershipType).not.toHaveBeenCalled();

        fireEvent.click(screen.getByTestId('modal-confirm-button'));

        await waitFor(() => expect(deleteOwnershipType).toHaveBeenCalledWith({ variables: { urn: URN } }));
        await waitFor(() => expect(screen.queryByTestId('modal-confirm-button')).not.toBeInTheDocument());
    });

    it('does not delete when the confirmation is cancelled', () => {
        renderActions();

        fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
        fireEvent.click(screen.getByTestId('modal-cancel-button'));

        expect(deleteOwnershipType).not.toHaveBeenCalled();
        expect(screen.queryByText('Delete Architect?')).not.toBeInTheDocument();
    });
});
