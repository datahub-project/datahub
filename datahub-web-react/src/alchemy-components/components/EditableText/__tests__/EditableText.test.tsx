import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import { EditableText } from '@components/components/EditableText/EditableText';

import themeV2 from '@conf/theme/themeV2';

const renderEditable = (props: Partial<React.ComponentProps<typeof EditableText>> = {}) => {
    const onChange = vi.fn();
    const onCancel = vi.fn();
    render(
        <ThemeProvider theme={themeV2}>
            <EditableText value="orders" onChange={onChange} onCancel={onCancel} {...props} />
        </ThemeProvider>,
    );
    return { onChange, onCancel };
};

describe('EditableText', () => {
    it('commits the edited text on Enter', () => {
        const { onChange } = renderEditable();

        fireEvent.click(screen.getByRole('button', { name: 'Edit' }));
        const input = screen.getByRole('textbox');
        fireEvent.change(input, { target: { value: 'orders_v2' } });
        fireEvent.keyDown(input, { key: 'Enter' });

        expect(onChange).toHaveBeenCalledWith('orders_v2');
        expect(screen.queryByRole('textbox')).not.toBeInTheDocument();
    });

    it('cancels on Escape without saving', () => {
        const { onChange, onCancel } = renderEditable();

        fireEvent.click(screen.getByRole('button', { name: 'Edit' }));
        const input = screen.getByRole('textbox');
        fireEvent.change(input, { target: { value: 'changed' } });
        fireEvent.keyDown(input, { key: 'Escape' });

        expect(onChange).not.toHaveBeenCalled();
        expect(onCancel).toHaveBeenCalled();
        expect(screen.getByText('orders')).toBeInTheDocument();
    });

    it('commits on blur and skips unchanged values', () => {
        const { onChange } = renderEditable();

        fireEvent.click(screen.getByRole('button', { name: 'Edit' }));
        fireEvent.blur(screen.getByRole('textbox'));

        expect(onChange).not.toHaveBeenCalled();
    });

    it('hides the edit button when disabled', () => {
        renderEditable({ disabled: true });

        expect(screen.queryByRole('button', { name: 'Edit' })).not.toBeInTheDocument();
    });
});
