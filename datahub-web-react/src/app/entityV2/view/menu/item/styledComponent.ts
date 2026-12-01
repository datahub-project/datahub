import React from 'react';
import styled from 'styled-components';

// Rendered as the `label` of a dropdown menu item, which already provides the item's padding and hover state.
const StyledMenuItem = styled.div<{ $disabled?: boolean }>`
    background-color: transparent;
    cursor: ${(props) => (props.$disabled ? 'not-allowed' : 'pointer')};
    color: ${(props) => (props.$disabled ? props.theme.colors.textDisabled : 'inherit')};

    a {
        color: inherit;
    }
`;

type MenuItemStyleProps = React.HTMLAttributes<HTMLDivElement> & {
    disabled?: boolean;
    onClick?: React.MouseEventHandler<HTMLDivElement>;
    'data-testid'?: string;
};

export const MenuItemStyle = ({ disabled, onClick, ...rest }: MenuItemStyleProps) =>
    React.createElement(StyledMenuItem, {
        ...rest,
        $disabled: disabled,
        'aria-disabled': disabled || undefined,
        onClick: disabled ? undefined : onClick,
    });
