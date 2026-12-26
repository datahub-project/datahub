import React, { useCallback, useEffect, useMemo, useState } from 'react';
import styled from 'styled-components';

import { Dropdown } from '@components/components/Dropdown';
import useConvertedAntdMenu from '@components/components/Menu/hooks/useConvertedAntdMenu';
import { MenuProps } from '@components/components/Menu/types';

const StyledDropdownContainer = styled.div`
    max-width: 335px;

    &&& .ant-dropdown-menu {
        border-radius: 12px;
        background-color: ${(props) => props.theme.colors.bgOverlay};
        box-shadow: ${(props) => props.theme.colors.shadowMd};
    }

    &&& .ant-dropdown-menu-item,
    &&& .ant-dropdown-menu-submenu-title,
    &&& .ant-dropdown-menu-item-group-title {
        color: ${(props) => props.theme.colors.text};
    }

    &&& .ant-dropdown-menu-item:hover,
    &&& .ant-dropdown-menu-item-active,
    &&& .ant-dropdown-menu-submenu-title:hover {
        background-color: ${(props) => props.theme.colors.bgHover};
    }

    &&& .ant-dropdown-menu-item-disabled,
    &&& .ant-dropdown-menu-item-disabled:hover {
        color: ${(props) => props.theme.colors.textDisabled};
        background-color: transparent;
    }

    &&& .ant-dropdown-menu-item-divider {
        background-color: ${(props) => props.theme.colors.border};
    }

    &&& {
        .ant-dropdown-menu-sub {
            border-radius: 12px;
            background-color: ${(props) => props.theme.colors.bgOverlay};
        }
    }
`;

export function Menu({ children, items, open, onOpenChange, ...props }: React.PropsWithChildren<MenuProps>) {
    const convertedMenu = useConvertedAntdMenu(items);

    // Submenus are portaled outside the dropdown, so hiding the dropdown (e.g. with Escape) leaves an
    // open submenu on screen. Their open state is controlled here so it can be cleared with the menu.
    const [openKeys, setOpenKeys] = useState<string[]>([]);
    const isClosed = open === false;

    useEffect(() => {
        if (isClosed) setOpenKeys([]);
    }, [isClosed]);

    const handleOpenChange = useCallback<NonNullable<MenuProps['onOpenChange']>>(
        (isOpen, info) => {
            if (!isOpen) setOpenKeys([]);
            onOpenChange?.(isOpen, info);
        },
        [onOpenChange],
    );

    // A closed menu shows no submenu. Its keys are dropped in the same render, and a submenu under the
    // pointer that asks to reopen while the dropdown fades out is ignored.
    const menu = useMemo(
        () => ({
            ...convertedMenu,
            openKeys: isClosed ? [] : openKeys,
            onOpenChange: (keys: string[]) => {
                if (!isClosed) setOpenKeys(keys);
            },
        }),
        [convertedMenu, openKeys, isClosed],
    );

    return (
        <Dropdown
            {...props}
            open={open}
            onOpenChange={handleOpenChange}
            dropdownRender={(originNode) => <StyledDropdownContainer>{originNode}</StyledDropdownContainer>}
            menu={menu}
            // The hidden dropdown must still re-render its menu, or the cleared keys never reach it.
            fresh
            resetDefaultMenuStyles
        >
            {children}
        </Dropdown>
    );
}
