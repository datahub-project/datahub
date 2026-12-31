import { Button, Dropdown, Icon } from '@components';
import { Plus } from '@phosphor-icons/react/dist/csr/Plus';
import React, { useMemo, useState } from 'react';
import styled from 'styled-components';

import { usePageTemplateContext } from '@app/homeV3/context/PageTemplateContext';
import useAddModuleMenu from '@app/homeV3/template/components/addModuleMenu/useAddModuleMenu';
import { ModulePositionInput, RowSide } from '@app/homeV3/template/types';

type AddModuleButtonOrientation = 'vertical' | 'horizontal';

const Wrapper = styled.div<{ $isHidden: boolean }>`
    ${({ $isHidden }) => $isHidden && `visibility: hidden;`}
`;

const StyledDropdownContainer = styled.div`
    max-width: 335px;

    .ant-dropdown-menu {
        border-radius: 12px;
    }

    &&& {
        .ant-dropdown-menu-sub {
            border-radius: 12px;
        }
    }
`;

const StyledButton = styled(Button)<{ $orientation: AddModuleButtonOrientation; $opened?: boolean }>`
    ${(props) =>
        props.$orientation === 'vertical'
            ? `
                height: 100%;
                width: 32px;
            `
            : `
                width: 32px;
                width: 100%;
            `}

    justify-content: center;
    background: ${(props) => props.theme.colors.bgSurface};

    :hover {
        background: ${(props) => props.theme.colors.bgHover};
    }
`;

const StyledVisibleOnHoverButton = styled(StyledButton)`
    visibility: hidden;

    ${Wrapper}:hover & {
        visibility: visible;
    }
`;

interface Props {
    orientation: AddModuleButtonOrientation;
    className?: string;
    rowIndex?: number;
    rowSide?: RowSide;
    /** Where in the row to insert, when not simply the start or end of its side. */
    moduleIndex?: number;
}

export default function AddModuleButton({ orientation, className, rowIndex, rowSide, moduleIndex }: Props) {
    const { isTemplateEditable } = usePageTemplateContext();
    const [isOpened, setIsOpened] = useState<boolean>(false);

    const ButtonComponent = useMemo(() => (isOpened ? StyledButton : StyledVisibleOnHoverButton), [isOpened]);

    // Create position object for the menu
    const position: ModulePositionInput = {
        rowIndex,
        rowSide,
        moduleIndex,
    };

    const closeMenu = () => setIsOpened(false);

    const menu = useAddModuleMenu(position, closeMenu);

    const onClick = (e: React.MouseEvent<HTMLButtonElement, MouseEvent>) => {
        // FYI: Antd can open dropdown in the cursor's position only for contextMenu trigger
        // we handle left click and emit contextmenu event instead to open the dropdown in the cursor's position
        const event = new MouseEvent('contextmenu', {
            bubbles: true,
            cancelable: true,
            clientX: e.clientX,
            clientY: e.clientY,
        });
        event.target?.dispatchEvent(event);

        setIsOpened(true);
    };

    return (
        <Wrapper className={className} $isHidden={!isTemplateEditable} data-testid="add-button-container">
            <Dropdown
                open={isOpened}
                trigger={['click', 'contextMenu']}
                onOpenChange={(open) => setIsOpened(open)}
                dropdownRender={(originNode) => <StyledDropdownContainer>{originNode}</StyledDropdownContainer>}
                menu={menu}
                resetDefaultMenuStyles
            >
                <ButtonComponent
                    $orientation={orientation}
                    color="gray"
                    variant="text"
                    size="xs"
                    onClick={onClick}
                    data-testid="add-module-button"
                >
                    <Icon icon={Plus} color="primary" />
                </ButtonComponent>
            </Dropdown>
        </Wrapper>
    );
}
