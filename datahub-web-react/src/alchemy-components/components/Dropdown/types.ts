import { DropdownProps as AntdDropdownProps } from 'antd';

export type DropdownProps = Pick<
    AntdDropdownProps,
    | 'open'
    | 'overlayClassName'
    | 'disabled'
    | 'dropdownRender'
    | 'onOpenChange'
    | 'placement'
    | 'menu'
    | 'trigger'
    | 'destroyPopupOnHide'
    | 'overlayStyle'
> & {
    resetDefaultMenuStyles?: boolean;
    // Re-render the popup content while it is hidden. antd forwards it to rc-trigger.
    fresh?: boolean;
    dataTestId?: string;
};
