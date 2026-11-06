import React from 'react';
import styled from 'styled-components';

const OptionList = styled.ul`
    list-style: none;
    margin: 0;
    padding: 7px;
    background-color: ${(props) => props.theme.colors.bg};
`;

const OptionItem = styled.li<{ $isSelected: boolean; $isClickable: boolean }>`
    padding: 0;
    line-height: 22px;
    border-radius: 4px;
    ${(props) => props.$isClickable && 'cursor: pointer;'}
    ${(props) => props.$isSelected && `background-color: ${props.theme.colors.bgSelectedSubtle};`}
`;

export type OptionMenuItem = {
    key: React.Key;
    label: React.ReactNode;
    style?: React.CSSProperties;
    onClick?: () => void;
};

type OptionMenuProps = {
    items: OptionMenuItem[];
    selectedKeys?: string[];
    style?: React.CSSProperties;
    className?: string;
};

/** A plain vertical list of filter options; each item's label renders its own control. */
export function OptionMenu({ items, selectedKeys, style, className }: OptionMenuProps) {
    return (
        <OptionList style={style} className={className}>
            {items.map((item) => {
                const isSelected = !!selectedKeys?.includes(String(item.key));
                return (
                    <OptionItem
                        key={item.key}
                        $isSelected={isSelected}
                        $isClickable={!!item.onClick}
                        style={item.style}
                        onClick={item.onClick}
                    >
                        {item.label}
                    </OptionItem>
                );
            })}
        </OptionList>
    );
}
