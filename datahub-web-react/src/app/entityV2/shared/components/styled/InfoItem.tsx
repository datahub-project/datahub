import { Text } from '@components';
import React from 'react';
import styled from 'styled-components';

const HeaderInfoItem = styled.div<{ onClick?: () => void; width?: string }>`
    display: inline-block;
    text-align: left;
    width: ${(props) => (props.width ? `${props.width};` : '125px;')};
    vertical-align: top;
    &:hover {
        cursor: ${(props) => (props.onClick ? 'pointer' : 'default')};
    }
`;

type Props = {
    title: string;
    children: React.ReactNode;
    onClick?: () => void;
    width?: string;
};

export const InfoItem = ({ title, children, width, onClick }: Props) => {
    return (
        <HeaderInfoItem onClick={onClick} width={width}>
            <div>
                <Text type="span" size="sm" color="textTertiary">
                    {title}
                </Text>
            </div>
            <span>{children}</span>
        </HeaderInfoItem>
    );
};
