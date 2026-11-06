import { Text } from '@components';
import React from 'react';
import styled from 'styled-components';

import { SidebarStatsColumn } from '@app/entityV2/shared/containers/profile/utils';
import HorizontalScroller from '@app/sharedV2/carousel/HorizontalScroller';

const Wrapper = styled.div`
    padding: 0 20px;
`;

const ColumnsContainer = styled(HorizontalScroller)`
    display: flex;
    flex-direction: row;
    align-items: stretch;
    justify-content: space-between;
    margin-top: -8px;
    margin-bottom: -8px;
    overflow: auto;

    & > div {
        &:not(:first-child) {
            border-left: 1px solid ${(props) => props.theme.colors.border};
        }
    }
`;

const Column = styled(Text).attrs({ type: 'div', size: 'sm', weight: 'bold' })`
    display: flex;
    flex-direction: column;
    justify-content: center;
    flex: 1;
    padding-top: 8px;
    padding-bottom: 8px;
    margin-right: 20px;

    &:not(:first-child) {
        padding-left: 20px;
    }
`;

const Heading = styled.div`
    display: flex;
    gap: 4px;
    align-items: center;
    margin-bottom: 4px;
`;

const Title = styled(Text).attrs({ type: 'div', size: 'sm', weight: 'semiBold', color: 'text' })``;

interface Props {
    columns: SidebarStatsColumn[];
}

export const SidebarHeaderSectionColumns = ({ columns }: Props) => {
    if (!columns.length) return null;

    return (
        <Wrapper>
            <ColumnsContainer scrollButtonSize={18} scrollButtonOffset={15}>
                {columns.map((column) => (
                    <Column>
                        <Heading>
                            <Title>{column.title}</Title>
                        </Heading>
                        {column.content}
                    </Column>
                ))}
            </ColumnsContainer>
        </Wrapper>
    );
};
