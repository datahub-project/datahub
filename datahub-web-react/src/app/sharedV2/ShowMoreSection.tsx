import { Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

export const ShowMoreButton = styled(Text).attrs({ type: 'div', size: 'sm', weight: 'bold', color: 'textSecondary' })`
    padding: 4px;
    text-align: left;
    :hover {
        cursor: pointer;
        color: ${(props) => props.theme.colors.text};
        text-decoration: underline;
    }
`;

type Props = {
    totalCount: number;
    visibleCount: number;
    setVisibleCount: (visibleCount: number) => void;
    pageSize?: number;
};

export const ShowMoreSection = ({ totalCount, visibleCount, setVisibleCount, pageSize = 4 }: Props) => {
    const { t: tc } = useTranslation('common.actions');
    const showMoreCount = visibleCount + pageSize > totalCount ? totalCount - visibleCount : pageSize;
    return (
        <ShowMoreButton onClick={() => setVisibleCount(visibleCount + pageSize)}>
            {showMoreCount ? tc('showCountMore', { count: showMoreCount }) : tc('showMore')}
        </ShowMoreButton>
    );
};
