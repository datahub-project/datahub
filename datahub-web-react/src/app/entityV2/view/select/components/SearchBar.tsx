import { SearchBar as AlchemySearchBar, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useShowNavBarRedesign } from '@app/useShowNavBarRedesign';

const StyledInput = styled(AlchemySearchBar)<{
    $isShowNavBarRedesign?: boolean;
    $minWidth?: string;
}>`
    ${(props) => !props.$isShowNavBarRedesign && 'max-width: 330px;'}
    ${(props) => props.$isShowNavBarRedesign && props.$minWidth && `min-width: ${props.$minWidth};`}
`;

const Wrapper = styled.div<{ $isShowNavBarRedesign?: boolean; $fullWidth?: boolean }>`
    ${(props) => props.$fullWidth && 'width: 100%;'}
    .search-manage-container {
        ${(props) => props.$fullWidth && 'width: 100%;'}
        display: flex;
        gap: 1rem;
        align-items: center;
        .manage {
            cursor: pointer;
            white-space: nowrap;
        }
    }
`;

interface Props {
    onClickManageViews: () => void;
    onChangeSearch: (text: any) => void;
    minWidth?: string;
    fullWidth?: boolean;
}

export default function SearchBar({ onClickManageViews, onChangeSearch, minWidth, fullWidth }: Props) {
    const { t } = useTranslation('entity.views');
    const isShowNavBarRedesign = useShowNavBarRedesign();

    return (
        <Wrapper $fullWidth={fullWidth} $isShowNavBarRedesign={isShowNavBarRedesign}>
            <div className="search-manage-container">
                <StyledInput
                    className="style-input-container"
                    placeholder={
                        isShowNavBarRedesign
                            ? t('viewSelect.searchPlaceholder')
                            : t('viewSelect.searchPlaceholderLegacy')
                    }
                    onChange={(_, event) => onChangeSearch(event)}
                    height={isShowNavBarRedesign ? '40px' : '32px'}
                    allowClear
                    data-testid="search-overlay-input"
                    $isShowNavBarRedesign={isShowNavBarRedesign}
                    $minWidth={minWidth}
                />
                <Text
                    className="manage"
                    type="div"
                    size="sm"
                    weight="bold"
                    color={isShowNavBarRedesign ? 'textSecondary' : 'textBrand'}
                    onClick={() => onClickManageViews()}
                    role="none"
                >
                    {t('viewSelect.manageAll')}
                </Text>
            </div>
        </Wrapper>
    );
}
