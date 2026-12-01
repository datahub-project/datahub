import React from 'react';
import styled from 'styled-components';

import SearchBar from '@app/entityV2/view/select/components/SearchBar';
import ViewTypeSelect from '@app/entityV2/view/select/components/viewTypeSelect/ViewTypeSelect';
import { useShowNavBarRedesign } from '@src/app/useShowNavBarRedesign';

// The view-type toggle and search bar style their own contents.
const ViewHeader = styled.div<{ $isShowNavBarRedesign?: boolean }>`
    display: flex;
    justify-content: space-between;
    width: 100%;
    align-items: center;
`;

type Props = {
    privateView: boolean;
    publicView: boolean;
    onClickViewTypeFilter: (type: string) => void;
    onClickManageViews: () => void;
    onChangeSearch: (text: any) => void;
};

export const ViewSelectHeader = ({
    publicView,
    privateView,
    onClickViewTypeFilter,
    onChangeSearch,
    onClickManageViews,
}: Props) => {
    const isShowNavBarRedesign = useShowNavBarRedesign();

    return (
        <ViewHeader $isShowNavBarRedesign={isShowNavBarRedesign}>
            <ViewTypeSelect
                publicViews={publicView}
                privateViews={privateView}
                onTypeSelect={onClickViewTypeFilter}
                showV2={isShowNavBarRedesign}
            />
            <SearchBar onChangeSearch={onChangeSearch} onClickManageViews={onClickManageViews} minWidth="431px" />
        </ViewHeader>
    );
};
