import { VerticalTabs } from '@components';
import React from 'react';
import styled from 'styled-components/macro';

import { EntitySidebarTab } from '@app/entityV2/shared/types';

export const TABS_WIDTH = 64;

const StyledVerticalTabs = styled(VerticalTabs)`
    height: 100%;
    width: ${TABS_WIDTH}px;
`;

type Props = {
    tabs: EntitySidebarTab[];
    selectedTab?: EntitySidebarTab;
    onSelectTab: (name: string) => void;
};

export const SchemaFieldDrawerTabs = ({ tabs, selectedTab, onSelectTab }: Props) => {
    return (
        <StyledVerticalTabs
            className="schema-field-drawer-tabs"
            position="right"
            activeKey={selectedTab?.key}
            onTabClick={(key) => onSelectTab(key)}
            items={tabs.map((tab) => ({
                key: tab.key,
                icon: tab.icon,
                selectedIcon: tab.selectedIcon,
                label: tab.name,
                dataTestId: `${tab.key}-field-drawer-tab-header`,
            }))}
        />
    );
};
