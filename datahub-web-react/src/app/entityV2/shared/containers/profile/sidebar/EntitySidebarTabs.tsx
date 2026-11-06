import { VerticalTabs } from '@components';
import { ArrowLineLeft } from '@phosphor-icons/react/dist/csr/ArrowLineLeft';
import { ArrowLineRight } from '@phosphor-icons/react/dist/csr/ArrowLineRight';
import React, { useContext } from 'react';
import { useTranslation } from 'react-i18next';

import type { VerticalTabItem } from '@components/components/VerticalTabs/types';

import { useBaseEntity, useEntityData } from '@app/entityV2/shared/EntityContext';
import { EntitySidebarTabKey } from '@app/entityV2/shared/constants';
import { EntitySidebarTab } from '@app/entityV2/shared/types';
import EntitySidebarContext from '@app/sharedV2/EntitySidebarContext';

type Props = {
    tabs: EntitySidebarTab[];
    selectedTab?: EntitySidebarTab;
    onSelectTab: (name: string) => void;
    hideCollapse?: boolean;
};

const COLLAPSE_TAB_KEY = 'collapse';

export const EntitySidebarTabs = <T,>({ tabs, selectedTab, onSelectTab, hideCollapse }: Props) => {
    const { t } = useTranslation('entity.shared.containers');
    const { entityData } = useEntityData();
    const baseEntity = useBaseEntity<T>();
    const { isClosed, setSidebarClosed } = useContext(EntitySidebarContext);

    const handleTabClick = (name: string) => {
        if (name === COLLAPSE_TAB_KEY) {
            setSidebarClosed(!isClosed);
            return;
        }

        if (selectedTab?.name === name) {
            setSidebarClosed(!isClosed);
            return;
        }

        onSelectTab(name);
        if (isClosed) {
            setSidebarClosed(false);
        }
    };

    const getTabLabel = (tab: EntitySidebarTab) => {
        switch (tab.key) {
            case EntitySidebarTabKey.SUMMARY:
                return t('sidebar.tabs.summaryLabel');
            case EntitySidebarTabKey.PROPERTIES:
                return t('sidebar.tabs.propsAbbreviation');
            case EntitySidebarTabKey.COLUMNS:
                return t('sidebar.tabs.columnsLabel');
            case EntitySidebarTabKey.LINEAGE:
                return t('sidebar.tabs.lineageLabel');
            default:
                return tab.name;
        }
    };

    const collapseItem: VerticalTabItem = {
        key: COLLAPSE_TAB_KEY,
        icon: isClosed ? ArrowLineLeft : ArrowLineRight,
        dataTestId: 'entity-sidebar-collapse-tab',
    };

    // Tabs are keyed by name so DOM ids stay `entity-sidebar-tabs-tab-<name>`, as with the previous antd tabs.
    const tabItems: VerticalTabItem[] = tabs.map((tab) => ({
        key: tab.name,
        icon: tab.icon,
        selectedIcon: tab.selectedIcon,
        label: getTabLabel(tab),
        disabled: !tab.display?.enabled(entityData, baseEntity),
        dataTestId: `entity-sidebar-tab-${tab.key}`,
    }));

    return (
        <VerticalTabs
            id="entity-sidebar-tabs"
            items={hideCollapse ? tabItems : [collapseItem, ...tabItems]}
            activeKey={isClosed ? undefined : selectedTab?.name}
            onTabClick={handleTabClick}
            position="right"
            tooltipPlacement="right"
        />
    );
};
