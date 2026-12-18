import React, { useContext, useEffect } from 'react';
import styled from 'styled-components/macro';

import { Tab } from '@components/components/Tabs/Tabs';

import { useBaseEntity, useEntityData, useRouteToTab } from '@app/entityV2/shared/EntityContext';
import { EntityTab, TabContextType, TabRenderType } from '@app/entityV2/shared/types';
import TabFullsizedContext from '@app/sharedV2/TabFullsizedContext';
import { Tabs } from '@app/sharedV2/tabs/Tabs';

type Props = {
    tabs: EntityTab[];
    selectedTab?: EntityTab;
};

const TabContent = styled.div`
    display: flex;
    flex-direction: column;
    flex: 1;
    overflow: auto;
    height: 100%;
`;

export const EntityTabs = <T,>({ tabs, selectedTab }: Props) => {
    const { urn, entityData, loading } = useEntityData();
    const routeToTab = useRouteToTab();
    const baseEntity = useBaseEntity<T>();
    const { isTabFullsize } = useContext(TabFullsizedContext);

    const enabledTabs = tabs.filter((tab) => tab.display?.enabled(entityData, baseEntity));

    useEffect(() => {
        if (!loading && !selectedTab && enabledTabs[0]) {
            routeToTab({ tabName: enabledTabs[0].path, method: 'replace' });
        }
    }, [loading, enabledTabs, selectedTab, routeToTab]);

    const finalTabs: Tab[] = tabs.map((t) => {
        const badge = t.getCountWithTooltip
            ? t.getCountWithTooltip(entityData, baseEntity, loading)
            : { count: t.getCount?.(entityData, baseEntity, loading) };
        return {
            key: t.path,
            name: t.name,
            component: (
                <TabContent>
                    <t.component
                        properties={t.properties}
                        contextType={TabContextType.PROFILE}
                        renderType={TabRenderType.DEFAULT}
                    />
                </TabContent>
            ),
            disabled: !t.display?.enabled(entityData, baseEntity),
            errorResetKey: urn,
            dataTestId: `${t.path}-entity-tab-header`,
            count: badge.count,
            tooltip: badge.tooltip,
        };
    });

    return (
        <Tabs
            onChange={(t) => routeToTab({ tabName: t })}
            selectedTab={selectedTab?.path}
            tabs={finalTabs}
            hideTabsHeader={isTabFullsize}
            addPaddingLeft
        />
    );
};
