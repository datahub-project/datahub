import { TabButtons } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import generateUseListDataProductAssets from '@app/entityV2/dataProduct/generateUseListDataProductAssets';
import { generateUseListDataProductAssetsCount } from '@app/entityV2/dataProduct/generateUseListDataProductAssetsCount';
import { useEntityData, useRouteToTab } from '@app/entityV2/shared/EntityContext';
import { SearchCardContext } from '@app/entityV2/shared/SearchCardContext';
import { EmbeddedListSearchSection } from '@app/entityV2/shared/components/styled/search/EmbeddedListSearchSection';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import { OUTPUT_PORTS_FIELD } from '@app/search/utils/constants';

const OUTPUT_PORTS_TOGGLE_KEY = 'outputPorts';
const ALL_ASSETS_TOGGLE_KEY = 'allAssets';

const ToggleHeader = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 12px 20px 0;
`;

const OUTPUT_PORT_FILTER = [{ field: OUTPUT_PORTS_FIELD, values: ['true'] }];

export function OutputPortsTab() {
    const { t } = useTranslation('entity.types');
    const { urn, entityData } = useEntityData();
    const routeToTab = useRouteToTab();

    const useOutputPortsCount = generateUseListDataProductAssetsCount({
        urn,
        extraFilters: OUTPUT_PORT_FILTER,
    });
    const { total: outputPortsCount = 0 } = useOutputPortsCount({
        variables: {
            input: {
                query: '*',
                start: 0,
                count: 0,
                filters: [],
            },
        },
    });

    const assetsCount = entityData?.entityCount ?? 0;

    return (
        <>
            <ToggleHeader>
                <TabButtons
                    tabs={[
                        {
                            key: OUTPUT_PORTS_TOGGLE_KEY,
                            label: t('dataProduct.outputPortsToggle', { count: outputPortsCount }),
                        },
                        { key: ALL_ASSETS_TOGGLE_KEY, label: t('dataProduct.allAssetsToggle', { count: assetsCount }) },
                    ]}
                    activeTab={OUTPUT_PORTS_TOGGLE_KEY}
                    onTabClick={(key) => {
                        if (key === ALL_ASSETS_TOGGLE_KEY) routeToTab({ tabName: EntityTabPath.ASSETS });
                    }}
                    fit="hug"
                />
            </ToggleHeader>
            <SearchCardContext.Provider value={{ showRemovalFromList: true }}>
                <EmbeddedListSearchSection
                    useGetSearchResults={generateUseListDataProductAssets({ urn, extraFilters: OUTPUT_PORT_FILTER })}
                    useGetSearchCountResult={generateUseListDataProductAssetsCount({
                        urn,
                        extraFilters: OUTPUT_PORT_FILTER,
                    })}
                    emptySearchQuery="*"
                    placeholderText={t('shared.filterAssetsPlaceholder')}
                    skipCache
                    applyView
                />
            </SearchCardContext.Provider>
        </>
    );
}
