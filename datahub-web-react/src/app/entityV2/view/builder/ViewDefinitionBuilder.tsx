import { ButtonTabs, Tab } from '@components';
import React, { useCallback, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { SelectFilterValuesTab } from '@app/entityV2/view/builder/SelectFilterValuesTab';
import {
    BUILD_FILTERS_TAB_KEY,
    DEFAULT_DYNAMIC_FILTER,
    SELECT_ASSETS_TAB_KEY,
    URN_FILTER_NAME,
} from '@app/entityV2/view/builder/constants';
import { ViewBuilderMode, ViewFilter } from '@app/entityV2/view/builder/types';
import { useViewBuilderProperties } from '@app/entityV2/view/builder/useViewBuilderProperties';
import {
    buildViewDefinition,
    filtersToLogicalPredicate,
    filtersToSelectedUrns,
    getInitialTabKey,
    logicalPredicateToFilters,
    selectedUrnsToFilters,
} from '@app/entityV2/view/builder/utils';
import { ViewBuilderState } from '@app/entityV2/view/types';
import LogicalFiltersBuilder from '@app/sharedV2/queryBuilder/LogicalFiltersBuilder';
import { LogicalPredicate } from '@app/sharedV2/queryBuilder/builder/types';

import { LogicalOperator } from '@types';

// The minimum height (with the bottom padding) fits the group header and one condition row, so the
// modal body scrolls rather than squeezing them when the form above is tall. Squeezed, the row sits
// below the scroll edge, and its selects, which render only once in view, have no size.
const ScrollableFiltersWrapper = styled.div`
    max-height: 300px;
    min-height: 130px;
    overflow-y: auto;
    padding-bottom: 20px;
`;

const ReadOnlyWrapper = styled.div`
    display: flex;
    flex-direction: column;
    flex: 1 1 auto;
    min-height: 0;
    pointer-events: none;
    opacity: 0.75;
`;

type Props = {
    mode: ViewBuilderMode;
    state: ViewBuilderState;
    updateState: (newState: ViewBuilderState) => void;
};

export const ViewDefinitionBuilder = ({ mode, state, updateState }: Props) => {
    const { t } = useTranslation('entity.views');
    const properties = useViewBuilderProperties();
    const existingFilters = (state.definition?.filter?.filters || []) as ViewFilter[];
    const existingOperator = state.definition?.filter?.operator;

    const [activeTab, setActiveTab] = useState(() => getInitialTabKey(existingFilters, state.definition?.filter?.json));

    // State for Select Assets tab
    const [selectedUrns, setSelectedUrns] = useState<string[]>(() =>
        filtersToSelectedUrns(existingFilters, state.definition?.filter?.json),
    );

    // State for Build Filters tab. Seeded regardless of the active tab: a view with
    // pinned assets opens on Select Assets, and switching tabs serializes this state —
    // leaving it null there would clear the saved filters on a mere tab click. URN
    // filters are excluded because they belong to the Select Assets tab, not this one.
    // If logicalPredicate exists in state, use it (has full nested structure); otherwise
    // reconstruct from filters.
    const [dynamicFilter, setDynamicFilter] = useState<LogicalPredicate | null>(() => {
        const { logicalPredicate } = state.definition || {};
        if (logicalPredicate) {
            return logicalPredicate;
        }
        const seedFilters = existingFilters.filter((filter) => filter.field !== URN_FILTER_NAME);
        return seedFilters.length > 0 ? filtersToLogicalPredicate(existingOperator ?? undefined, seedFilters) : null;
    });

    // Use a ref to access current state without adding it to effect dependencies
    const stateRef = useRef(state);
    stateRef.current = state;

    // Both tabs edit filters only. The view's entity-type scope is a separate field
    // that this builder does not expose, so it is carried through every write rather
    // than recomputed — recomputing it is what silently cleared an ingested view's
    // scope on save.
    const toDefinition = useCallback(
        (operator: LogicalOperator, filters: ViewFilter[], logicalPredicate?: LogicalPredicate | null) => {
            const definition = buildViewDefinition(operator, filters, stateRef.current.definition?.entityTypes ?? []);
            // Store the logicalPredicate for save operations
            if (logicalPredicate !== undefined) {
                return { ...definition, logicalPredicate };
            }
            return definition;
        },
        [],
    );

    // Update parent state when Select Assets tab changes.
    // URN selections always use OR so the view matches any of the selected assets.
    const handleSelectAssetsChange = useCallback(
        (newUrns: string[]) => {
            setSelectedUrns(newUrns);
            const filters = selectedUrnsToFilters(newUrns);
            const logicalPredicate = filtersToLogicalPredicate(LogicalOperator.Or, filters);
            updateState({
                ...stateRef.current,
                definition: toDefinition(LogicalOperator.Or, filters, logicalPredicate),
            });
        },
        [toDefinition, updateState],
    );

    // Update parent state when Build Filters tab changes
    const handleDynamicFilterChange = useCallback(
        (newPredicate?: LogicalPredicate) => {
            setDynamicFilter(newPredicate || null);
            if (newPredicate) {
                const { operator, filters } = logicalPredicateToFilters(newPredicate);
                updateState({ ...stateRef.current, definition: toDefinition(operator, filters, newPredicate) });
            } else {
                updateState({ ...stateRef.current, definition: toDefinition(LogicalOperator.And, [], null) });
            }
        },
        [toDefinition, updateState],
    );

    const handleTabChange = useCallback(
        (newTabKey: string) => {
            setActiveTab(newTabKey);
            if (newTabKey === SELECT_ASSETS_TAB_KEY) {
                const filters = selectedUrnsToFilters(selectedUrns);
                const logicalPredicate = filtersToLogicalPredicate(LogicalOperator.Or, filters);
                updateState({
                    ...stateRef.current,
                    definition: toDefinition(LogicalOperator.Or, filters, logicalPredicate),
                });
            } else {
                const { operator, filters } = logicalPredicateToFilters(dynamicFilter);
                updateState({ ...stateRef.current, definition: toDefinition(operator, filters, dynamicFilter) });
            }
        },
        [selectedUrns, dynamicFilter, toDefinition, updateState],
    );

    const isDisabled = mode === ViewBuilderMode.PREVIEW;

    const tabs: Tab[] = [
        {
            key: BUILD_FILTERS_TAB_KEY,
            label: t('viewDefinition.tabBuildFilters'),
            content: (
                <ScrollableFiltersWrapper>
                    <LogicalFiltersBuilder
                        filters={dynamicFilter ?? DEFAULT_DYNAMIC_FILTER}
                        onChangeFilters={handleDynamicFilterChange}
                        properties={properties}
                    />
                </ScrollableFiltersWrapper>
            ),
        },
        {
            key: SELECT_ASSETS_TAB_KEY,
            label: t('viewDefinition.tabSelectAssets'),
            content: (
                <SelectFilterValuesTab selectedUrns={selectedUrns} onChangeSelectedUrns={handleSelectAssetsChange} />
            ),
        },
    ];

    if (isDisabled) {
        return (
            <ReadOnlyWrapper>
                <ButtonTabs tabs={tabs} defaultKey={activeTab} onTabClick={handleTabChange} fillHeight />
            </ReadOnlyWrapper>
        );
    }

    return <ButtonTabs tabs={tabs} defaultKey={activeTab} onTabClick={handleTabChange} fillHeight />;
};
