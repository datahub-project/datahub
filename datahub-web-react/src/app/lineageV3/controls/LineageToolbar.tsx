import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { LineageFiltersSelect, LineageTimeRangeSelect } from '@app/lineageV3/controls/LineageToolbar.components';
import LineageToolbarSearch from '@app/lineageV3/controls/LineageToolbarSearch';

const Wrapper = styled.div`
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
    padding: 8px 12px;
`;

const End = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
    margin-left: auto;
`;

/**
 * Searching and narrowing the graph, in a row above the canvas. Filters and the time range are selects that
 * show their value and clear with an X, so the graph's state is visible without opening anything.
 */
export default function LineageToolbar() {
    const { t } = useTranslation('lineage');

    return (
        <Wrapper role="toolbar" aria-label={t('controls.toolbar.label')} data-testid="lineage-toolbar">
            <LineageToolbarSearch />
            <End>
                <LineageFiltersSelect />
                <LineageTimeRangeSelect />
            </End>
        </Wrapper>
    );
}
