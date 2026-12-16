import { act, render } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import { ViewDefinitionBuilder } from '@app/search/view/builder/ViewDefinitionBuilder';
import { ViewBuilderMode } from '@app/search/view/builder/types';
import { ViewBuilderState } from '@app/search/view/types';
import { convertStateToUpdateInput } from '@app/search/view/utils';
import themeV2 from '@conf/theme/themeV2';

import { DataHubViewType, FacetFilterInput, LogicalOperator } from '@types';

const captured = vi.hoisted(() => ({
    onFilterSelect: undefined as ((filters: FacetFilterInput[]) => void) | undefined,
}));

vi.mock('@app/search/AdvancedSearchFilters', () => ({
    LayoutDirection: { Horizontal: 'horizontal' },
    AdvancedSearchFilters: (props: { onFilterSelect: (filters: FacetFilterInput[]) => void }) => {
        captured.onFilterSelect = props.onFilterSelect;
        return null;
    },
}));

vi.mock('@graphql/entity.generated', () => ({
    useGetEntitiesLazyQuery: () => [vi.fn(), { data: undefined }],
}));

const TEMPLATE = 'urn:li:searchTemplate:analysts';

// The legacy builder takes the loaded View itself as its state, so the template sits under definition
const STATE: ViewBuilderState = {
    viewType: DataHubViewType.Personal,
    name: 'Analysts',
    definition: {
        entityTypes: [],
        filter: { operator: LogicalOperator.And, filters: [] },
        searchTemplate: TEMPLATE,
    },
};

describe('legacy View builder search template', () => {
    it('keeps the template when the filters change, and sends it on save', () => {
        const updateState = vi.fn();
        render(
            <ThemeProvider theme={themeV2}>
                <ViewDefinitionBuilder mode={ViewBuilderMode.EDITOR} state={STATE} updateState={updateState} />
            </ThemeProvider>,
        );

        act(() => captured.onFilterSelect?.([{ field: 'platform', values: ['urn:li:dataPlatform:hive'] }]));

        const updated = updateState.mock.calls.at(-1)?.[0] as ViewBuilderState;
        expect(updated.definition?.searchTemplate).toBe(TEMPLATE);
        expect(convertStateToUpdateInput(updated).definition.searchTemplate).toBe(TEMPLATE);
    });

    it('sends null when the View has no template', () => {
        const input = convertStateToUpdateInput({
            ...STATE,
            definition: { ...STATE.definition, searchTemplate: null },
        });
        expect(input.definition.searchTemplate).toBeNull();
    });
});
