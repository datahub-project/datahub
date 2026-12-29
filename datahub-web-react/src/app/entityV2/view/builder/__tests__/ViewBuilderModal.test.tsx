import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import { ViewBuilderModal } from '@app/entityV2/view/builder/ViewBuilderModal';
import { ViewBuilderMode } from '@app/entityV2/view/builder/types';
import { ViewBuilderState } from '@app/entityV2/view/types';
import { convertStateToUpdateInput } from '@app/entityV2/view/utils';
import { LogicalOperatorType } from '@app/sharedV2/queryBuilder/builder/types';
import themeV2 from '@conf/theme/themeV2';

import { DataHubViewType } from '@types';

const appConfig = vi.hoisted(() => ({ searchTemplatesEnabled: true }));

vi.mock('@app/useAppConfig', () => ({
    useAppConfig: () => ({
        config: { searchFlagsConfig: { searchTemplatesEnabled: appConfig.searchTemplatesEnabled } },
        loaded: true,
    }),
}));

vi.mock('@app/context/useUserContext', () => ({
    useUserContext: () => ({ platformPrivileges: { manageGlobalViews: true } }),
}));

// The definition builder and the template picker are covered by their own tests; this one exercises
// how the form wires the picker to the View.
vi.mock('@app/entityV2/view/builder/ViewDefinitionBuilder', () => ({
    ViewDefinitionBuilder: () => null,
}));

vi.mock('@app/entityV2/view/builder/SearchTemplateSelect', () => ({
    default: (props: { value?: string; viewType: string; onChange: (urn: string | undefined) => void }) => (
        <div data-testid="search-template-select" data-value={props.value ?? ''} data-view-type={props.viewType}>
            <button type="button" onClick={() => props.onChange('urn:li:searchTemplate:other')}>
                pick
            </button>
            <button type="button" onClick={() => props.onChange(undefined)}>
                clear
            </button>
        </div>
    ),
}));

vi.mock('react-i18next', () => ({
    useTranslation: () => ({ t: (key: string) => key }),
}));

const TEMPLATE = 'urn:li:searchTemplate:analysts';

const STATE: ViewBuilderState = {
    viewType: DataHubViewType.Personal,
    name: 'Analysts',
    searchTemplate: TEMPLATE,
    definition: {
        entityTypes: [],
        logicalPredicate: {
            type: 'logical',
            operator: LogicalOperatorType.AND,
            operands: [{ type: 'property', property: 'platform', operator: 'equals', values: ['urn:li:x'] }],
        },
    },
};

const renderModal = (onSubmit = vi.fn()) => {
    render(
        <ThemeProvider theme={themeV2}>
            <ViewBuilderModal
                mode={ViewBuilderMode.EDITOR}
                urn="urn:li:dataHubView:a"
                initialState={STATE}
                onSubmit={onSubmit}
            />
        </ThemeProvider>,
    );
    return onSubmit;
};

const savedState = (onSubmit: ReturnType<typeof vi.fn>) => onSubmit.mock.calls[0][0] as ViewBuilderState;

const NO_CONDITIONS = {
    ...STATE,
    definition: {
        entityTypes: [],
        logicalPredicate: {
            type: 'logical' as const,
            operator: LogicalOperatorType.AND,
            operands: [{ type: 'property' as const }],
        },
    },
};

describe('ViewBuilderModal save without filters', () => {
    it('allows saving a View that has a search template and no filter condition', () => {
        appConfig.searchTemplatesEnabled = true;
        const onSubmit = vi.fn();
        render(
            <ThemeProvider theme={themeV2}>
                <ViewBuilderModal mode={ViewBuilderMode.EDITOR} initialState={NO_CONDITIONS} onSubmit={onSubmit} />
            </ThemeProvider>,
        );

        expect(screen.getByTestId('view-builder-save')).toBeEnabled();
        fireEvent.click(screen.getByTestId('view-builder-save'));
        expect(convertStateToUpdateInput(savedState(onSubmit)).definition.filter.orFilters).toEqual([]);
    });

    it('needs a filter condition once the template is cleared', () => {
        appConfig.searchTemplatesEnabled = true;
        render(
            <ThemeProvider theme={themeV2}>
                <ViewBuilderModal mode={ViewBuilderMode.EDITOR} initialState={NO_CONDITIONS} onSubmit={vi.fn()} />
            </ThemeProvider>,
        );

        fireEvent.click(screen.getByText('clear'));

        expect(screen.getByTestId('view-builder-save')).toBeDisabled();
    });
});

describe('ViewBuilderModal search template', () => {
    it('passes the stored template and the View type to the picker, and saves a picked one', () => {
        appConfig.searchTemplatesEnabled = true;
        const onSubmit = renderModal();

        const select = screen.getByTestId('search-template-select');
        expect(select).toHaveAttribute('data-value', TEMPLATE);
        expect(select).toHaveAttribute('data-view-type', DataHubViewType.Personal);
        fireEvent.click(screen.getByText('pick'));
        fireEvent.click(screen.getByTestId('view-builder-save'));

        expect(savedState(onSubmit).searchTemplate).toBe('urn:li:searchTemplate:other');
    });

    it('saves a cleared template as no template', () => {
        appConfig.searchTemplatesEnabled = true;
        const onSubmit = renderModal();

        fireEvent.click(screen.getByText('clear'));
        fireEvent.click(screen.getByTestId('view-builder-save'));

        expect(convertStateToUpdateInput(savedState(onSubmit)).definition.searchTemplate).toBeNull();
    });

    it('hides the picker when templates are off, and the stored template still round-trips', () => {
        appConfig.searchTemplatesEnabled = false;
        const onSubmit = renderModal();

        expect(screen.queryByTestId('search-template-select')).not.toBeInTheDocument();
        fireEvent.click(screen.getByTestId('view-builder-save'));

        expect(convertStateToUpdateInput(savedState(onSubmit)).definition.searchTemplate).toBe(TEMPLATE);
    });
});
