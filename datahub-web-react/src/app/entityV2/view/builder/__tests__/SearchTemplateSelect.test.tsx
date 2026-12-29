import { act, fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import SearchTemplateSelect from '@app/entityV2/view/builder/SearchTemplateSelect';
import CustomThemeProvider from '@src/CustomThemeProvider';
import { mockVisibilityObserver } from '@utils/test-utils/mockVisibilityObserver';

import { DataHubViewType, SearchTemplateType } from '@types';

type Template = { urn: string; name: string; description?: string; type: SearchTemplateType; system: boolean };

const SHARED: Template = {
    urn: 'urn:li:searchTemplate:shared',
    name: 'Shared ranking',
    description: 'Boosts certified datasets',
    type: SearchTemplateType.Global,
    system: false,
};
const FULLTEXT: Template = {
    urn: 'urn:li:searchTemplate:fulltext',
    name: 'Fulltext',
    type: SearchTemplateType.Global,
    system: true,
};
const MINE: Template = {
    urn: 'urn:li:searchTemplate:mine',
    name: 'Mine',
    type: SearchTemplateType.Personal,
    system: false,
};

const mockList = vi.fn();
const mockGet = vi.fn();
vi.mock('@graphql/searchTemplate.generated', () => ({
    useListSearchTemplatesQuery: (options: unknown) => mockList(options),
    useGetSearchTemplateQuery: (options: unknown) => mockGet(options),
}));

vi.mock('react-i18next', () => ({
    useTranslation: () => ({
        t: (key: string, options?: { urn?: string }) => (options?.urn ? `${key} ${options.urn}` : key),
    }),
}));

function listed(templates: Template[]) {
    return { data: { listSearchTemplates: { searchTemplates: templates } }, loading: false };
}

function renderSelect(props: { value?: string; viewType?: DataHubViewType; onChange?: () => void }) {
    const onChange = props.onChange ?? vi.fn();
    const result = render(
        <CustomThemeProvider>
            <SearchTemplateSelect
                value={props.value}
                viewType={props.viewType ?? DataHubViewType.Personal}
                onChange={onChange}
            />
        </CustomThemeProvider>,
    );
    return { onChange, ...result };
}

function openAndType(text: string) {
    act(() => {
        fireEvent.click(screen.getByText('viewForm.searchTemplatePlaceholder'));
    });
    fireEvent.change(screen.getByTestId('dropdown-search-input'), { target: { value: text } });
}

describe('SearchTemplateSelect', () => {
    beforeEach(() => {
        mockVisibilityObserver();
        vi.spyOn(window, 'requestAnimationFrame').mockImplementation((callback) => {
            callback(0);
            return 0;
        });
        mockList.mockReturnValue(listed([SHARED, FULLTEXT, MINE]));
        mockGet.mockImplementation(({ skip }) =>
            skip ? { data: undefined, loading: false } : { data: { searchTemplate: null }, loading: false },
        );
    });

    afterEach(() => {
        vi.useRealTimers();
        vi.restoreAllMocks();
    });

    it('lists templates for the View type, with system and personal labels', () => {
        renderSelect({ viewType: DataHubViewType.Personal });
        act(() => {
            fireEvent.click(screen.getByText('viewForm.searchTemplatePlaceholder'));
        });

        expect(mockList).toHaveBeenLastCalledWith(
            expect.objectContaining({
                variables: { input: expect.objectContaining({ viewType: DataHubViewType.Personal }) },
            }),
        );
        expect(screen.getByText(SHARED.name)).toBeInTheDocument();
        expect(screen.getByText(SHARED.description as string)).toBeInTheDocument();
        expect(screen.getAllByText(SHARED.description as string)).toHaveLength(1);
        expect(screen.getByText('searchTemplateSelect.system')).toBeInTheDocument();
        expect(screen.getByText('searchTemplateSelect.personal')).toBeInTheDocument();
    });

    it('sends the debounced search text to the server', () => {
        vi.useFakeTimers();
        renderSelect({});

        openAndType('certified');
        act(() => {
            vi.advanceTimersByTime(500);
        });

        expect(mockList).toHaveBeenLastCalledWith(
            expect.objectContaining({ variables: { input: expect.objectContaining({ query: 'certified' }) } }),
        );
    });

    it('shows a saved template that is not listed by its urn when it does not exist', () => {
        renderSelect({ value: 'urn:li:searchTemplate:hidden' });

        expect(mockGet).toHaveBeenLastCalledWith(
            expect.objectContaining({ variables: { urn: 'urn:li:searchTemplate:hidden' }, skip: false }),
        );
        expect(screen.getByText('urn:li:searchTemplate:hidden')).toBeInTheDocument();
    });

    it('shows a saved template the caller may not read by its urn and keeps it', () => {
        // The query refuses an unreadable template with an authorization error
        mockGet.mockImplementation(({ skip }) =>
            skip
                ? { data: undefined, loading: false }
                : { data: undefined, loading: false, error: new Error('Unauthorized to read search template') },
        );
        const { onChange } = renderSelect({ value: 'urn:li:searchTemplate:hidden', viewType: DataHubViewType.Global });

        expect(screen.getByText('urn:li:searchTemplate:hidden')).toBeInTheDocument();
        expect(onChange).not.toHaveBeenCalled();
    });

    it('offers a typed full urn that is not listed', () => {
        const { onChange } = renderSelect({});

        openAndType('urn:li:searchTemplate:other');
        act(() => {
            fireEvent.click(screen.getByText('searchTemplateSelect.useUrn urn:li:searchTemplate:other'));
        });

        expect(onChange).toHaveBeenCalledWith('urn:li:searchTemplate:other');
    });

    it('drops a personal template when the View becomes global', () => {
        mockList.mockReturnValue(listed([SHARED, FULLTEXT]));
        mockGet.mockImplementation(({ skip }) =>
            skip ? { data: undefined, loading: false } : { data: { searchTemplate: MINE }, loading: false },
        );
        const { onChange } = renderSelect({ value: MINE.urn, viewType: DataHubViewType.Global });

        expect(onChange).toHaveBeenCalledWith(undefined);
    });

    it('keeps a global template when the View becomes global', () => {
        const { onChange } = renderSelect({ value: SHARED.urn, viewType: DataHubViewType.Global });

        expect(onChange).not.toHaveBeenCalled();
    });
});
