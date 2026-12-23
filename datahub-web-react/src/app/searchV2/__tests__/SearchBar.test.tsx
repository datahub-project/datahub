import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { MemoryRouter } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import analytics, { EventType } from '@app/analytics';
import { SearchBar } from '@app/searchV2/SearchBar';
import { EXACT_SEARCH_PREFIX } from '@app/searchV2/utils/constants';
import CustomThemeProvider from '@src/CustomThemeProvider';

import { EntityType } from '@types';

const QUERY = 'customers';
const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,one,PROD)';
const CHART_URN = 'urn:li:chart:(urn:li:dashboardTool:looker,two)';
const SUGGESTION_URNS = [DATASET_URN, CHART_URN];

vi.mock('@app/analytics', async () => {
    const actual = await vi.importActual<typeof import('@app/analytics')>('@app/analytics');
    return {
        ...actual,
        default: {
            ...actual.default,
            event: vi.fn(),
        },
    };
});

vi.mock('@graphql/recommendations.generated', () => ({
    useListRecommendationsQuery: () => ({ data: undefined, loading: false }),
}));

vi.mock('@app/useAppConfig', async () => {
    const actual = await vi.importActual<typeof import('@app/useAppConfig')>('@app/useAppConfig');
    return {
        ...actual,
        useAppConfig: () => {
            const appConfig = actual.useAppConfig();
            return {
                ...appConfig,
                config: {
                    ...appConfig.config,
                    featureFlags: {
                        ...appConfig.config.featureFlags,
                        showAutoCompleteResults: true,
                    },
                },
            };
        },
    };
});

vi.mock('antd', async () => {
    const actual = await vi.importActual<typeof import('antd')>('antd');
    const ReactActual = await import('react');

    function MockAutoComplete(props: {
        options?: Array<{
            value?: string;
            disabled?: boolean;
            type?: string;
            options?: Array<{ value?: string; disabled?: boolean; type?: string }>;
        }>;
        onSelect?: (value: string, option: { value?: string; type?: string }) => void;
        children?: React.ReactNode;
    }) {
        const flat: Array<{ value?: string; disabled?: boolean; type?: string }> = [];
        (props.options ?? []).forEach((option) => {
            if (option.options) {
                flat.push(...option.options);
            } else {
                flat.push(option);
            }
        });
        return ReactActual.createElement(
            'div',
            null,
            props.children,
            flat
                .filter((option) => option.value && !option.disabled)
                .map((option) =>
                    ReactActual.createElement(
                        'button',
                        {
                            type: 'button',
                            key: option.value,
                            onClick: () => props.onSelect?.(option.value as string, option),
                        },
                        option.value,
                    ),
                ),
        );
    }

    return { ...actual, AutoComplete: MockAutoComplete };
});

type PickEvent = {
    type: EventType;
    query?: string;
    searchId?: string;
    suggestionUrns?: string[];
    optionType?: string;
    entityUrn?: string;
};

function pickEvents(): PickEvent[] {
    return vi
        .mocked(analytics.event)
        .mock.calls.map((call) => call[0] as PickEvent)
        .filter((event) => event.type === EventType.SelectAutoCompleteOption);
}

describe('SearchBar autocomplete picks', () => {
    beforeEach(() => {
        vi.mocked(analytics.event).mockClear();
    });

    it('logs the typed query, one search id for the dropdown, and the shown suggestion urns', () => {
        render(
            <CustomThemeProvider>
                <MemoryRouter>
                    <SearchBar
                        initialQuery={QUERY}
                        placeholderText="Search"
                        suggestions={
                            [
                                {
                                    type: EntityType.Dataset,
                                    suggestions: [],
                                    entities: [{ urn: DATASET_URN, type: EntityType.Dataset }],
                                },
                                {
                                    type: EntityType.Chart,
                                    suggestions: [],
                                    entities: [{ urn: CHART_URN, type: EntityType.Chart }],
                                },
                            ] as any
                        }
                        onSearch={vi.fn()}
                        entityRegistry={{ getEntityUrl: () => '/entity' } as any}
                        showViewAllResults
                    />
                </MemoryRouter>
            </CustomThemeProvider>,
        );

        fireEvent.click(screen.getByRole('button', { name: CHART_URN }));
        fireEvent.click(screen.getByRole('button', { name: `${EXACT_SEARCH_PREFIX}${QUERY}` }));

        const events = pickEvents();
        expect(events).toHaveLength(2);
        expect(events[0]).toEqual(
            expect.objectContaining({
                query: QUERY,
                suggestionUrns: SUGGESTION_URNS,
                optionType: EntityType.Chart,
                entityUrn: CHART_URN,
            }),
        );
        expect(events[1]).toEqual(
            expect.objectContaining({
                query: QUERY,
                suggestionUrns: SUGGESTION_URNS,
                optionType: 'exact_query',
            }),
        );
        expect(events[0].searchId).toEqual(expect.any(String));
        expect(events[1].searchId).toBe(events[0].searchId);
    });
});
