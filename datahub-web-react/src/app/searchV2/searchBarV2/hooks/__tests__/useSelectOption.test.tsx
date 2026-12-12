import { act } from '@testing-library/react';
import React from 'react';
import { MemoryRouter } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import analytics, { EventType } from '@app/analytics';
import { EXACT_AUTOCOMPLETE_OPTION_TYPE } from '@app/searchV2/searchBarV2/constants';
import useSelectOption from '@app/searchV2/searchBarV2/hooks/useSelectOption';
import { renderHook } from '@utils/test-utils/renderHook';

import { EntityType } from '@types';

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

const QUERY = 'customers';
const SEARCH_ID = 'dropdown-search-id';
const SUGGESTION_URNS = [
    'urn:li:dataset:(urn:li:dataPlatform:hive,one,PROD)',
    'urn:li:chart:(urn:li:dashboardTool:looker,two)',
];

function Wrapper({ children }: { children: React.ReactNode }) {
    return <MemoryRouter>{children}</MemoryRouter>;
}

describe('useSelectOption', () => {
    beforeEach(() => {
        vi.mocked(analytics.event).mockClear();
    });

    it('logs the typed query, dropdown search id and shown suggestion urns when an entity is picked', () => {
        const onSearch = vi.fn();
        const { result } = renderHook(
            () =>
                useSelectOption(onSearch, [], {
                    query: QUERY,
                    searchId: SEARCH_ID,
                    suggestionUrns: SUGGESTION_URNS,
                }),
            { wrapper: Wrapper },
        );

        act(() => {
            result.current(SUGGESTION_URNS[1], {
                value: SUGGESTION_URNS[1],
                label: 'two',
                type: EntityType.Chart,
            });
        });

        expect(analytics.event).toHaveBeenCalledWith(
            expect.objectContaining({
                type: EventType.SelectAutoCompleteOption,
                optionType: EntityType.Chart,
                entityType: EntityType.Chart,
                entityUrn: SUGGESTION_URNS[1],
                query: QUERY,
                searchId: SEARCH_ID,
                suggestionUrns: SUGGESTION_URNS,
            }),
        );
        expect(onSearch).not.toHaveBeenCalled();
    });

    it('logs the same dropdown context when the pick is a query option', () => {
        const onSearch = vi.fn();
        const { result } = renderHook(
            () =>
                useSelectOption(onSearch, [], {
                    query: QUERY,
                    searchId: SEARCH_ID,
                    suggestionUrns: SUGGESTION_URNS,
                }),
            { wrapper: Wrapper },
        );

        act(() => {
            result.current(`EXACT__${QUERY}`, {
                value: `EXACT__${QUERY}`,
                label: 'view all',
                type: EXACT_AUTOCOMPLETE_OPTION_TYPE,
            });
        });

        expect(onSearch).toHaveBeenCalledWith(QUERY, []);
        expect(analytics.event).toHaveBeenCalledWith(
            expect.objectContaining({
                type: EventType.SelectAutoCompleteOption,
                optionType: EXACT_AUTOCOMPLETE_OPTION_TYPE,
                query: QUERY,
                searchId: SEARCH_ID,
                suggestionUrns: SUGGESTION_URNS,
            }),
        );
    });
});
