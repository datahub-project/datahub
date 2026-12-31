import { act } from '@testing-library/react';
import React, { useState } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { DEFAULT_STATE, UserContext, UserContextType } from '@app/context/userContext';
import useAggregationsQuery from '@app/searchV2/sidebar/useAggregationsQuery';
import { renderHook } from '@utils/test-utils/renderHook';

const STORED_VIEW_URN = 'urn:li:dataHubView:default';
const TEMPLATE = 'urn:li:searchTemplate:override';

const { liveInputs, aggregateCalls } = vi.hoisted(() => ({
    liveInputs: {
        viewUrn: undefined as string | null | undefined,
        entityFilters: [] as string[],
        query: 'events',
        orFilters: [] as unknown[],
        searchTemplate: undefined as string | undefined,
        searchTemplateReady: true,
    },
    aggregateCalls: [] as Array<{
        skip: boolean;
        viewUrn: string | null | undefined;
        liveViewUrn: string | null | undefined;
        searchTemplate: string | undefined;
        liveSearchTemplate: string | undefined;
    }>,
}));

vi.mock('@app/searchV2/sidebar/BrowseContext', () => ({
    useMaybeEntityType: () => undefined,
    useMaybeEnvironmentAggregation: () => undefined,
    useMaybePlatformAggregation: () => undefined,
}));

vi.mock('@app/searchV2/useGetSearchQueryInputs', () => ({
    default: () => liveInputs,
}));

vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: () => ({
        getEntity: () => ({ isBrowseEnabled: () => true }),
        getCollectionName: (value: string) => value,
        getDisplayName: () => '',
    }),
}));

vi.mock('@graphql/search.generated', () => ({
    useAggregateAcrossEntitiesQuery: (options: {
        skip: boolean;
        variables: { input: { viewUrn?: string | null; searchFlags?: { searchTemplate?: string } } };
    }) => {
        aggregateCalls.push({
            skip: options.skip,
            viewUrn: options.variables.input.viewUrn,
            liveViewUrn: liveInputs.viewUrn,
            searchTemplate: options.variables.input.searchFlags?.searchTemplate,
            liveSearchTemplate: liveInputs.searchTemplate,
        });
        return { data: undefined, loading: false, error: undefined, refetch: vi.fn() };
    },
}));

function userContextFor(viewUrn: string | null | undefined): UserContextType {
    return {
        loaded: true,
        state: {
            ...DEFAULT_STATE,
            views: {
                ...DEFAULT_STATE.views,
                hasSetDefaultView: viewUrn !== undefined,
            },
        },
        localState: { selectedViewUrn: viewUrn },
        updateLocalState: () => null,
        updateState: () => null,
        refetchUser: () => null,
    };
}

function renderAggregations(excludeFilters = false, initialViewUrn: string | undefined = undefined) {
    const controls: {
        setViewUrn?: (viewUrn: string) => void;
        setSearchTemplate?: (searchTemplate: string | undefined) => void;
    } = {};
    function ViewHarness({ children }: { children: React.ReactNode }) {
        const [viewUrn, setViewUrn] = useState<string | undefined>(initialViewUrn);
        const [searchTemplate, setSearchTemplate] = useState<string | undefined>(undefined);
        controls.setViewUrn = setViewUrn;
        controls.setSearchTemplate = setSearchTemplate;
        liveInputs.viewUrn = viewUrn;
        liveInputs.searchTemplate = searchTemplate;
        return <UserContext.Provider value={userContextFor(viewUrn)}>{children}</UserContext.Provider>;
    }
    const rendered = renderHook(() => useAggregationsQuery({ facets: ['entity'], skip: false, excludeFilters }), {
        wrapper: ViewHarness,
    });
    return { ...rendered, controls };
}

describe('useAggregationsQuery view copy', () => {
    beforeEach(() => {
        aggregateCalls.length = 0;
        liveInputs.viewUrn = undefined;
        liveInputs.searchTemplate = undefined;
        liveInputs.searchTemplateReady = true;
    });

    it('does not aggregate without a view while the sidebar copy still has none', () => {
        const { controls } = renderAggregations(false);

        expect(aggregateCalls.every((call) => call.skip)).toBe(true);

        act(() => {
            controls.setViewUrn?.(STORED_VIEW_URN);
        });

        const callsWithLiveView = aggregateCalls.filter((call) => call.liveViewUrn === STORED_VIEW_URN);
        const unskipped = callsWithLiveView.filter((call) => !call.skip);

        // The first render that sees the default view still has the previous sidebar copy.
        expect(callsWithLiveView[0]?.skip).toBe(true);
        expect(callsWithLiveView[0]?.viewUrn).toBeUndefined();
        expect(unskipped.length).toBeGreaterThan(0);
        expect(unskipped.every((call) => call.viewUrn === STORED_VIEW_URN)).toBe(true);
    });

    it('runs the base aggregation without waiting for the sidebar view copy', () => {
        const { controls } = renderAggregations(true);
        const callsBeforeView = aggregateCalls.length;

        act(() => {
            controls.setViewUrn?.(STORED_VIEW_URN);
        });

        const firstCallAfterView = aggregateCalls[callsBeforeView];
        expect(firstCallAfterView?.liveViewUrn).toBe(STORED_VIEW_URN);
        expect(firstCallAfterView?.skip).toBe(false);
        expect(firstCallAfterView?.viewUrn).toBeUndefined();
    });
});

describe('useAggregationsQuery search template override', () => {
    beforeEach(() => {
        aggregateCalls.length = 0;
        liveInputs.viewUrn = undefined;
        liveInputs.searchTemplate = undefined;
        liveInputs.searchTemplateReady = true;
    });

    it('holds the View-scoped request until the copy has the override, then sends it', () => {
        const { controls } = renderAggregations(false, STORED_VIEW_URN);
        const callsBefore = aggregateCalls.length;

        act(() => {
            controls.setSearchTemplate?.(TEMPLATE);
        });

        const callsAfter = aggregateCalls.slice(callsBefore).filter((call) => call.liveSearchTemplate === TEMPLATE);
        const unskipped = callsAfter.filter((call) => !call.skip);

        // The first render with the override still has the previous sidebar copy
        expect(callsAfter[0]?.skip).toBe(true);
        expect(unskipped.length).toBeGreaterThan(0);
        expect(unskipped.every((call) => call.searchTemplate === TEMPLATE)).toBe(true);
    });

    it('does not send the override on the base aggregation', () => {
        const { controls } = renderAggregations(true, STORED_VIEW_URN);

        act(() => {
            controls.setSearchTemplate?.(TEMPLATE);
        });

        expect(aggregateCalls.every((call) => call.searchTemplate === undefined)).toBe(true);
    });

    it('holds the View-scoped request while app config, which decides the override, has not loaded', () => {
        liveInputs.searchTemplateReady = false;
        renderAggregations(false, STORED_VIEW_URN);

        expect(aggregateCalls.every((call) => call.skip)).toBe(true);
    });
});
