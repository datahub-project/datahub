import { MockedProvider } from '@apollo/client/testing';
import { waitFor } from '@testing-library/react';
import React, { ReactNode } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { LineageEntity, LineageNodesContext, NodeContext } from '@app/lineageV3/common';
import useBulkEntityLineage from '@app/lineageV3/queries/useBulkEntityLineage';
import { renderHook } from '@utils/test-utils/renderHook';

import { GetBulkEntityLineageV2Document } from '@graphql/lineage.generated';
import { EntityType, LineageDirection } from '@types';

const timeParams = vi.hoisted(() => ({
    current: { startTimeMillis: undefined, endTimeMillis: undefined } as {
        startTimeMillis?: number;
        endTimeMillis?: number;
    },
}));

vi.mock('@app/lineageV3/utils/useGetLineageTimeParams', () => ({
    useGetLineageTimeParams: () => timeParams.current,
}));

vi.mock('@app/useAppConfig', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@app/useAppConfig')>()),
    useAppConfig: () => ({ config: { featureFlags: {} } }),
}));

const vizConfig = vi.hoisted(() => ({ current: null as Record<string, unknown> | null }));
vi.mock('@app/useEntityRegistry', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@app/useEntityRegistry')>()),
    useEntityRegistry: () => ({ getLineageVizConfigV2: () => vizConfig.current, getLineageAssets: () => [] }),
}));

vi.mock('@app/lineageV3/common', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@app/lineageV3/common')>()),
    useIgnoreSchemaFieldStatus: () => false,
}));

vi.mock('@app/lineageV3/queries/pruneAllDuplicateEdges', () => ({ default: vi.fn() }));

const notificationError = vi.hoisted(() => vi.fn());
vi.mock('@components', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@components')>()),
    notification: { error: notificationError, success: vi.fn(), info: vi.fn(), open: vi.fn() },
}));

const URN = 'urn:li:dataset:(urn:li:dataPlatform:mysql,db.t,PROD)';

function makeContext(): NodeContext {
    const nodes = new Map<string, LineageEntity>();
    // A shown node with no entity details yet — the batch will try (and here, fail) to load it.
    nodes.set(URN, {
        id: URN,
        urn: URN,
        type: EntityType.Dataset,
        direction: LineageDirection.Upstream,
        entity: undefined,
        isExpanded: { [LineageDirection.Upstream]: true, [LineageDirection.Downstream]: false },
        fetchStatus: {
            [LineageDirection.Upstream]: 'UNFETCHED',
            [LineageDirection.Downstream]: 'UNNEEDED',
        },
        filters: {
            [LineageDirection.Upstream]: { facetFilters: new Map() },
            [LineageDirection.Downstream]: { facetFilters: new Map() },
        },
    } as unknown as LineageEntity);

    return {
        rootUrn: URN,
        rootType: EntityType.Dataset,
        nodes,
        edges: new Map(),
        adjacencyList: {
            [LineageDirection.Upstream]: new Map(),
            [LineageDirection.Downstream]: new Map(),
        },
        hideTransformations: false,
        showGhostEntities: false,
        dataVersion: 0,
        setDataVersion: vi.fn(),
        setDisplayVersion: vi.fn(),
    } as unknown as NodeContext;
}

describe('useBulkEntityLineage', () => {
    beforeEach(() => {
        timeParams.current = { startTimeMillis: undefined, endTimeMillis: undefined };
        vizConfig.current = null;
        notificationError.mockClear();
    });

    it('surfaces an error and stops re-requesting when a batch fails', async () => {
        let requestCount = 0;
        const mocks = Array.from({ length: 4 }).map(() => ({
            request: { query: GetBulkEntityLineageV2Document },
            variableMatcher: () => {
                requestCount += 1;
                return true;
            },
            error: new Error('backend stalled'),
        }));

        const context = makeContext();
        const wrapper = ({ children }: { children?: ReactNode }) => (
            <MockedProvider mocks={mocks} addTypename={false}>
                <LineageNodesContext.Provider value={context}>{children}</LineageNodesContext.Provider>
            </MockedProvider>
        );

        renderHook(() => useBulkEntityLineage([URN]), { wrapper });

        await waitFor(() =>
            expect(notificationError).toHaveBeenCalledWith(expect.objectContaining({ key: 'lineage-load-error' })),
        );
        // The failed urn is not re-requested in a loop.
        expect(requestCount).toBe(1);
    });

    it('retries a failed urn after the time range changes', async () => {
        let requestCount = 0;
        const mocks = Array.from({ length: 4 }).map(() => ({
            request: { query: GetBulkEntityLineageV2Document },
            variableMatcher: () => {
                requestCount += 1;
                return true;
            },
            error: new Error('backend stalled'),
        }));

        const context = makeContext();
        const wrapper = ({ children }: { children?: ReactNode }) => (
            <MockedProvider mocks={mocks} addTypename={false}>
                <LineageNodesContext.Provider value={context}>{children}</LineageNodesContext.Provider>
            </MockedProvider>
        );

        const { rerender } = renderHook(() => useBulkEntityLineage([URN]), { wrapper });
        await waitFor(() => expect(notificationError).toHaveBeenCalled());
        expect(requestCount).toBe(1);

        timeParams.current = { startTimeMillis: 1_000, endTimeMillis: 2_000 };
        rerender();

        await waitFor(() => expect(requestCount).toBe(2));
    });

    describe('siblings combined into one node', () => {
        const TABLE = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,db.orders,PROD)';
        const MODEL = 'urn:li:dataset:(urn:li:dataPlatform:dbt,db.orders,PROD)';
        const NEXT_MODEL = 'urn:li:dataset:(urn:li:dataPlatform:dbt,db.order_totals,PROD)';

        // The dbt model, found upstream of the home table, has a downstream model of its own. Only the
        // model's upstream is needed in the separate view, but a combined node has lineage in both directions.
        function makeSiblingContext(): NodeContext {
            const context = makeContext();
            const node = (urn: string, direction: LineageDirection | undefined, fetchStatus: Record<string, string>) =>
                ({
                    id: urn,
                    urn,
                    type: EntityType.Dataset,
                    direction,
                    isExpanded: {},
                    fetchStatus,
                    filters: {},
                }) as unknown as LineageEntity;
            context.nodes.clear();
            context.nodes.set(TABLE, node(TABLE, undefined, { UPSTREAM: 'UNFETCHED', DOWNSTREAM: 'UNFETCHED' }));
            context.nodes.set(
                MODEL,
                node(MODEL, LineageDirection.Upstream, { UPSTREAM: 'UNFETCHED', DOWNSTREAM: 'UNNEEDED' }),
            );
            return context;
        }

        async function loadModel(combineSiblings: boolean) {
            vizConfig.current = {
                urn: MODEL,
                name: 'orders',
                type: EntityType.Dataset,
                exists: true,
                siblingUrns: [TABLE],
                downstreamRelationships: [
                    { urn: NEXT_MODEL, entity: { urn: NEXT_MODEL, type: EntityType.Dataset }, paths: [] },
                ],
            };
            const mocks = [
                {
                    request: { query: GetBulkEntityLineageV2Document },
                    variableMatcher: () => true,
                    result: { data: { entities: [{ type: EntityType.Dataset, urn: MODEL }] } },
                },
            ];
            const context = { ...makeSiblingContext(), rootUrn: TABLE, combineSiblings };
            const wrapper = ({ children }: { children?: ReactNode }) => (
                <MockedProvider mocks={mocks} addTypename={false}>
                    <LineageNodesContext.Provider value={context}>{children}</LineageNodesContext.Provider>
                </MockedProvider>
            );

            renderHook(() => useBulkEntityLineage([MODEL]), { wrapper });
            await waitFor(() => expect(context.nodes.get(MODEL)?.entity).toBeDefined());
            return context;
        }

        it("adds a combined sibling's neighbors in a direction only its representative needs", async () => {
            const context = await loadModel(true);

            expect(context.nodes.has(NEXT_MODEL)).toBe(true);
            expect(context.edges.has(`${MODEL}-:-${NEXT_MODEL}`)).toBe(true);
        });

        it('adds the neighbors of a sibling that loaded before its group was known', async () => {
            const downstreamRelationships = [
                { urn: NEXT_MODEL, entity: { urn: NEXT_MODEL, type: EntityType.Dataset }, paths: [] },
            ];
            // The model's entity is already set, without its downstream model, as it was not needed. Now the home
            // table loads and says the model is its sibling.
            vizConfig.current = {
                urn: TABLE,
                name: 'orders',
                type: EntityType.Dataset,
                exists: true,
                siblingUrns: [MODEL],
            };
            const mocks = [
                {
                    request: { query: GetBulkEntityLineageV2Document },
                    variableMatcher: () => true,
                    result: { data: { entities: [{ type: EntityType.Dataset, urn: TABLE }] } },
                },
            ];
            const context = { ...makeSiblingContext(), rootUrn: TABLE, combineSiblings: true };
            const model = context.nodes.get(MODEL) as LineageEntity;
            model.entity = {
                urn: MODEL,
                type: EntityType.Dataset,
                name: 'orders',
                exists: true,
                siblingUrns: [TABLE],
                downstreamRelationships,
            } as unknown as LineageEntity['entity'];
            const wrapper = ({ children }: { children?: ReactNode }) => (
                <MockedProvider mocks={mocks} addTypename={false}>
                    <LineageNodesContext.Provider value={context}>{children}</LineageNodesContext.Provider>
                </MockedProvider>
            );

            renderHook(() => useBulkEntityLineage([TABLE]), { wrapper });

            await waitFor(() => expect(context.nodes.has(NEXT_MODEL)).toBe(true));
            expect(context.edges.has(`${MODEL}-:-${NEXT_MODEL}`)).toBe(true);
        });

        it('does not add them when siblings are not combined', async () => {
            const context = await loadModel(false);

            expect(context.nodes.has(NEXT_MODEL)).toBe(false);
            expect(context.edges.has(`${MODEL}-:-${NEXT_MODEL}`)).toBe(false);
        });
    });
});
