import { act, render } from '@testing-library/react';
import React, { useMemo, useState } from 'react';
import { describe, expect, it, vi } from 'vitest';

import { FetchStatus, LineageEntity, LineageNodesContext, NodeContext } from '@app/lineageV3/common';
import useResetLineageGraph from '@app/lineageV3/initialize/useResetLineageGraph';
import useBulkEntityLineage from '@app/lineageV3/queries/useBulkEntityLineage';

import { EntityType, LineageDirection } from '@types';

const URN = 'urn:li:dataset:(urn:li:dataPlatform:mysql,db.src,PROD)';

type QueryOptions = {
    skip: boolean;
    variables: { urns: string[]; includeGhostEntities: boolean };
    onCompleted: (data: unknown) => void;
};
const queryCalls = vi.hoisted(() => [] as QueryOptions[]);

vi.mock('@graphql/lineage.generated', () => ({
    useGetBulkEntityLineageV2Query: (options: QueryOptions) => {
        queryCalls.push(options);
        return { loading: false, refetch: vi.fn() };
    },
}));
vi.mock('@app/lineageV3/utils/useGetLineageTimeParams', () => ({
    useGetLineageTimeParams: () => ({ startTimeMillis: undefined, endTimeMillis: undefined }),
}));
vi.mock('@app/useAppConfig', () => ({ useAppConfig: () => ({ config: { featureFlags: {} } }) }));
vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: () => ({
        getLineageVizConfigV2: (type: EntityType) => ({ urn: URN, type }),
        getLineageAssets: () => [],
    }),
}));
vi.mock('@app/lineageV3/common', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@app/lineageV3/common')>()),
    useIgnoreSchemaFieldStatus: () => false,
}));
vi.mock('@app/lineageV3/queries/pruneAllDuplicateEdges', () => ({ default: vi.fn() }));

const makeInitialNode = (): LineageEntity =>
    ({
        id: URN,
        urn: URN,
        type: EntityType.Dataset,
        isExpanded: { [LineageDirection.Upstream]: true, [LineageDirection.Downstream]: true },
        fetchStatus: {
            [LineageDirection.Upstream]: FetchStatus.COMPLETE,
            [LineageDirection.Downstream]: FetchStatus.COMPLETE,
        },
        filters: {
            [LineageDirection.Upstream]: { facetFilters: new Map() },
            [LineageDirection.Downstream]: { facetFilters: new Map() },
        },
    }) as LineageEntity;

function Fetcher() {
    useBulkEntityLineage([URN]);
    return null;
}

let setShowGhost: (value: boolean) => void = () => {};

// Mirrors the lineage tree: the reset runs in a parent of the component that fetches entities.
function Graph() {
    const [nodes] = useState(() => new Map<string, LineageEntity>());
    const [edges] = useState(() => new Map());
    const [adjacencyList] = useState(() => ({
        [LineageDirection.Upstream]: new Map(),
        [LineageDirection.Downstream]: new Map(),
    }));
    const [nodeVersion, setNodeVersion] = useState(0);
    const [dataVersion, setDataVersion] = useState(0);
    const [displayVersion, setDisplayVersion] = useState<[number, string[]]>([0, []]);
    const [showGhostEntities, setShowGhostEntities] = useState(false);
    setShowGhost = setShowGhostEntities;

    const context = useMemo(
        () =>
            ({
                rootUrn: URN,
                rootType: EntityType.Dataset,
                nodes,
                edges,
                adjacencyList,
                nodeVersion,
                setNodeVersion,
                dataVersion,
                setDataVersion,
                displayVersion,
                setDisplayVersion,
                showGhostEntities,
                hideTransformations: false,
            }) as unknown as NodeContext,
        [nodes, edges, adjacencyList, nodeVersion, dataVersion, displayVersion, showGhostEntities],
    );
    useResetLineageGraph(context, URN, EntityType.Dataset, makeInitialNode);

    return (
        <LineageNodesContext.Provider value={context}>
            <Fetcher />
        </LineageNodesContext.Provider>
    );
}

const activeFetches = () => queryCalls.filter((call) => !call.skip);

describe('useResetLineageGraph with useBulkEntityLineage', () => {
    it('refetches the cleared home node with ghost entities after the toggle', () => {
        render(<Graph />);

        const firstFetch = activeFetches().at(-1);
        expect(firstFetch?.variables).toMatchObject({ urns: [URN], includeGhostEntities: false });
        act(() => firstFetch?.onCompleted({ entities: [{ urn: URN, type: EntityType.Dataset }] }));
        expect(queryCalls.at(-1)?.skip).toBe(true);

        act(() => setShowGhost(true));

        expect(activeFetches().at(-1)?.variables).toMatchObject({ urns: [URN], includeGhostEntities: true });
    });
});
