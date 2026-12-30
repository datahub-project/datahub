import { FetchStatus, LineageEdge, LineageEntity, createEdgeId } from '@app/lineageV3/common';
import { FetchedEntityV2 } from '@app/lineageV3/types';
import combineSiblings, {
    computeSiblingRepresentatives,
    getHiddenSiblingUrns,
} from '@app/lineageV3/useComputeGraph/combineSiblings';

import { EntityType, LineageDirection } from '@types';

const TABLE = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.orders,PROD)';
const MODEL = 'urn:li:dataset:(urn:li:dataPlatform:dbt,db.schema.orders,PROD)';
const UPSTREAM_TABLE = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,db.schema.raw_orders,PROD)';
const UPSTREAM_MODEL = 'urn:li:dataset:(urn:li:dataPlatform:dbt,db.schema.raw_orders,PROD)';
const DOWNSTREAM_DASHBOARD = 'urn:li:dashboard:(looker,orders)';

function makeNode(urn: string, entity?: Partial<FetchedEntityV2>): LineageEntity {
    return {
        id: urn,
        urn,
        type: urn.startsWith('urn:li:dataset') ? EntityType.Dataset : EntityType.Dashboard,
        entity: entity && ({ urn, name: urn, exists: true, ...entity } as FetchedEntityV2),
        isExpanded: { [LineageDirection.Upstream]: true, [LineageDirection.Downstream]: true },
        fetchStatus: {
            [LineageDirection.Upstream]: FetchStatus.COMPLETE,
            [LineageDirection.Downstream]: FetchStatus.COMPLETE,
        },
        filters: {
            [LineageDirection.Upstream]: { facetFilters: new Map() },
            [LineageDirection.Downstream]: { facetFilters: new Map() },
        },
    };
}

function makeNodes(...list: LineageEntity[]) {
    return new Map(list.map((node) => [node.urn, node]));
}

const edge = (overrides: Partial<LineageEdge> = {}): LineageEdge => ({ isDisplayed: true, ...overrides });

/** A dbt model whose warehouse table is built from it: model -> table, with the model's lineage around it. */
function makeOrdersGraph() {
    const nodes = makeNodes(
        makeNode(UPSTREAM_MODEL, { icon: 'dbt.png', siblingUrns: [UPSTREAM_TABLE], isPrimarySibling: true }),
        makeNode(UPSTREAM_TABLE, { icon: 'snowflake.png', siblingUrns: [UPSTREAM_MODEL] }),
        makeNode(MODEL, {
            icon: 'dbt.png',
            name: 'orders model',
            subtype: 'Model',
            siblingUrns: [TABLE],
            isPrimarySibling: true,
        }),
        makeNode(TABLE, { icon: 'snowflake.png', name: 'ORDERS', subtype: 'Table', siblingUrns: [MODEL] }),
        makeNode(DOWNSTREAM_DASHBOARD, { icon: 'looker.png' }),
    );
    const edges = new Map<string, LineageEdge>([
        [createEdgeId(UPSTREAM_MODEL, MODEL), edge()],
        [createEdgeId(UPSTREAM_MODEL, UPSTREAM_TABLE), edge()], // copy edge
        [createEdgeId(MODEL, TABLE), edge()], // copy edge
        [createEdgeId(TABLE, DOWNSTREAM_DASHBOARD), edge()],
    ]);
    const adjacencyList = {
        [LineageDirection.Upstream]: new Map([
            [MODEL, new Set([UPSTREAM_MODEL])],
            [UPSTREAM_TABLE, new Set([UPSTREAM_MODEL])],
            [TABLE, new Set([MODEL])],
            [DOWNSTREAM_DASHBOARD, new Set([TABLE])],
        ]),
        [LineageDirection.Downstream]: new Map([
            [UPSTREAM_MODEL, new Set([MODEL, UPSTREAM_TABLE])],
            [MODEL, new Set([TABLE])],
            [TABLE, new Set([DOWNSTREAM_DASHBOARD])],
        ]),
    };
    return { nodes, edges, adjacencyList };
}

describe('computeSiblingRepresentatives', () => {
    it('picks the warehouse table over a dbt model, even when the model is primary', () => {
        const { nodes } = makeOrdersGraph();

        const representatives = computeSiblingRepresentatives(nodes, DOWNSTREAM_DASHBOARD);

        expect(representatives.get(MODEL)).toBe(TABLE);
        expect(representatives.get(TABLE)).toBe(TABLE);
        expect(representatives.get(UPSTREAM_MODEL)).toBe(UPSTREAM_TABLE);
        expect(representatives.has(DOWNSTREAM_DASHBOARD)).toBe(false);
    });

    it('always picks the home node, so that it is never hidden', () => {
        const { nodes } = makeOrdersGraph();

        const representatives = computeSiblingRepresentatives(nodes, MODEL);

        expect(representatives.get(TABLE)).toBe(MODEL);
        expect(representatives.get(MODEL)).toBe(MODEL);
    });

    it('picks the primary among members that are not on a transformation platform', () => {
        const other = 'urn:li:dataset:(urn:li:dataPlatform:bigquery,db.schema.orders,PROD)';
        const nodes = makeNodes(
            makeNode(TABLE, { siblingUrns: [other] }),
            makeNode(other, { siblingUrns: [TABLE], isPrimarySibling: true }),
        );

        expect(computeSiblingRepresentatives(nodes, 'unrelated').get(TABLE)).toBe(other);
    });

    it('is deterministic when no member is primary', () => {
        const other = 'urn:li:dataset:(urn:li:dataPlatform:bigquery,db.schema.orders,PROD)';
        const nodes = makeNodes(makeNode(TABLE, { siblingUrns: [other] }), makeNode(other, { siblingUrns: [TABLE] }));

        expect(computeSiblingRepresentatives(nodes, 'unrelated').get(TABLE)).toBe(other);
    });

    it('groups members that are only linked one way, through a shared sibling', () => {
        // Two dbt nodes built on one table: each lists the table, the table lists both.
        const secondModel = 'urn:li:dataset:(urn:li:dataPlatform:dbt,db.schema.orders_v2,PROD)';
        const nodes = makeNodes(
            makeNode(MODEL, { siblingUrns: [TABLE] }),
            makeNode(secondModel, { siblingUrns: [TABLE] }),
            makeNode(TABLE, { siblingUrns: [MODEL, secondModel] }),
        );

        const representatives = computeSiblingRepresentatives(nodes, 'unrelated');

        expect(new Set(representatives.values())).toEqual(new Set([TABLE]));
        expect(representatives.size).toBe(3);
    });

    it('does not pull in a sibling that is not in the graph', () => {
        const nodes = makeNodes(makeNode(TABLE, { siblingUrns: [MODEL] }));

        expect(computeSiblingRepresentatives(nodes, TABLE).size).toBe(0);
    });

    it('does not combine a ghost sibling', () => {
        const nodes = makeNodes(
            makeNode(TABLE, { siblingUrns: [MODEL] }),
            makeNode(MODEL, { siblingUrns: [TABLE], exists: false }),
        );

        expect(computeSiblingRepresentatives(nodes, TABLE).size).toBe(0);
    });

    it('combines a sibling whose entity has not loaded, from the other side', () => {
        const nodes = makeNodes(makeNode(TABLE, { siblingUrns: [MODEL] }), makeNode(MODEL));

        expect(computeSiblingRepresentatives(nodes, TABLE).get(MODEL)).toBe(TABLE);
    });

    it('lists the members that are not drawn', () => {
        const { nodes } = makeOrdersGraph();

        const hidden = getHiddenSiblingUrns(computeSiblingRepresentatives(nodes, DOWNSTREAM_DASHBOARD));

        expect(new Set(hidden)).toEqual(new Set([MODEL, UPSTREAM_MODEL]));
    });
});

describe('combineSiblings', () => {
    it('removes members other than the representative', () => {
        const store = makeOrdersGraph();
        const representatives = computeSiblingRepresentatives(store.nodes, DOWNSTREAM_DASHBOARD);

        const result = combineSiblings(store, representatives);

        expect(new Set(result.nodes.keys())).toEqual(new Set([UPSTREAM_TABLE, TABLE, DOWNSTREAM_DASHBOARD]));
    });

    it('moves the lineage of every member to the representative and drops the edges between members', () => {
        const store = makeOrdersGraph();
        const representatives = computeSiblingRepresentatives(store.nodes, DOWNSTREAM_DASHBOARD);

        const result = combineSiblings(store, representatives);

        expect(new Set(result.edges.keys())).toEqual(
            new Set([createEdgeId(UPSTREAM_TABLE, TABLE), createEdgeId(TABLE, DOWNSTREAM_DASHBOARD)]),
        );
        expect(result.adjacencyList[LineageDirection.Upstream].get(TABLE)).toEqual(new Set([UPSTREAM_TABLE]));
        expect(result.adjacencyList[LineageDirection.Downstream].get(UPSTREAM_TABLE)).toEqual(new Set([TABLE]));
        expect(result.adjacencyList[LineageDirection.Downstream].get(TABLE)).toEqual(new Set([DOWNSTREAM_DASHBOARD]));
        expect(result.adjacencyList[LineageDirection.Upstream].get(DOWNSTREAM_DASHBOARD)).toEqual(new Set([TABLE]));
    });

    it("keeps the lineage of the members' own neighbors", () => {
        // The dbt model, but not its table, has a downstream model.
        const store = makeOrdersGraph();
        const nextModel = 'urn:li:dataset:(urn:li:dataPlatform:dbt,db.schema.order_totals,PROD)';
        store.nodes.set(nextModel, makeNode(nextModel));
        store.edges.set(createEdgeId(MODEL, nextModel), edge());
        store.adjacencyList[LineageDirection.Downstream].get(MODEL)?.add(nextModel);
        store.adjacencyList[LineageDirection.Upstream].set(nextModel, new Set([MODEL]));
        const representatives = computeSiblingRepresentatives(store.nodes, TABLE);

        const result = combineSiblings(store, representatives);

        expect(result.edges.has(createEdgeId(TABLE, nextModel))).toBe(true);
        expect(result.adjacencyList[LineageDirection.Downstream].get(TABLE)).toEqual(
            new Set([DOWNSTREAM_DASHBOARD, nextModel]),
        );
    });

    it('merges edges that become the same edge, and keeps the query of an edge', () => {
        const store = makeOrdersGraph();
        const query = 'urn:li:query:orders';
        store.nodes.set(query, { ...makeNode(query), type: EntityType.Query });
        // Both members feed the dashboard, one of them through a query
        store.edges.set(createEdgeId(MODEL, DOWNSTREAM_DASHBOARD), edge({ via: query, updated: { timestamp: 5 } }));
        store.edges.set(createEdgeId(TABLE, DOWNSTREAM_DASHBOARD), edge({ isDisplayed: false }));
        const representatives = computeSiblingRepresentatives(store.nodes, DOWNSTREAM_DASHBOARD);

        const merged = combineSiblings(store, representatives).edges.get(createEdgeId(TABLE, DOWNSTREAM_DASHBOARD));

        expect(merged?.isDisplayed).toBe(true);
        expect(merged?.via).toBe(query);
        expect(merged?.updated?.timestamp).toBe(5);
    });

    it('shows both platform icons on the representative, primary first, and takes the primary name', () => {
        const store = makeOrdersGraph();
        const representatives = computeSiblingRepresentatives(store.nodes, DOWNSTREAM_DASHBOARD);

        const { entity } = combineSiblings(store, representatives).nodes.get(TABLE) as LineageEntity;

        expect(entity?.combinedPlatformIcons).toEqual(['dbt.png', 'snowflake.png']);
        expect(entity?.lineageSiblingIcon).toBe('dbt.png');
        expect(entity?.name).toBe('orders model');
        expect(entity?.subtype).toBe('Model');
        expect(entity?.icon).toBe('snowflake.png');
    });

    it('leaves the stored nodes alone', () => {
        const store = makeOrdersGraph();
        const tableBefore = store.nodes.get(TABLE);
        const representatives = computeSiblingRepresentatives(store.nodes, DOWNSTREAM_DASHBOARD);

        const result = combineSiblings(store, representatives);

        expect(store.nodes.get(TABLE)).toBe(tableBefore);
        expect(tableBefore?.entity?.combinedPlatformIcons).toBeUndefined();
        expect(result.nodes.get(TABLE)).not.toBe(tableBefore);
        expect(store.edges.has(createEdgeId(MODEL, TABLE))).toBe(true);
    });

    it('does not count the edge between members as lineage of the combined node', () => {
        // Counts and relationships are those of the stored entities, which include the copy edge
        const nodes = makeNodes(
            makeNode(MODEL, {
                siblingUrns: [TABLE],
                numDownstreamChildren: 1,
                downstreamRelationships: [{ urn: TABLE }] as FetchedEntityV2['downstreamRelationships'],
            }),
            makeNode(TABLE, {
                siblingUrns: [MODEL],
                numUpstreamChildren: 1,
                upstreamRelationships: [{ urn: MODEL }] as FetchedEntityV2['upstreamRelationships'],
                numDownstreamChildren: 2,
            }),
        );
        const store = {
            nodes,
            edges: new Map([[createEdgeId(MODEL, TABLE), edge()]]),
            adjacencyList: {
                [LineageDirection.Upstream]: new Map([[TABLE, new Set([MODEL])]]),
                [LineageDirection.Downstream]: new Map([[MODEL, new Set([TABLE])]]),
            },
        };

        const { entity } = combineSiblings(store, computeSiblingRepresentatives(nodes, TABLE)).nodes.get(
            TABLE,
        ) as LineageEntity;

        expect(entity?.numUpstreamChildren).toBe(0);
        expect(entity?.numDownstreamChildren).toBe(2);
    });

    it('returns the graph as it is when there is nothing to combine', () => {
        const store = makeOrdersGraph();

        expect(combineSiblings(store, new Map())).toEqual(store);
    });
});
