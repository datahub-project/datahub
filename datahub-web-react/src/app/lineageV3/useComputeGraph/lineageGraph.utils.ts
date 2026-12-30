import {
    FetchStatus,
    LINEAGE_FILTER_TYPE,
    LineageAuditStamp,
    LineageEdge,
    LineageEntity,
    LineageNode,
    NodeContext,
} from '@app/lineageV3/common';

import { LineageDirection } from '@types';

/**
 * Hides nodes known to have no lineage: fetched, with no lineage update in flight, and no edges.
 * Hides nothing until a home member has lineage, so the home box and "Show more" stay visible.
 */
export function hideOrphanedNodes(
    shownNodes: LineageNode[],
    rootUrn: string,
    homeMemberUrns: Set<string>,
    nodes: NodeContext['nodes'],
    adjacencyList: NodeContext['adjacencyList'],
): LineageNode[] {
    const hasLineage = (id: string) =>
        !!adjacencyList[LineageDirection.Upstream].get(id)?.size ||
        !!adjacencyList[LineageDirection.Downstream].get(id)?.size;

    if (!shownNodes.some((node) => homeMemberUrns.has(node.id) && hasLineage(node.id))) {
        return shownNodes;
    }
    return shownNodes.filter(
        (node) =>
            node.id === rootUrn ||
            node.type === LINEAGE_FILTER_TYPE ||
            !isLineageKnown(nodes.get(node.id)) ||
            hasLineage(node.id),
    );
}

/** Whether a node's lineage has been fetched and no lineage update is in flight. */
export function isLineageKnown(node: LineageEntity | undefined): boolean {
    return (
        !!node?.entity &&
        node.fetchStatus[LineageDirection.Upstream] !== FetchStatus.LOADING &&
        node.fetchStatus[LineageDirection.Downstream] !== FetchStatus.LOADING
    );
}

/** Merge two edges, each representing a different path between two nodes. */
export function mergeEdges(
    edgeA: LineageEdge | undefined,
    edgeB: LineageEdge | undefined,
    nodes: NodeContext['nodes'],
): LineageEdge {
    const viaA = edgeA?.via && nodes.has(edgeA.via) ? edgeA.via : undefined;
    const viaB = edgeB?.via && nodes.has(edgeB.via) ? edgeB.via : undefined;
    return {
        isManual: edgeA?.isManual && edgeB?.isManual,
        created: getLatestTimestamp(edgeA?.created, edgeB?.created),
        updated: getLatestTimestamp(edgeA?.updated, edgeB?.updated),
        isDisplayed: (edgeA?.isDisplayed || edgeB?.isDisplayed) ?? false,
        via: viaA || viaB,
    };
}

export function getLatestTimestamp(
    a: LineageAuditStamp | undefined,
    b: LineageAuditStamp | undefined,
): LineageAuditStamp | undefined {
    if (a?.timestamp && b?.timestamp) {
        return a.timestamp > b.timestamp ? a : b;
    }
    return a ?? b;
}
