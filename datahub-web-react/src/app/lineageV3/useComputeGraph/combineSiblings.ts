import { isTransformationPlatform } from '@app/entityV2/shared/transformationPlatforms';
import {
    EdgeId,
    LineageEdge,
    LineageEntity,
    NodeContext,
    createEdgeId,
    isGhostEntity,
    parseEdgeId,
    setDefault,
} from '@app/lineageV3/common';
import { mergeEdges } from '@app/lineageV3/useComputeGraph/lineageGraph.utils';

import { EntityType, LineageDirection } from '@types';

type ContextSubset = Pick<NodeContext, 'nodes' | 'edges' | 'adjacencyList'>;

/** Maps each member of a sibling group, representative included, to the urn of the group's representative. */
export type SiblingRepresentatives = Map<string, string>;

function isCombinable(node: LineageEntity | undefined): node is LineageEntity {
    return node?.type === EntityType.Dataset && !isGhostEntity(node.entity, false);
}

/**
 * Finds the groups of sibling datasets in the graph and picks the node that stands for each.
 *
 * Siblings are linked through their `siblings` aspects, which can be one-way, e.g. a dbt model lists its
 * warehouse table but the table lists every dbt node built on it, so groups are the connected components of
 * those links, as in the backend's sibling groups. A sibling that is not in the graph is not pulled in, and
 * ghost datasets are never combined.
 *
 * The representative is the node that remains in the graph:
 * 1. The home node, so that it is never hidden.
 * 2. Otherwise a node that is not on a transformation platform, as lineage lays those out as transformation steps
 *    by urn, so keeping the warehouse table lets the combined node render as a dataset.
 * 3. Then the primary sibling, then the lowest urn so that the choice is stable.
 *
 * @return Only members of groups of two or more, empty if there are none.
 */
export function computeSiblingRepresentatives(nodes: NodeContext['nodes'], rootUrn: string): SiblingRepresentatives {
    const parent = new Map<string, string>();
    const find = (urn: string): string => {
        let root = urn;
        while (parent.get(root) !== undefined && parent.get(root) !== root) {
            root = parent.get(root) as string;
        }
        // Compress the path
        let current = urn;
        while (current !== root) {
            const next = parent.get(current) as string;
            parent.set(current, root);
            current = next;
        }
        return root;
    };
    const union = (a: string, b: string) => {
        if (!parent.has(a)) parent.set(a, a);
        if (!parent.has(b)) parent.set(b, b);
        const rootA = find(a);
        const rootB = find(b);
        if (rootA !== rootB) parent.set(rootA, rootB);
    };

    nodes.forEach((node, urn) => {
        if (!isCombinable(node)) return;
        node.entity?.siblingUrns?.forEach((siblingUrn) => {
            if (siblingUrn !== urn && isCombinable(nodes.get(siblingUrn))) {
                union(urn, siblingUrn);
            }
        });
    });

    const groups = new Map<string, string[]>();
    parent.forEach((_, urn) => {
        const root = find(urn);
        const group = groups.get(root) ?? [];
        group.push(urn);
        groups.set(root, group);
    });

    const representatives: SiblingRepresentatives = new Map();
    groups.forEach((members) => {
        const representative = pickRepresentative(members, nodes, rootUrn);
        members.forEach((member) => representatives.set(member, representative));
    });
    return representatives;
}

function pickRepresentative(members: string[], nodes: NodeContext['nodes'], rootUrn: string): string {
    if (members.includes(rootUrn)) return rootUrn;
    const physical = members.filter((urn) => !isTransformationPlatform({ urn, type: EntityType.Dataset }));
    const candidates = physical.length ? physical : members;
    return candidates.slice().sort((a, b) => {
        const primaryA = nodes.get(a)?.entity?.isPrimarySibling ? 0 : 1;
        const primaryB = nodes.get(b)?.entity?.isPrimarySibling ? 0 : 1;
        return primaryA - primaryB || a.localeCompare(b);
    })[0];
}

/** The urns that are in a group but are not its representative, i.e. those not drawn. */
export function getHiddenSiblingUrns(representatives: SiblingRepresentatives): string[] {
    return Array.from(representatives.entries())
        .filter(([urn, representative]) => urn !== representative)
        .map(([urn]) => urn);
}

/**
 * Draws each sibling group as its representative alone:
 * - Members other than the representative are removed.
 * - Edges and adjacency of every member go to the representative, so it has the union of their lineage.
 * - Edges between members, e.g. the dbt model -> warehouse table copy edge, are dropped.
 * - The representative shows every member's platform icon, primary first, and takes the primary's name and subtype.
 */
export default function combineSiblings(
    { nodes, edges, adjacencyList }: ContextSubset,
    representatives: SiblingRepresentatives,
): ContextSubset {
    if (!representatives.size) return { nodes, edges, adjacencyList };
    const representativeOf = (urn: string) => representatives.get(urn) ?? urn;

    const membersByRepresentative = new Map<string, string[]>();
    representatives.forEach((representative, urn) => {
        const members = membersByRepresentative.get(representative) ?? [];
        members.push(urn);
        membersByRepresentative.set(representative, members);
    });

    const newNodes: NodeContext['nodes'] = new Map();
    nodes.forEach((node, urn) => {
        if (representativeOf(urn) !== urn) return;
        const members = membersByRepresentative.get(urn);
        newNodes.set(urn, members ? makeCombinedNode(node, members, nodes) : node);
    });

    const newEdges = new Map<EdgeId, LineageEdge>();
    edges.forEach((edge, edgeId) => {
        const [upstream, downstream] = parseEdgeId(edgeId);
        const newUpstream = representativeOf(upstream);
        const newDownstream = representativeOf(downstream);
        if (newUpstream === newDownstream) return;

        const newEdgeId = createEdgeId(newUpstream, newDownstream);
        const existing = newEdges.get(newEdgeId);
        newEdges.set(newEdgeId, existing ? mergeEdges(edge, existing, newNodes) : edge);
    });

    const newAdjacencyList: NodeContext['adjacencyList'] = {
        [LineageDirection.Upstream]: new Map(),
        [LineageDirection.Downstream]: new Map(),
    };
    // Each direction is remapped on its own: query nodes only appear as keys, with their upstream and
    // downstream entities in the respective maps.
    Object.values(LineageDirection).forEach((direction) => {
        adjacencyList[direction].forEach((neighbors, urn) => {
            const newUrn = representativeOf(urn);
            neighbors.forEach((neighbor) => {
                const newNeighbor = representativeOf(neighbor);
                if (newUrn !== newNeighbor) {
                    setDefault(newAdjacencyList[direction], newUrn, new Set<string>()).add(newNeighbor);
                }
            });
        });
    });

    return { nodes: newNodes, edges: newEdges, adjacencyList: newAdjacencyList };
}

/** A copy of the representative that stands for its whole group. The stored node is left as it is. */
function makeCombinedNode(
    representative: LineageEntity,
    memberUrns: string[],
    nodes: NodeContext['nodes'],
): LineageEntity {
    const { entity } = representative;
    if (!entity) return representative;

    const members = memberUrns
        .map((urn) => nodes.get(urn))
        .filter((node): node is LineageEntity => !!node)
        // Primary first, then the representative, then the rest in a stable order
        .sort((a, b) => {
            const rank = (node: LineageEntity) => {
                if (node.entity?.isPrimarySibling) return 0;
                return node.urn === representative.urn ? 1 : 2;
            };
            return rank(a) - rank(b) || a.urn.localeCompare(b.urn);
        });
    const primary = members.find((node) => node.entity?.isPrimarySibling)?.entity;

    const icons = Array.from(
        new Set(members.map((node) => node.entity?.icon).filter((icon): icon is string => !!icon)),
    );
    const siblingIcon = members.find((node) => node.urn !== representative.urn && node.entity?.icon)?.entity?.icon;
    const groupUrns = new Set(memberUrns);

    return {
        ...representative,
        entity: {
            ...entity,
            name: primary?.name || entity.name,
            expandedName: primary?.expandedName || entity.expandedName,
            subtype: primary?.subtype || entity.subtype,
            lineageSiblingIcon: siblingIcon ?? entity.lineageSiblingIcon,
            combinedPlatformIcons: icons.length > 1 ? icons : undefined,
            numUpstreamChildren: sumExternalChildren(members, groupUrns, LineageDirection.Upstream),
            numDownstreamChildren: sumExternalChildren(members, groupUrns, LineageDirection.Downstream),
        },
    };
}

/**
 * The number of children the members have in a direction, not counting the edges between members.
 * A neighbor shared by several members is counted once per member; callers only need to know whether
 * any lineage remains and roughly how much.
 */
function sumExternalChildren(members: LineageEntity[], groupUrns: Set<string>, direction: LineageDirection): number {
    return members.reduce((total, { entity }) => {
        const count =
            direction === LineageDirection.Upstream ? entity?.numUpstreamChildren : entity?.numDownstreamChildren;
        const relationships =
            direction === LineageDirection.Upstream ? entity?.upstreamRelationships : entity?.downstreamRelationships;
        const internal = relationships?.filter((relationship) => groupUrns.has(relationship.urn)).length ?? 0;
        return total + Math.max((count ?? 0) - internal, 0);
    }, 0);
}
