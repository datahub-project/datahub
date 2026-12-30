import {
    ColumnRef,
    ENTITY_LEVEL_FIELD,
    FineGrainedLineage,
    FineGrainedLineageMap,
    FineGrainedOperationRef,
    NodeContext,
    createColumnRef,
    createEdgeId,
    createFineGrainedOperationRef,
    isUrnTransformational,
    parseColumnRef,
    setDefault,
} from '@app/lineageV3/common';
import { SiblingRepresentatives } from '@app/lineageV3/useComputeGraph/combineSiblings';
import { downgradeV2FieldPath } from '@app/lineageV3/utils/downgradeV2FieldPath';
import { getV1FieldPathFromSchemaFieldUrn } from '@app/lineageV3/utils/lineageUtils';
import { FineGrainedOperation } from '@app/sharedV2/EntitySidebarContext';
import { getFieldPathFromSchemaFieldUrn, getSourceUrnFromSchemaFieldUrn } from '@src/app/entityV2/schemaField/utils';
import { EntityRegistry } from '@src/entityRegistryContext';

import { EntityType } from '@types';

export interface FineGrainedLineageData {
    indirect: FineGrainedLineage;
    fineGrainedOperations: Map<FineGrainedOperationRef, FineGrainedOperation>;
}

interface TentativeEdge {
    upstreamRef: ColumnRef;
    downstreamRef: ColumnRef;
    queryRef?: ColumnRef;
    operationRef?: FineGrainedOperationRef;
}

/**
 * Check if a schema field exists in a dataset's schema
 * @param datasetUrn URN of the dataset
 * @param fieldPath Path of the schema field to check
 * @param nodes Map of nodes containing schema metadata
 * @returns true if the field exists, false otherwise
 */
export function schemaFieldExists(datasetUrn: string, fieldPath: string, nodes: NodeContext['nodes']): boolean {
    const node = nodes.get(datasetUrn);
    if (!node?.entity?.lineageAssets) {
        return false;
    }

    return node.entity.lineageAssets.has(downgradeV2FieldPath(fieldPath));
}

/**
 * Piece together column-level lineage directly from aspects,
 * e.g. dataset upstreamLineage, chart inputFields, datajob dataJobInputOutput, and metric metricUpstreams
 *
 * @param context Node context. With `siblingRepresentatives`, a column of a combined sibling is attributed to the
 *        same column of its representative, as the sibling is not drawn; edges between the two are dropped.
 * @param entityRegistry Resolves urns to entity types, to find paths through transformations
 * @return A map of column -> column edges, enhanced with information about the query for each edge.
 */
export default function getFineGrainedLineage(
    context: Pick<NodeContext, 'nodes' | 'edges' | 'rootType'> & { siblingRepresentatives?: SiblingRepresentatives },
    entityRegistry: EntityRegistry,
): FineGrainedLineageData {
    const { nodes, edges, rootType, siblingRepresentatives } = context;

    const indirect: FineGrainedLineage = { downstream: new Map(), upstream: new Map() };
    const fineGrainedOperations: Map<FineGrainedOperationRef, FineGrainedOperation> = new Map();
    // CLL that may be deduplicated, if there exists a column-level path through transformational nodes
    const tentativeEdges: TentativeEdge[] = [];

    /** The column on the group's representative that stands for this column, or the column itself if none does. */
    function toRepresentativeRef(urn: string, field: string): ColumnRef {
        const representativeUrn = siblingRepresentatives?.get(urn);
        if (!representativeUrn || representativeUrn === urn) return createColumnRef(urn, field);
        if (field === ENTITY_LEVEL_FIELD) return createColumnRef(representativeUrn, field);
        const representativeField = findMatchingField(representativeUrn, field, nodes);
        return representativeField === undefined
            ? createColumnRef(urn, field)
            : createColumnRef(representativeUrn, representativeField);
    }

    function processEdge(
        upstreamUrn: string,
        upstreamField: string,
        downstreamUrn: string,
        downstreamField: string,
        intermediateIsQuery?: boolean,
        intermediateRef?: ColumnRef,
        operationRef?: FineGrainedOperationRef,
    ) {
        // Drop ghost edges and self edges. Edges between the same column on two siblings are kept:
        // siblings are drawn as separate nodes (e.g. a dbt model as a transformation node), so the
        // edge is drawable, and it lets column lineage pass through a hidden sibling.
        if (
            !nodes.has(upstreamUrn) ||
            !nodes.has(downstreamUrn) ||
            createColumnRef(upstreamUrn, upstreamField) === createColumnRef(downstreamUrn, downstreamField)
        ) {
            return;
        }

        // Validate that both upstream and downstream schema fields actually exist in their datasets
        // This prevents phantom lineage connections when fine-grained lineage references non-existent fields
        // An entity-level downstream stands for the entity itself, so there is no field to validate
        if (
            !schemaFieldExists(upstreamUrn, upstreamField, nodes) ||
            (downstreamField !== ENTITY_LEVEL_FIELD && !schemaFieldExists(downstreamUrn, downstreamField, nodes))
        ) {
            return;
        }

        const isEdgeDisplayed = !!edges.get(createEdgeId(upstreamUrn, downstreamUrn))?.isDisplayed;
        const upstreamRef = toRepresentativeRef(upstreamUrn, upstreamField);
        const downstreamRef = toRepresentativeRef(downstreamUrn, downstreamField);
        // The same column on two combined siblings is one column now, e.g. a dbt model's column and the
        // warehouse table column it is copied to
        if (upstreamRef === downstreamRef) return;

        if (isEdgeDisplayed || (!intermediateIsQuery && intermediateRef)) {
            addFineGrainedEdges(indirect, upstreamRef, downstreamRef, intermediateRef, operationRef);
        } else {
            tentativeEdges.push({ upstreamRef, downstreamRef, queryRef: intermediateRef, operationRef });
        }
    }

    nodes.forEach((node) => {
        node.entity?.fineGrainedLineages?.forEach((entry) => {
            let operationRef: FineGrainedOperationRef | undefined;
            let queryRef: ColumnRef | undefined;
            const intermediateNode = entry.query || (node.entity?.type === EntityType.DataJob && node.entity.urn);
            if (intermediateNode) {
                operationRef = createFineGrainedOperationRef(intermediateNode, entry.upstreams, entry.downstreams);
                queryRef = createColumnRef(intermediateNode, operationRef);
                fineGrainedOperations.set(operationRef, {
                    inputColumns: entry.upstreams?.map((ref) => [ref.urn, ref.path]) || undefined,
                    outputColumns: entry.downstreams?.map((ref) => [ref.urn, ref.path]) || undefined,
                    transformOperation: entry.transformOperation || undefined,
                });
            }
            entry.upstreams?.forEach((upstream) => {
                entry.downstreams?.forEach((downstream) => {
                    processEdge(
                        upstream.urn,
                        upstream.path,
                        downstream.urn,
                        downstream.path,
                        !!entry.query,
                        queryRef,
                        operationRef,
                    );
                });
            });
        });
        node.entity?.inputFields?.fields?.forEach((input) => {
            // Upstream of chart's field `schemaField` comes in as `schemaFieldUrn`
            if (input?.schemaFieldUrn && input?.schemaField) {
                const upstreamUrn = getSourceUrnFromSchemaFieldUrn(input.schemaFieldUrn);
                const upstreamField = getFieldPathFromSchemaFieldUrn(input.schemaFieldUrn);
                processEdge(upstreamUrn, upstreamField, node.urn, input.schemaField.fieldPath);
            }
        });
        node.entity?.upstreamSchemaFieldUrns?.forEach((schemaFieldUrn) => {
            processEdge(
                getSourceUrnFromSchemaFieldUrn(schemaFieldUrn),
                getV1FieldPathFromSchemaFieldUrn(schemaFieldUrn),
                node.urn,
                ENTITY_LEVEL_FIELD,
            );
        });
    });

    tentativeEdges
        .filter(
            ({ upstreamRef, downstreamRef }) =>
                !isTransformationalPath(indirect.downstream, upstreamRef, downstreamRef, rootType, entityRegistry),
        )
        .forEach(({ upstreamRef, downstreamRef, queryRef, operationRef }) => {
            addFineGrainedEdges(indirect, upstreamRef, downstreamRef, queryRef, operationRef);
        });

    return {
        indirect,
        fineGrainedOperations,
    };
}

/**
 * The field of a dataset that is the same column as `field` on its sibling. Warehouses and dbt can disagree on
 * the case of a column name, so an exact match is preferred but any case-insensitive match is taken.
 */
function findMatchingField(datasetUrn: string, field: string, nodes: NodeContext['nodes']): string | undefined {
    const assets = nodes.get(datasetUrn)?.entity?.lineageAssets;
    if (!assets) return undefined;
    const downgraded = downgradeV2FieldPath(field);
    if (assets.has(downgraded)) return downgraded;
    const lowerCased = downgraded.toLowerCase();
    return Array.from(assets.keys()).find((key) => key.toLowerCase() === lowerCased);
}

function addFineGrainedEdges(
    fgl: FineGrainedLineage,
    upstreamRef: ColumnRef,
    downstreamRef: ColumnRef,
    queryRef?: ColumnRef,
    operationRef?: FineGrainedOperationRef,
) {
    if (queryRef) {
        setDefault(fgl.upstream, downstreamRef, new Map()).set(queryRef, operationRef);
        setDefault(fgl.upstream, queryRef, new Map()).set(upstreamRef, null);
        setDefault(fgl.downstream, upstreamRef, new Map()).set(queryRef, operationRef);
        setDefault(fgl.downstream, queryRef, new Map()).set(downstreamRef, null);
    } else {
        setDefault(fgl.upstream, downstreamRef, new Map()).set(upstreamRef, null);
        setDefault(fgl.downstream, upstreamRef, new Map()).set(downstreamRef, null);
    }
}

function isTransformationalPath(
    downstreamMap: FineGrainedLineageMap,
    upstreamRef: ColumnRef,
    downstreamRef: ColumnRef,
    rootType: EntityType,
    entityRegistry: EntityRegistry,
): boolean {
    const stack = [upstreamRef];
    const seen = new Set<string>(stack);
    for (let node = stack.pop(); node; node = stack.pop()) {
        const found = Array.from(downstreamMap.get(node)?.keys() || []).some((childRef) => {
            if (childRef === downstreamRef) return true;
            if (!seen.has(childRef)) {
                const [childUrn] = parseColumnRef(childRef);
                if (isUrnTransformational(childUrn, rootType, entityRegistry)) {
                    stack.push(childRef);
                    seen.add(childRef);
                }
            }
            return false;
        });
        if (found) {
            return true;
        }
    }
    return false;
}
