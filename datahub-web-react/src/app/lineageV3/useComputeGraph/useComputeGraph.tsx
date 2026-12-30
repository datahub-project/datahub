import { useContext, useMemo } from 'react';
import { Edge } from 'reactflow';

import LineageGraphContext from '@app/lineageV3/LineageGraphContext';
import {
    BOUNDING_BOX_ENTITY_TYPES,
    LineageFilter,
    LineageNodesContext,
    NodeContext,
    supportsCombineSiblings,
    useIgnoreSchemaFieldStatus,
} from '@app/lineageV3/common';
import { LineageVisualizationNode } from '@app/lineageV3/useComputeGraph/NodeBuilder';
import computeBoundingBoxGraph from '@app/lineageV3/useComputeGraph/boundingBoxes/computeBoundingBoxGraph';
import { computeSiblingRepresentatives, getHiddenSiblingUrns } from '@app/lineageV3/useComputeGraph/combineSiblings';
import computeDataFlowGraph from '@app/lineageV3/useComputeGraph/computeDataFlowGraph';
import computeImpactAnalysisGraph from '@app/lineageV3/useComputeGraph/computeImpactAnalysisGraph';
import getFineGrainedLineage, { FineGrainedLineageData } from '@app/lineageV3/useComputeGraph/getFineGrainedLineage';
import { LevelsInfo } from '@app/lineageV3/useComputeGraph/limitNodes/limitNodesUtils';
import { useAppConfig } from '@app/useAppConfig';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { EntityType } from '@types';

interface ProcessedData {
    fineGrainedLineage: FineGrainedLineageData;
    flowNodes: LineageVisualizationNode[];
    flowEdges: Edge[];
    resetPositions: boolean;
    levelsInfo: LevelsInfo;
    levelsMap?: Map<string, number>;
    /** Pagination state for each node and direction with filtered-out children,
     * keyed by `createLineageFilterNodeId`. */
    lineageFilters: Map<string, LineageFilter>;
    /** Adjacency list of the computed graph, e.g. with edges connected through hidden nodes.
     * Used to compute node highlighting. */
    adjacencyList: NodeContext['adjacencyList'];
    /** Combined siblings that are not drawn, but whose data is still needed, e.g. for their column lineage. */
    hiddenSiblingUrns: string[];
}

/**
 * Computes nodes and edges to render via ReactFlow.
 * See child functions for more details.
 */
export default function useComputeGraph(): ProcessedData {
    const ignoreSchemaFieldStatus = useIgnoreSchemaFieldStatus();
    const appConfig = useAppConfig();
    const entityRegistry = useEntityRegistry();
    const { showLineageFilterNodes } = appConfig.config.featureFlags;
    const {
        rootUrn,
        rootType,
        nodes,
        edges,
        adjacencyList,
        nodeVersion,
        dataVersion,
        displayVersion,
        hideTransformations,
        showDataProcessInstances,
        showGhostEntities,
        combineSiblings: shouldCombineSiblings,
        outputPortsOnly,
        boundingBoxEntities,
    } = useContext(LineageNodesContext);
    const displayVersionNumber = displayVersion[0];
    const { isModuleView } = useContext(LineageGraphContext);

    const siblingRepresentatives = useMemo(
        () =>
            shouldCombineSiblings && supportsCombineSiblings(rootType)
                ? computeSiblingRepresentatives(nodes, rootUrn)
                : new Map<string, string>(),
        // nodes is mutated in place; entities loading bumps dataVersion, adding nodes bumps nodeVersion
        // eslint-disable-next-line react-hooks/exhaustive-deps
        [shouldCombineSiblings, rootType, rootUrn, nodes, nodeVersion, dataVersion],
    );
    const hiddenSiblingUrns = useMemo(() => getHiddenSiblingUrns(siblingRepresentatives), [siblingRepresentatives]);

    const fineGrainedLineage = useMemo(
        () => {
            const fgl = getFineGrainedLineage({ nodes, edges, rootType, siblingRepresentatives }, entityRegistry);
            console.debug(fgl);
            return fgl;
        }, // eslint-disable-next-line react-hooks/exhaustive-deps
        [nodes, edges, rootType, entityRegistry, dataVersion, siblingRepresentatives],
    );

    const {
        flowNodes,
        flowEdges,
        resetPositions,
        levelsInfo,
        levelsMap,
        lineageFilters,
        adjacencyList: displayedAdjacencyList,
    } = useMemo(
        () => {
            const context = {
                rootType,
                nodes,
                edges,
                adjacencyList,
                hideTransformations,
                showDataProcessInstances,
                showGhostEntities,
                outputPortsOnly,
                boundingBoxEntities,
                siblingRepresentatives,
            };

            if (rootType === EntityType.DataFlow) {
                const result = computeDataFlowGraph(
                    rootUrn,
                    rootType,
                    context,
                    entityRegistry,
                    ignoreSchemaFieldStatus,
                    showLineageFilterNodes,
                );
                return {
                    ...result,
                    levelsInfo: {},
                    levelsMap: new Map(),
                };
            }

            if (BOUNDING_BOX_ENTITY_TYPES.has(rootType)) {
                const result = computeBoundingBoxGraph(
                    rootUrn,
                    context,
                    entityRegistry,
                    ignoreSchemaFieldStatus,
                    showLineageFilterNodes,
                );
                return {
                    ...result,
                    levelsInfo: {},
                    levelsMap: new Map(),
                };
            }

            return computeImpactAnalysisGraph(
                rootUrn,
                rootType,
                context,
                entityRegistry,
                ignoreSchemaFieldStatus,
                undefined,
                new Map(),
                undefined,
                isModuleView,
                showLineageFilterNodes,
            );
        },
        // eslint-disable-next-line react-hooks/exhaustive-deps
        [
            rootUrn,
            rootType,
            nodes,
            edges,
            adjacencyList,
            nodeVersion,
            displayVersionNumber,
            hideTransformations,
            showDataProcessInstances,
            showGhostEntities,
            outputPortsOnly,
            siblingRepresentatives,
            entityRegistry,
            ignoreSchemaFieldStatus,
            dataVersion,
            isModuleView,
            showLineageFilterNodes,
        ],
    );

    return {
        flowNodes,
        flowEdges,
        fineGrainedLineage,
        resetPositions,
        levelsInfo,
        levelsMap,
        lineageFilters,
        adjacencyList: displayedAdjacencyList,
        hiddenSiblingUrns,
    };
}
