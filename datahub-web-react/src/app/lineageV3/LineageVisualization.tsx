import React, { useContext, useEffect, useState } from 'react';
import ReactFlow, { Background, BackgroundVariant, Edge, EdgeTypes, MiniMap, NodeTypes, useReactFlow } from 'reactflow';
import 'reactflow/dist/style.css';
import styled, { useTheme } from 'styled-components';

import LineageAnnotationNode, {
    LINEAGE_ANNOTATION_NODE_NAME,
} from '@app/lineageV3/LineageAnnotationNode/LineageAnnotationNode';
import DataFlowLineageControlNode, {
    DATA_FLOW_LINEAGE_CONTROL_NODE_NAME,
} from '@app/lineageV3/LineageBoundingBoxNode/DataFlowLineageControlNode';
import LineageBoundingBoxNode, {
    LINEAGE_BOUNDING_BOX_NODE_NAME,
} from '@app/lineageV3/LineageBoundingBoxNode/LineageBoundingBoxNode';
import { CUSTOM_SMOOTH_STEP_EDGE_NAME, CustomSmoothStepEdge } from '@app/lineageV3/LineageEdge/CustomSmoothStepEdge';
import {
    DATA_JOB_INPUT_OUTPUT_EDGE_NAME,
    DataJobInputOutputEdge,
} from '@app/lineageV3/LineageEdge/DataJobInputOutputEdge';
import { LINEAGE_TABLE_EDGE_NAME, LineageTableEdge } from '@app/lineageV3/LineageEdge/LineageTableEdge';
import TentativeEdge, { TENTATIVE_EDGE_NAME } from '@app/lineageV3/LineageEdge/TentativeEdge';
import LineageEmptyGraphNudge from '@app/lineageV3/LineageEmptyGraphNudge';
import LineageEntityNode, { LINEAGE_ENTITY_NODE_NAME } from '@app/lineageV3/LineageEntityNode/LineageEntityNode';
import LineageFilterNodeBasic, {
    LINEAGE_FILTER_NODE_NAME,
} from '@app/lineageV3/LineageFilterNode/LineageFilterNodeBasic';
import LineageGraphContext from '@app/lineageV3/LineageGraphContext';
import LineageTransformationNode, {
    LINEAGE_TRANSFORMATION_NODE_NAME,
} from '@app/lineageV3/LineageTransformationNode/LineageTransformationNode';
import LineageVisualizationContext from '@app/lineageV3/LineageVisualizationContext';
import { LineageDisplayContext, LineageNodesContext, TRANSITION_DURATION_MS } from '@app/lineageV3/common';
import LineageToolbar from '@app/lineageV3/controls/LineageToolbar';
import LineageViewControls from '@app/lineageV3/controls/LineageViewControls';
import LineageControls from '@app/lineageV3/controls/legacy/LineageControls';
import SearchControl from '@app/lineageV3/controls/legacy/SearchControl';
import ZoomControls from '@app/lineageV3/controls/legacy/ZoomControls';
import LineageSVGs from '@app/lineageV3/lineageSVGs';
import { LineageVisualizationNode } from '@app/lineageV3/useComputeGraph/NodeBuilder';
import { useAppConfig } from '@app/useAppConfig';

const Layout = styled.div`
    display: flex;
    flex-direction: column;
    flex: 1;
    min-width: 0;
    height: 100%;
`;

const Canvas = styled.div`
    position: relative;
    flex: 1;
    min-height: 0;
`;

const StyledReactFlow = styled(ReactFlow)<{ isDraggingBoundingBox: boolean; $edgesOnTop: boolean }>`
    ${({ isDraggingBoundingBox }) =>
        !isDraggingBoundingBox &&
        `
        .react-flow__node-lineage-entity:not(.dragging) {
            transition: transform ${TRANSITION_DURATION_MS}ms ease-in-out;
        }
        .react-flow__node-lineage-bounding-box:not(.dragging) {
            transition: transform ${TRANSITION_DURATION_MS}ms ease-in-out;        
        }
        `}

    /* Hovered nodes render above their neighbors, so overlays like the expand/contract
       controls are not hidden behind other nodes. Overrides React Flow's inline z-index. */
    .react-flow__node-lineage-entity:hover,
    .react-flow__node-lineage-transformation:hover {
        z-index: 1000 !important;
    }

    /* reactflow/dist/style.css is a compile-time light stylesheet. Most of it never
       reaches this graph — nodes and edges are custom, no handles are rendered, and
       attribution is off via proOptions — but the shift-drag selection box is stock,
       and it ships in Google blue rather than our brand. */
    .react-flow__nodesselection-rect,
    .react-flow__selection {
        background: ${({ theme }) => theme.colors.bgSelected};
        border: 1px dotted ${({ theme }) => theme.colors.borderSelected};
    }
`;

// TODO: Bring back after figuring out how to no overlap expand / contract actions
// On node hover, bring edges to the top
// ${({ $edgesOnTop }) =>
//     $edgesOnTop &&
//     `.react-flow__node-lineage-entity:not(.selected) {
//         z-index: -1 !important;
//     }`}

// Smaller than React Flow's 200x150 default, so it covers less of the graph.
const MINIMAP_WIDTH_PX = 120;
const MINIMAP_HEIGHT_PX = 80;

const nodeTypes: NodeTypes = {
    [LINEAGE_ENTITY_NODE_NAME]: LineageEntityNode,
    [LINEAGE_TRANSFORMATION_NODE_NAME]: LineageTransformationNode,
    [LINEAGE_FILTER_NODE_NAME]: LineageFilterNodeBasic,
    [LINEAGE_BOUNDING_BOX_NODE_NAME]: LineageBoundingBoxNode,
    [DATA_FLOW_LINEAGE_CONTROL_NODE_NAME]: DataFlowLineageControlNode,
    [LINEAGE_ANNOTATION_NODE_NAME]: LineageAnnotationNode,
};

const edgeTypes: EdgeTypes = {
    [LINEAGE_TABLE_EDGE_NAME]: LineageTableEdge,
    [TENTATIVE_EDGE_NAME]: TentativeEdge,
    [DATA_JOB_INPUT_OUTPUT_EDGE_NAME]: DataJobInputOutputEdge,
    [CUSTOM_SMOOTH_STEP_EDGE_NAME]: CustomSmoothStepEdge,
};

interface Props {
    initialNodes: LineageVisualizationNode[];
    initialEdges: Edge[];
}

// React flow doesn't always emit events if it re-renders at the same time
const MemoizedLineageVisualization = React.memo(LineageVisualization);
export default MemoizedLineageVisualization;

function LineageVisualization({ initialNodes, initialEdges }: Props) {
    const [searchQuery, setSearchQuery] = useState('');
    const [isFocused, setIsFocused] = useState(false);
    const [isDraggingBoundingBox, setIsDraggingBoundingBox] = useState(false);
    const [searchedEntity, setSearchedEntity] = useState<string | null>(null);
    const { highlightedEdges, setSelectedColumn, setDisplayedMenuNode } = useContext(LineageDisplayContext);
    const theme = useTheme();
    useFitView(searchedEntity);
    useHandleKeyboardDeselect(setSelectedColumn);
    const { isModuleView } = useContext(LineageGraphContext);
    const { lineageToolbarEnabled } = useAppConfig().config.featureFlags;
    // Keyboard shortcuts stay on while the toolbar's search, outside the graph, has focus
    const focusHandlers = { onFocus: () => setIsFocused(true), onBlur: () => setIsFocused(false) };

    const graph = (
        <StyledReactFlow
            isDraggingBoundingBox={isDraggingBoundingBox}
            defaultNodes={initialNodes}
            defaultEdges={initialEdges}
            // Selection change event does not get emitted without timeout
            onPaneClick={() => setTimeout(() => setSelectedColumn(null), 0)}
            onClick={() => setDisplayedMenuNode(null)}
            onNodeDragStart={(_e, node) => {
                // eslint-disable-next-line no-param-reassign
                node.data.dragged = true;
            }}
            nodeTypes={nodeTypes}
            edgeTypes={edgeTypes}
            proOptions={{ hideAttribution: true }}
            nodesDraggable
            nodeDragThreshold={3}
            selectNodesOnDrag={false}
            nodesConnectable={false}
            minZoom={0.3}
            maxZoom={5}
            fitView
            fitViewOptions={{ maxZoom: 1, duration: 0 }}
            $edgesOnTop={!!highlightedEdges.size}
            tabIndex={0} // Allow focus for keyboard shortcuts
            {...(lineageToolbarEnabled ? {} : focusHandlers)}
        >
            {/* Background and MiniMap take their colors as props rather than CSS, and
                both default to fixed light values. */}
            <Background variant={BackgroundVariant.Dots} color={theme.colors.lineageBackgroundDot} />
            {!isModuleView && (
                <>
                    {!lineageToolbarEnabled && (
                        <>
                            <ZoomControls />
                            <SearchControl />
                            <LineageControls />
                        </>
                    )}
                    <LineageEmptyGraphNudgePanel />
                    <MiniMap
                        position="bottom-right"
                        ariaLabel={null}
                        pannable
                        zoomable
                        style={{
                            backgroundColor: theme.colors.bgSurface,
                            ...(lineageToolbarEnabled && { width: MINIMAP_WIDTH_PX, height: MINIMAP_HEIGHT_PX }),
                        }}
                        nodeColor={theme.colors.border}
                        maskColor={theme.colors.overlayMedium}
                    />
                </>
            )}
        </StyledReactFlow>
    );

    return (
        <LineageVisualizationContext.Provider
            value={{
                searchQuery,
                setSearchQuery,
                searchedEntity,
                setSearchedEntity,
                isFocused,
                isDraggingBoundingBox,
                setIsDraggingBoundingBox,
            }}
        >
            <LineageSVGs />
            {lineageToolbarEnabled ? (
                <Layout {...focusHandlers}>
                    {!isModuleView && <LineageToolbar />}
                    <Canvas>
                        {graph}
                        {/* Outside React Flow so the alchemy ActionsBar positions against the canvas */}
                        {!isModuleView && <LineageViewControls />}
                    </Canvas>
                </Layout>
            ) : (
                graph
            )}
        </LineageVisualizationContext.Provider>
    );
}

function useFitView(searchedEntity: string | null) {
    const { fitView } = useReactFlow();

    useEffect(() => {
        if (searchedEntity) {
            fitView({ duration: 600, maxZoom: 1, nodes: [{ id: searchedEntity }] });
        }
    }, [searchedEntity, fitView]);
}

function useHandleKeyboardDeselect(setSelectedColumn: (value: string | null) => void) {
    useEffect(() => {
        function handleKeyPress(e: KeyboardEvent) {
            if (e.key === 'Escape') {
                // Prevents conflicts with React Flow escape handler
                const timeout = setTimeout(() => setSelectedColumn(null), 0);
                return () => clearTimeout(timeout);
            }
            return () => {};
        }

        document.addEventListener('keydown', handleKeyPress);
        return () => {
            document.removeEventListener('keydown', handleKeyPress);
        };
    }, [setSelectedColumn]);
}

function LineageEmptyGraphNudgePanel() {
    const { rootUrn, adjacencyList, nodes, showGhostEntities, setShowGhostEntities } = useContext(LineageNodesContext);

    return (
        <LineageEmptyGraphNudge
            rootUrn={rootUrn}
            adjacencyList={adjacencyList}
            nodes={nodes}
            showGhostEntities={showGhostEntities}
            setShowGhostEntities={setShowGhostEntities}
        />
    );
}
