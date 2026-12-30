import { NodeContext } from '@app/lineageV3/common';

import { EntityType, LineageDirection } from '@types';

export default function makeNodeContext(overrides: Partial<NodeContext> = {}): NodeContext {
    return {
        rootUrn: '',
        rootType: EntityType.Dataset,
        nodes: new Map(),
        edges: new Map(),
        adjacencyList: { [LineageDirection.Upstream]: new Map(), [LineageDirection.Downstream]: new Map() },
        boundingBoxEntities: new Map(),
        nodeVersion: 0,
        setNodeVersion: vi.fn(),
        dataVersion: 0,
        setDataVersion: vi.fn(),
        displayVersion: [0, []],
        setDisplayVersion: vi.fn(),
        columnEdgeVersion: 0,
        setColumnEdgeVersion: vi.fn(),
        collapseColumnsVersion: 0,
        setCollapseColumnsVersion: vi.fn(),
        hideTransformations: false,
        setHideTransformations: vi.fn(),
        showDataProcessInstances: false,
        setShowDataProcessInstances: vi.fn(),
        showGhostEntities: false,
        setShowGhostEntities: vi.fn(),
        combineSiblings: false,
        setCombineSiblings: vi.fn(),
        outputPortsOnly: false,
        setOutputPortsOnly: vi.fn(),
        ...overrides,
    };
}
