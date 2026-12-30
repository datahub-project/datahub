import React, { useState } from 'react';

import {
    BOUNDING_BOX_ENTITY_TYPES,
    EdgeId,
    LineageEdge,
    LineageEntity,
    LineageNodesContext,
    NodeContext,
} from '@app/lineageV3/common';
import DAGNodeInitializer from '@app/lineageV3/initialize/DataFlowGraphInitializer';
import DataProductGraphInitializer from '@app/lineageV3/initialize/DataProductGraphInitializer';
import ImpactAnalysisNodeInitializer from '@app/lineageV3/initialize/ImpactAnalysisNodeInitializer';
import SemanticModelGraphInitializer from '@app/lineageV3/initialize/SemanticModelGraphInitializer';
import useShouldCombineSiblings from '@app/lineageV3/settings/useShouldCombineSiblings';
import useShouldHideTransformations from '@app/lineageV3/settings/useShouldHideTransformations';
import useShouldShowDataProcessInstances from '@app/lineageV3/settings/useShouldShowDataProcessInstances';
import useShouldShowGhostEntities from '@app/lineageV3/settings/useShouldShowGhostEntities';
import { FetchedEntityV2 } from '@app/lineageV3/types';
import { useGetLineageTimeParams } from '@app/lineageV3/utils/useGetLineageTimeParams';

import { EntityType, LineageDirection } from '@types';

interface Props {
    urn: string;
    type: EntityType;
}

export default function LineageExplorer(props: Props) {
    const { urn, type } = props;

    const { startTimeMillis, endTimeMillis } = useGetLineageTimeParams();
    // The DataProduct and SemanticModel member queries don't take the time params, so after the
    // time-range reset nothing would re-add their members. Remounting refetches them. DataFlow
    // refetches its child jobs on a time-range change itself (useFetchChildDataJobs).
    const timeRangeKey = `${startTimeMillis}-${endTimeMillis}`;

    const [nodes] = useState(new Map<string, LineageEntity>());
    const [edges] = useState(new Map<EdgeId, LineageEdge>());
    const [adjacencyList] = useState({
        [LineageDirection.Upstream]: new Map(),
        [LineageDirection.Downstream]: new Map(),
    });
    const [boundingBoxEntities] = useState(new Map<string, FetchedEntityV2>());
    const [nodeVersion, setNodeVersion] = useState(0);
    const [dataVersion, setDataVersion] = useState(0);
    const [columnEdgeVersion, setColumnEdgeVersion] = useState(0);
    const [collapseColumnsVersion, setCollapseColumnsVersion] = useState(0);
    const [displayVersion, setDisplayVersion] = useState<[number, string[]]>([0, []]);
    const [hideTransformations, setHideTransformations] = useShouldHideTransformations();
    const [showDataProcessInstances, setShowDataProcessInstances] = useShouldShowDataProcessInstances();

    const [showGhostEntities, setShowGhostEntities] = useShouldShowGhostEntities(type);
    const [combineSiblings, setCombineSiblings] = useShouldCombineSiblings();
    const [outputPortsOnly, setOutputPortsOnly] = useState(false);

    const context: NodeContext = {
        rootUrn: urn,
        rootType: type,
        nodes,
        edges,
        adjacencyList,
        boundingBoxEntities,
        nodeVersion,
        setNodeVersion,
        dataVersion,
        setDataVersion,
        displayVersion,
        setDisplayVersion,
        columnEdgeVersion,
        setColumnEdgeVersion,
        collapseColumnsVersion,
        setCollapseColumnsVersion,
        hideTransformations,
        setHideTransformations,
        showDataProcessInstances,
        setShowDataProcessInstances,
        showGhostEntities,
        setShowGhostEntities,
        combineSiblings,
        setCombineSiblings,
        outputPortsOnly,
        setOutputPortsOnly,
    };

    return (
        <LineageNodesContext.Provider value={context}>
            {type === EntityType.DataFlow && <DAGNodeInitializer urn={urn} type={type} />}
            {type === EntityType.DataProduct && (
                <DataProductGraphInitializer key={timeRangeKey} urn={urn} type={type} />
            )}
            {type === EntityType.SemanticModel && (
                <SemanticModelGraphInitializer key={timeRangeKey} urn={urn} type={type} />
            )}
            {type !== EntityType.DataFlow && !BOUNDING_BOX_ENTITY_TYPES.has(type) && (
                <ImpactAnalysisNodeInitializer urn={urn} type={type} />
            )}
        </LineageNodesContext.Provider>
    );
}
