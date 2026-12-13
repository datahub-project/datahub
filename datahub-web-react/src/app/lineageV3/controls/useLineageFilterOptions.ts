import { useContext, useMemo } from 'react';
import { useTranslation } from 'react-i18next';

import { SelectOption } from '@components/components/Select/types';

import {
    LineageNodesContext,
    isTransformational,
    supportsCombineSiblings,
    useIgnoreSchemaFieldStatus,
} from '@app/lineageV3/common';

import { EntityType } from '@types';

export enum LineageFilterOption {
    OutputPortsOnly = 'output-ports-only',
    HideTransformations = 'hide-transformations',
    HideProcessInstances = 'hide-process-instances',
    ShowGhostEntities = 'show-ghost-entities',
    CombineSiblings = 'combine-siblings',
}

type LineageFilterOptions = {
    options: SelectOption[];
    /** The filters that are on, so the select shows each as a removable pill. */
    values: string[];
    disabledValues: string[];
    onUpdate: (values: string[]) => void;
};

/** The graph's filter switches, shaped for a multi-select: picking a filter turns it on. */
export default function useLineageFilterOptions(): LineageFilterOptions {
    const { t } = useTranslation('lineage');
    const {
        nodes,
        rootUrn,
        rootType,
        nodeVersion,
        dataVersion,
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
    } = useContext(LineageNodesContext);
    const ignoreSchemaFieldStatus = useIgnoreSchemaFieldStatus();

    // Column lineage forces hidden edges on, so that filter stays on and can't be removed.
    const mustShowGhostEntities = rootType === EntityType.SchemaField && ignoreSchemaFieldStatus;
    const hasTransformations = useMemo(
        () => Array.from(nodes.values()).some((node) => node.urn !== rootUrn && isTransformational(node, rootType)),
        // nodes is mutated in place, and useBulkEntityLineage adds neighbors bumping only dataVersion
        // eslint-disable-next-line react-hooks/exhaustive-deps
        [rootUrn, rootType, nodes, nodeVersion, dataVersion],
    );

    const hasSiblings = useMemo(
        () => Array.from(nodes.values()).some((node) => !!node.entity?.siblingUrns?.length),
        // nodes is mutated in place, and useBulkEntityLineage fills in entities bumping only dataVersion
        // eslint-disable-next-line react-hooks/exhaustive-deps
        [nodes, nodeVersion, dataVersion],
    );
    const canCombineSiblings = supportsCombineSiblings(rootType);

    const isDataProduct = rootType === EntityType.DataProduct;
    const options: SelectOption[] = [
        ...(isDataProduct
            ? [{ value: LineageFilterOption.OutputPortsOnly, label: t('controls.filters.outputPortsOnly.label') }]
            : []),
        { value: LineageFilterOption.HideTransformations, label: t('controls.filters.hideTransformations.label') },
        { value: LineageFilterOption.HideProcessInstances, label: t('controls.filters.hideProcessInstances.label') },
        { value: LineageFilterOption.ShowGhostEntities, label: t('controls.filters.showHiddenEdges.label') },
        ...(canCombineSiblings
            ? [
                  {
                      value: LineageFilterOption.CombineSiblings,
                      label: t('controls.filters.combineSiblings.label'),
                      description: t('controls.filters.combineSiblings.description'),
                  },
              ]
            : []),
    ];

    const active: Record<LineageFilterOption, boolean> = {
        [LineageFilterOption.OutputPortsOnly]: isDataProduct && outputPortsOnly,
        [LineageFilterOption.HideTransformations]: hideTransformations,
        [LineageFilterOption.HideProcessInstances]: !showDataProcessInstances,
        [LineageFilterOption.ShowGhostEntities]: showGhostEntities,
        [LineageFilterOption.CombineSiblings]: canCombineSiblings && combineSiblings,
    };
    const values = options.map((o) => o.value).filter((value) => active[value as LineageFilterOption]);

    const disabledValues = [
        ...(hasTransformations ? [] : [LineageFilterOption.HideTransformations]),
        ...(mustShowGhostEntities ? [LineageFilterOption.ShowGhostEntities] : []),
        // An active filter stays removable even before sibling data has loaded
        ...(hasSiblings || combineSiblings ? [] : [LineageFilterOption.CombineSiblings]),
    ];

    const onUpdate = (next: string[]) => {
        const isOn = (option: LineageFilterOption) => next.includes(option);
        if (isDataProduct && isOn(LineageFilterOption.OutputPortsOnly) !== outputPortsOnly) {
            setOutputPortsOnly(isOn(LineageFilterOption.OutputPortsOnly));
        }
        if (isOn(LineageFilterOption.HideTransformations) !== hideTransformations) {
            setHideTransformations(isOn(LineageFilterOption.HideTransformations));
        }
        if (isOn(LineageFilterOption.HideProcessInstances) === showDataProcessInstances) {
            setShowDataProcessInstances(!isOn(LineageFilterOption.HideProcessInstances));
        }
        if (!mustShowGhostEntities && isOn(LineageFilterOption.ShowGhostEntities) !== showGhostEntities) {
            setShowGhostEntities(isOn(LineageFilterOption.ShowGhostEntities));
        }
        if (canCombineSiblings && isOn(LineageFilterOption.CombineSiblings) !== combineSiblings) {
            setCombineSiblings(isOn(LineageFilterOption.CombineSiblings));
        }
    };

    return { options, values, disabledValues, onUpdate };
}
