import { MockedProvider } from '@apollo/client/testing';
import { render } from '@testing-library/react';
import React from 'react';

import makeNodeContext from '@app/lineageV3/__tests__/testNodeContext';
import { LineageNodesContext, NodeContext } from '@app/lineageV3/common';
import useLineageFilterOptions, { LineageFilterOption } from '@app/lineageV3/controls/useLineageFilterOptions';
import { entityNodeDefault } from '@app/lineageV3/queries/useSearchAcrossLineage';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType, LineageDirection } from '@types';

type Result = ReturnType<typeof useLineageFilterOptions>;

function Harness({ onResult }: { onResult: (result: Result) => void }) {
    onResult(useLineageFilterOptions());
    return null;
}

function renderOptions(overrides: Partial<NodeContext>) {
    const context = makeNodeContext(overrides);
    let result: Result | undefined;
    const tree = (value: NodeContext) => (
        <MockedProvider>
            <TestPageContainer>
                <LineageNodesContext.Provider value={value}>
                    <Harness
                        onResult={(r) => {
                            result = r;
                        }}
                    />
                </LineageNodesContext.Provider>
            </TestPageContainer>
        </MockedProvider>
    );
    const { rerender } = render(tree(context));
    return {
        context,
        result: result as Result,
        rerenderWith: (changes: Partial<NodeContext>) => {
            rerender(tree({ ...context, ...changes }));
            return result as Result;
        },
    };
}

describe('useLineageFilterOptions', () => {
    it('lists output ports only for a data product root', () => {
        const dataset = renderOptions({ rootType: EntityType.Dataset }).result;
        expect(dataset.options.map((o) => o.value)).not.toContain(LineageFilterOption.OutputPortsOnly);

        const dataProduct = renderOptions({ rootType: EntityType.DataProduct }).result;
        expect(dataProduct.options.map((o) => o.value)).toContain(LineageFilterOption.OutputPortsOnly);
    });

    it('reports the filters that are on, with process instances on while they are hidden', () => {
        const { result } = renderOptions({
            hideTransformations: true,
            showDataProcessInstances: false,
            showGhostEntities: false,
        });

        expect(result.values).toEqual([
            LineageFilterOption.HideTransformations,
            LineageFilterOption.HideProcessInstances,
        ]);
    });

    it('disables hide transformations when the graph has none', () => {
        const { result } = renderOptions({});

        expect(result.disabledValues).toContain(LineageFilterOption.HideTransformations);
    });

    it('enables hide transformations once a transformation loads without a node version bump', () => {
        const { context, rerenderWith } = renderOptions({});
        const jobUrn = 'urn:li:dataJob:(urn:li:dataFlow:(airflow,etl,PROD),load)';
        context.nodes.set(
            jobUrn,
            entityNodeDefault(jobUrn, EntityType.DataJob, LineageDirection.Downstream, context.rootType),
        );

        const result = rerenderWith({ dataVersion: context.dataVersion + 1 });

        expect(result.disabledValues).not.toContain(LineageFilterOption.HideTransformations);
    });

    it('sets only the filters that changed', () => {
        const { context, result } = renderOptions({ showDataProcessInstances: true });

        result.onUpdate([LineageFilterOption.HideProcessInstances, LineageFilterOption.ShowGhostEntities]);

        expect(context.setShowDataProcessInstances).toHaveBeenCalledWith(false);
        expect(context.setShowGhostEntities).toHaveBeenCalledWith(true);
        expect(context.setHideTransformations).not.toHaveBeenCalled();
        expect(context.setOutputPortsOnly).not.toHaveBeenCalled();
    });

    it('clearing turns every filter off', () => {
        const { context, result } = renderOptions({ hideTransformations: true, showDataProcessInstances: false });

        result.onUpdate([]);

        expect(context.setHideTransformations).toHaveBeenCalledWith(false);
        expect(context.setShowDataProcessInstances).toHaveBeenCalledWith(true);
    });

    describe('combine siblings', () => {
        const TABLE = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,db.orders,PROD)';
        const MODEL = 'urn:li:dataset:(urn:li:dataPlatform:dbt,db.orders,PROD)';

        function addSiblingData(context: NodeContext) {
            const node = entityNodeDefault(TABLE, EntityType.Dataset, LineageDirection.Upstream, context.rootType);
            node.entity = { urn: TABLE, type: EntityType.Dataset, name: 'orders', siblingUrns: [MODEL] };
            context.nodes.set(TABLE, node);
        }

        it('is offered for graphs that can combine siblings, and not for a column graph', () => {
            const dataset = renderOptions({ rootType: EntityType.Dataset }).result;
            expect(dataset.options.map((o) => o.value)).toContain(LineageFilterOption.CombineSiblings);

            const column = renderOptions({ rootType: EntityType.SchemaField }).result;
            expect(column.options.map((o) => o.value)).not.toContain(LineageFilterOption.CombineSiblings);
        });

        it('is disabled until the graph has siblings, and can be removed while on', () => {
            const { context, result, rerenderWith } = renderOptions({});
            expect(result.disabledValues).toContain(LineageFilterOption.CombineSiblings);

            addSiblingData(context);
            expect(rerenderWith({ dataVersion: context.dataVersion + 1 }).disabledValues).not.toContain(
                LineageFilterOption.CombineSiblings,
            );

            const active = renderOptions({ combineSiblings: true }).result;
            expect(active.values).toContain(LineageFilterOption.CombineSiblings);
            expect(active.disabledValues).not.toContain(LineageFilterOption.CombineSiblings);
        });

        it('turns the setting on and off', () => {
            const { context, result } = renderOptions({});

            result.onUpdate([LineageFilterOption.CombineSiblings]);

            expect(context.setCombineSiblings).toHaveBeenCalledWith(true);
        });

        it('turns the setting off when cleared', () => {
            const { context, result } = renderOptions({ combineSiblings: true });

            result.onUpdate([]);

            expect(context.setCombineSiblings).toHaveBeenCalledWith(false);
        });

        it('does not report the setting as on for a graph that cannot combine siblings', () => {
            const { result } = renderOptions({ rootType: EntityType.SchemaField, combineSiblings: true });

            expect(result.values).not.toContain(LineageFilterOption.CombineSiblings);
        });
    });
});
