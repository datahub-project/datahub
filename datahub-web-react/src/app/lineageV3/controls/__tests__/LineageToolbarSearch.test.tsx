import { MockedProvider } from '@apollo/client/testing';
import { render, screen, waitFor } from '@testing-library/react';
import React, { useContext } from 'react';
import { ReactFlowProvider } from 'reactflow';

import LineageVisualizationContext from '@app/lineageV3/LineageVisualizationContext';
import makeNodeContext from '@app/lineageV3/__tests__/testNodeContext';
import { LineageDisplayContext, LineageEntity, LineageNodesContext } from '@app/lineageV3/common';
import LineageToolbarSearch from '@app/lineageV3/controls/LineageToolbarSearch';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const ORDERS = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,orders,PROD)';
const CUSTOMERS = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,customers,PROD)';
const CHART = 'urn:li:chart:(looker,revenue)';

function entity(urn: string, type: EntityType, name: string, parentName?: string): LineageEntity {
    return {
        id: urn,
        urn,
        type,
        entity: { name, parent: parentName ? { name: parentName } : undefined },
    } as LineageEntity;
}

const NODES = new Map([
    [ORDERS, entity(ORDERS, EntityType.Dataset, 'orders')],
    [CUSTOMERS, entity(CUSTOMERS, EntityType.Dataset, 'customers')],
    [CHART, entity(CHART, EntityType.Chart, 'revenue', 'orders dashboard')],
]);

function Harness({
    searchQuery,
    setSearchedEntity,
}: {
    searchQuery: string;
    setSearchedEntity: (id: string | null) => void;
}) {
    const display = useContext(LineageDisplayContext);
    const visualization = useContext(LineageVisualizationContext);
    return (
        <LineageNodesContext.Provider value={makeNodeContext({ nodes: NODES })}>
            <LineageDisplayContext.Provider value={{ ...display, shownUrns: [ORDERS, CUSTOMERS, CHART] }}>
                <LineageVisualizationContext.Provider value={{ ...visualization, searchQuery, setSearchedEntity }}>
                    <LineageToolbarSearch />
                </LineageVisualizationContext.Provider>
            </LineageDisplayContext.Provider>
        </LineageNodesContext.Provider>
    );
}

function renderSearch(searchQuery: string) {
    const setSearchedEntity = vi.fn();
    render(
        <MockedProvider>
            <TestPageContainer>
                <ReactFlowProvider>
                    <Harness searchQuery={searchQuery} setSearchedEntity={setSearchedEntity} />
                </ReactFlowProvider>
            </TestPageContainer>
        </MockedProvider>,
    );
    return { setSearchedEntity };
}

describe('LineageToolbarSearch', () => {
    it('matches nodes by name or parent name and moves to the first match', async () => {
        const { setSearchedEntity } = renderSearch('orders');

        expect(screen.getByText('1 / 2')).toBeInTheDocument();
        await waitFor(() => expect(setSearchedEntity).toHaveBeenCalledWith(ORDERS));
    });

    it('shows no matches when nothing matches', () => {
        renderSearch('nothing');

        expect(screen.getByText('0 / 0')).toBeInTheDocument();
    });
});
