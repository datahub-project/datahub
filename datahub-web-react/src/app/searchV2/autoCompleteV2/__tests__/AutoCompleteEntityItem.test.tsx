import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';

import AutoCompleteEntityItem from '@app/searchV2/autoCompleteV2/AutoCompleteEntityItem';
import { AppConfigContext, DEFAULT_APP_CONFIG } from '@src/appConfigContext';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { Entity, EntityType } from '@types';

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.sales.ord_hdr,PROD)';
const column = {
    urn: `urn:li:schemaField:(${DATASET_URN},CUST_ID)`,
    type: EntityType.SchemaField,
    fieldPath: 'CUST_ID',
    parent: { urn: DATASET_URN, type: EntityType.Dataset, name: 'ord_hdr', properties: { name: 'ord_hdr' } },
} as unknown as Entity;
const dataset = { urn: DATASET_URN, type: EntityType.Dataset, name: 'ord_hdr' } as unknown as Entity;

function renderItem(entity: Entity, flagEnabled: boolean, variant: 'searchBar' | 'select' = 'searchBar') {
    const config = {
        ...DEFAULT_APP_CONFIG,
        featureFlags: { ...DEFAULT_APP_CONFIG.featureFlags, showSchemaFieldParentInSearch: flagEnabled },
    };
    render(
        <MockedProvider>
            <TestPageContainer>
                <AppConfigContext.Provider value={{ config, loaded: true, refreshContext: () => null }}>
                    <AutoCompleteEntityItem entity={entity} query="CUST" variant={variant} />
                </AppConfigContext.Provider>
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('AutoCompleteEntityItem column rows', () => {
    it('names the dataset under a column when the feature flag is on', () => {
        renderItem(column, true);
        expect(screen.getByTestId('entity-title-second-line').textContent).toBe(
            'of ord_hdr (analytics.sales.ord_hdr.CUST_ID)',
        );
        // The row is a link itself, so the line must not add an anchor inside it.
        expect(screen.getByTestId('schema-field-path-link').tagName).not.toBe('A');
    });

    it('adds no line to a column while the feature flag is off', () => {
        renderItem(column, false);
        expect(screen.queryByTestId('entity-title-second-line')).toBeNull();
    });

    it('adds no line in a picker, where a click on the row selects it', () => {
        renderItem(column, true, 'select');
        expect(screen.queryByTestId('entity-title-second-line')).toBeNull();
    });

    it('adds no line to other entities', () => {
        renderItem(dataset, true);
        expect(screen.queryByTestId('entity-title-second-line')).toBeNull();
    });
});
