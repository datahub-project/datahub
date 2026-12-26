import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import {
    AssertionDetailsSection,
    getAssertionStructuredPropertyRows,
    getLogicFromAssertion,
    hasAssertionDetails,
} from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/summary/AssertionDetailsSection';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { Assertion, AssertionType, EntityType, StructuredPropertiesEntry } from '@types';

vi.mock('@app/entityV2/shared/tabs/Properties/useHydratedEntityMap', () => ({
    useHydratedEntityMap: () => ({}),
}));

function structuredPropertyEntry(qualifiedName: string, value: string, isHidden = false): StructuredPropertiesEntry {
    return {
        structuredProperty: {
            urn: `urn:li:structuredProperty:${qualifiedName}`,
            type: EntityType.StructuredProperty,
            exists: true,
            definition: { qualifiedName, displayName: qualifiedName },
            settings: { isHidden },
        },
        values: [{ __typename: 'StringValue', stringValue: value }],
        valueEntities: [],
        associatedUrn: 'urn:li:assertion:a',
    } as unknown as StructuredPropertiesEntry;
}

function assertionWithStructuredProperties(entries: StructuredPropertiesEntry[]): Assertion {
    return {
        urn: 'urn:li:assertion:a',
        info: { type: AssertionType.Custom, customAssertion: { type: 'dbt', entityUrn: 'u' } },
        structuredProperties: { properties: entries },
    } as Assertion;
}

describe('AssertionDetailsSection helpers', () => {
    it('extracts logic from CUSTOM, DATASET, and SQL assertions', () => {
        expect(
            getLogicFromAssertion({
                info: {
                    type: AssertionType.Custom,
                    customAssertion: { logic: 'SELECT 1', type: 'dbt', entityUrn: 'u' },
                },
            } as Assertion),
        ).toBe('SELECT 1');

        expect(
            getLogicFromAssertion({
                info: {
                    type: AssertionType.Dataset,
                    datasetAssertion: { logic: 'WHERE x IS NOT NULL', datasetUrn: 'u' },
                },
            } as Assertion),
        ).toBe('WHERE x IS NOT NULL');

        expect(
            getLogicFromAssertion({
                info: {
                    type: AssertionType.Sql,
                    sqlAssertion: { statement: 'SELECT COUNT(*) FROM t', entityUrn: 'u' },
                },
            } as Assertion),
        ).toBe('SELECT COUNT(*) FROM t');
    });

    it('returns null when there is no logic for the assertion type', () => {
        expect(
            getLogicFromAssertion({
                info: { type: AssertionType.Freshness },
            } as Assertion),
        ).toBeNull();
        expect(getLogicFromAssertion({} as Assertion)).toBeNull();
    });

    it('hasAssertionDetails is true when logic or customProperties are present', () => {
        expect(
            hasAssertionDetails({
                info: {
                    type: AssertionType.Custom,
                    customAssertion: { type: 'dbt', entityUrn: 'u', logic: 'SELECT 1' },
                },
            } as Assertion),
        ).toBe(true);

        expect(
            hasAssertionDetails({
                info: {
                    type: AssertionType.Custom,
                    customAssertion: { type: 'dbt', entityUrn: 'u' },
                    customProperties: [{ key: 'suite', value: 'demo' }],
                },
            } as Assertion),
        ).toBe(true);

        expect(
            hasAssertionDetails({
                info: {
                    type: AssertionType.Custom,
                    customAssertion: { type: 'dbt', entityUrn: 'u' },
                },
            } as Assertion),
        ).toBe(false);
    });

    it('hasAssertionDetails is true when only visible structured properties are present', () => {
        expect(
            hasAssertionDetails(assertionWithStructuredProperties([structuredPropertyEntry('owner_team', 'dq')])),
        ).toBe(true);
        expect(
            hasAssertionDetails(assertionWithStructuredProperties([structuredPropertyEntry('internal', 'x', true)])),
        ).toBe(false);
    });

    it('leaves hidden structured properties out of the rows', () => {
        const rows = getAssertionStructuredPropertyRows(
            assertionWithStructuredProperties([
                structuredPropertyEntry('owner_team', 'dq'),
                structuredPropertyEntry('internal', 'x', true),
            ]),
        );
        expect(rows.map((row) => row.qualifiedName)).toEqual(['owner_team']);
    });
});

describe('AssertionDetailsSection', () => {
    it('shows the structured property name and value', () => {
        render(
            <MockedProvider mocks={[]} addTypename={false}>
                <TestPageContainer>
                    <AssertionDetailsSection
                        assertion={assertionWithStructuredProperties([structuredPropertyEntry('owner_team', 'dq')])}
                    />
                </TestPageContainer>
            </MockedProvider>,
        );
        const item = screen.getByTestId('assertion-structured-property-owner_team');
        expect(item).toHaveTextContent('owner_team');
        expect(item).toHaveTextContent('dq');
    });
});
