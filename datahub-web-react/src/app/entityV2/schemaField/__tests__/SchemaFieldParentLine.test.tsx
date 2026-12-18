import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { MemoryRouter, Route } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';

import { PreviewType } from '@app/entityV2/Entity';
import { Preview } from '@app/entityV2/schemaField/preview/Preview';
import SchemaFieldParentLine from '@app/entityV2/schemaField/preview/SchemaFieldParentLine';
import CustomThemeProvider from '@src/CustomThemeProvider';
import { AppConfigContext, DEFAULT_APP_CONFIG } from '@src/appConfigContext';

import { EntityType } from '@types';

type NamedEntity = { name?: string | null; properties?: { name?: string | null } | null };

vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: () => ({
        getEntityUrl: (_type: string, urn: string) => `/dataset/${encodeURIComponent(urn)}`,
        getDisplayName: (_type: string, data: NamedEntity) => data?.properties?.name || data?.name || '',
        getIcon: () => null,
    }),
}));

// The card needs most of the app around it; what matters here is what the column preview hands it.
vi.mock('@app/previewV2/DefaultPreviewCard', () => ({
    default: ({ name, subtitle }: { name: string; subtitle?: React.ReactNode }) => (
        <div data-testid="card">
            {name}
            {subtitle}
        </div>
    ),
}));

const URN = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.sales.ord_hdr,PROD)';
const PARENT = { urn: URN, name: 'ord_hdr', properties: { name: 'ord_hdr', qualifiedName: 'ANALYTICS.SALES.ORD_HDR' } };
const RAW = '[version=2.0].[type=struct].[type=long].CUST_ID';
const COLUMNS_URL = `/dataset/${encodeURIComponent(URN)}/Columns?highlightedPath=${encodeURIComponent(RAW)}`;

function renderInApp(ui: React.ReactElement) {
    let location = '';
    render(
        <CustomThemeProvider>
            <MemoryRouter>
                {ui}
                <Route
                    path="*"
                    render={({ location: l }) => {
                        location = `${l.pathname}${l.search}`;
                        return null;
                    }}
                />
            </MemoryRouter>
        </CustomThemeProvider>,
    );
    return () => location;
}

function renderPreview(flagEnabled: boolean) {
    const config = {
        ...DEFAULT_APP_CONFIG,
        featureFlags: { ...DEFAULT_APP_CONFIG.featureFlags, showSchemaFieldParentInSearch: flagEnabled },
    };
    renderInApp(
        <AppConfigContext.Provider value={{ config, loaded: true, refreshContext: () => null }}>
            <Preview
                data={null}
                datasetUrn={URN}
                name="CUST_ID"
                fieldPath={RAW}
                previewType={PreviewType.SEARCH}
                parent={PARENT}
            />
        </AppConfigContext.Provider>,
    );
}

describe('SchemaFieldParentLine', () => {
    it("names the dataset and links both parts to the column on the dataset's Columns tab", () => {
        renderInApp(<SchemaFieldParentLine fieldPath="CUST_ID" rawFieldPath={RAW} parent={PARENT} />);
        expect(screen.getByTestId('entity-title-second-line').textContent).toBe(
            'of ord_hdr (ANALYTICS.SALES.ORD_HDR.CUST_ID)',
        );
        expect(screen.getByTestId('schema-field-parent-link').getAttribute('href')).toBe(COLUMNS_URL);
        expect(screen.getByTestId('schema-field-path-link').getAttribute('href')).toBe(COLUMNS_URL);
    });

    it('names a parent that is not a dataset without linking to a Columns tab it does not have', () => {
        const chart = {
            urn: 'urn:li:chart:(looker,sales_by_region)',
            type: EntityType.Chart,
            properties: { name: 'Sales by region' },
        };
        renderInApp(<SchemaFieldParentLine fieldPath="CUST_ID" parent={chart} />);
        expect(screen.getByTestId('entity-title-second-line').textContent).toContain('Sales by region');
        expect(screen.getByTestId('schema-field-parent-link').tagName).not.toBe('A');
        expect(screen.getByTestId('schema-field-path-link').tagName).not.toBe('A');
    });

    it('shows just the field path when the dataset is unknown', () => {
        renderInApp(<SchemaFieldParentLine fieldPath="CUST_ID" parent={null} />);
        expect(screen.getByTestId('entity-title-second-line').textContent).toBe('CUST_ID');
        expect(screen.queryByTestId('schema-field-parent-link')).toBeNull();
    });

    it('navigates without a nested anchor in the search bar row', () => {
        const location = renderInApp(
            <SchemaFieldParentLine fieldPath="CUST_ID" rawFieldPath={RAW} parent={PARENT} surface="autocomplete" />,
        );
        const spec = screen.getByTestId('schema-field-path-link');
        expect(spec.tagName).not.toBe('A');
        fireEvent.click(spec);
        expect(location()).toBe(COLUMNS_URL);
    });

    it('navigates on Enter in the search bar row', () => {
        const location = renderInApp(
            <SchemaFieldParentLine fieldPath="CUST_ID" rawFieldPath={RAW} parent={PARENT} surface="autocomplete" />,
        );
        fireEvent.keyDown(screen.getByTestId('schema-field-parent-link'), { key: 'Enter' });
        expect(location()).toBe(COLUMNS_URL);
    });

    it('links with the shown field path when the schema path is not given', () => {
        renderInApp(<SchemaFieldParentLine fieldPath="CUST_ID" parent={PARENT} />);
        expect(screen.getByTestId('schema-field-path-link').getAttribute('href')).toBe(
            `/dataset/${encodeURIComponent(URN)}/Columns?highlightedPath=CUST_ID`,
        );
    });

    it('keeps a click on the line from reaching the card around it', () => {
        const onCardClick = vi.fn();
        renderInApp(
            // eslint-disable-next-line jsx-a11y/click-events-have-key-events, jsx-a11y/no-static-element-interactions
            <div onClick={onCardClick}>
                <SchemaFieldParentLine fieldPath="CUST_ID" rawFieldPath={RAW} parent={PARENT} />
            </div>,
        );
        fireEvent.click(screen.getByTestId('schema-field-parent-link'));
        expect(onCardClick).not.toHaveBeenCalled();
    });
});

describe('schema field preview', () => {
    it('has no second line while the feature flag is off', () => {
        renderPreview(false);
        expect(screen.getByTestId('card').textContent).toBe('CUST_ID');
        expect(screen.queryByTestId('entity-title-second-line')).toBeNull();
    });

    it('names the dataset under the column when the feature flag is on', () => {
        renderPreview(true);
        expect(screen.getByTestId('entity-title-second-line').textContent).toBe(
            'of ord_hdr (ANALYTICS.SALES.ORD_HDR.CUST_ID)',
        );
    });
});
