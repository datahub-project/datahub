import { render } from '@testing-library/react';
import React from 'react';
import { describe, expect, it } from 'vitest';

import {
    getContentsSummary,
    getContentsSummaryText,
} from '@app/entityV2/shared/containers/profile/sidebar/Container/utils';
import { SHARED_COPY_SUBTYPE } from '@app/sharedV2/sharedCopy/sharedCopy.utils';
import CustomThemeProvider from '@src/CustomThemeProvider';
import { getTestEntityRegistry } from '@utils/test-utils/TestPageContainer';

import { EntityType, FacetMetadata } from '@types';

const entityRegistry = getTestEntityRegistry();

function renderSummary(summary: Parameters<typeof getContentsSummaryText>[0]) {
    return render(<CustomThemeProvider>{getContentsSummaryText(summary, entityRegistry)}</CustomThemeProvider>);
}

describe('Container getContentsSummaryText', () => {
    it('uses the singular entity name when count is 1', () => {
        const { container } = renderSummary({
            total: 1,
            types: [{ type: EntityType.Dataset, count: 1, isEntityType: true }],
        });

        expect(container.textContent).toBe('1 dataset');
    });

    it('uses the plural collection name when count is greater than 1', () => {
        const { container } = renderSummary({
            total: 5,
            types: [{ type: EntityType.Dataset, count: 5, isEntityType: true }],
        });

        expect(container.textContent).toBe('5 datasets');
    });

    it('renders sub-type labels verbatim, without singular/plural resolution', () => {
        const { container } = renderSummary({ total: 3, types: [{ type: 'Table', count: 3, isEntityType: false }] });

        expect(container.textContent).toBe('3 table');
    });
});

describe('Container getContentsSummary with shared copies', () => {
    // A shared copy carries both its real type and Shared Copy, so the subtype facet counts it twice.
    const FACETS: FacetMetadata[] = [
        {
            field: '_entityType',
            displayName: 'Type',
            aggregations: [{ value: EntityType.Dataset, count: 3 }],
        },
        {
            field: '_entityType␞typeNames',
            displayName: 'Type',
            aggregations: [
                { value: `${EntityType.Dataset}␞Table`, count: 3 },
                { value: `${EntityType.Dataset}␞${SHARED_COPY_SUBTYPE}`, count: 1 },
            ],
        },
    ];

    it('counts a shared copy once, under its real type', () => {
        const summary = getContentsSummary({ start: 0, count: 0, total: 3, searchResults: [], facets: FACETS });

        expect(summary.types.map(({ type, count }) => [type, count])).toEqual([['Table', 3]]);
    });
});
