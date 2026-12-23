import { render } from '@testing-library/react';
import React from 'react';
import { describe, expect, it } from 'vitest';

import {
    getDirectUpstreamSummary,
    getRelatedEntitySummary,
} from '@app/entityV2/shared/containers/profile/sidebar/Lineage/utils';
import { SHARED_COPY_SUBTYPE } from '@app/sharedV2/sharedCopy/sharedCopy.utils';
import { getTestEntityRegistry } from '@utils/test-utils/TestPageContainer';

import { EntityType, FacetMetadata } from '@types';

const entityRegistry = getTestEntityRegistry();

describe('Lineage getRelatedEntitySummary', () => {
    it('uses the singular entity name when count is 1', () => {
        const { container } = render(
            <>
                {getRelatedEntitySummary(
                    { total: 1, types: [{ type: EntityType.Dataset, count: 1, isEntityType: true }] },
                    entityRegistry,
                )}
            </>,
        );

        expect(container.textContent).toBe('1 dataset');
    });

    it('uses the plural collection name when count is greater than 1', () => {
        const { container } = render(
            <>
                {getRelatedEntitySummary(
                    { total: 5, types: [{ type: EntityType.Dataset, count: 5, isEntityType: true }] },
                    entityRegistry,
                )}
            </>,
        );

        expect(container.textContent).toBe('5 datasets');
    });

    it('renders sub-type labels verbatim, without singular/plural resolution', () => {
        const { container } = render(
            <>
                {getRelatedEntitySummary(
                    { total: 3, types: [{ type: 'Table', count: 3, isEntityType: false }] },
                    entityRegistry,
                )}
            </>,
        );

        expect(container.textContent).toBe('3 table');
    });
});

describe('Lineage getDirectUpstreamSummary with shared copies', () => {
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
        const summary = getDirectUpstreamSummary({ start: 0, count: 0, total: 3, searchResults: [], facets: FACETS });

        expect(summary.types.map(({ type, count }) => [type, count])).toEqual([['Table', 3]]);
    });
});
