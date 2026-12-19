import { Folder } from '@phosphor-icons/react/dist/csr/Folder';
import React from 'react';

import { IconStyleType } from '@app/entityV2/Entity';
import { FieldType, FilterField, FilterOperatorType } from '@app/searchV2/filters/types';
import {
    PlatformIcon,
    canCreateViewFromFilters,
    combineAggregations,
    convertToSelectedFilterPredictes,
    deduplicateAggregations,
    filterEmptyAggregations,
    filterOptionsWithSearch,
    getDynamicFilterField,
    getFilterDisplayName,
    getFilterEntity,
    getFilterIconAndLabel,
    getFilterOptions,
    getNewFilters,
    getNumActiveFiltersForFilter,
    getNumActiveFiltersForGroupOfFilters,
    getStructuredPropFilterDisplayName,
    isAnyOptionSelected,
    isFilterOptionSelected,
    useFilterDisplayName,
} from '@app/searchV2/filters/utils';
import { ENTITY_SUB_TYPE_FILTER_NAME, STRUCTURED_PROPERTIES_FILTER_NAME } from '@app/searchV2/utils/constants';
import { dataPlatform, dataPlatformInstance, dataset1, glossaryTerm1, user1 } from '@src/Mocks';
import {
    DATE_TYPE_URN,
    NUMBER_TYPE_URN,
    RICH_TEXT_TYPE_URN,
    STRING_TYPE_URN,
    URN_TYPE_URN,
} from '@src/app/sharedV2/constants';
import { getTestEntityRegistry } from '@utils/test-utils/TestPageContainer';
import { renderHook } from '@utils/test-utils/renderHook';

import { AggregationMetadata, CustomFabricType, EntityType, FilterOperator } from '@types';

describe('filter utils - getNewFilters', () => {
    it('should get the correct list of filters when adding filters where the filter field did not already exist', () => {
        const activeFilters = [{ field: 'entity', values: ['test'] }];
        const selectedFilterValues = ['one', 'two'];
        const newFilters = getNewFilters('platform', activeFilters, selectedFilterValues);
        expect(newFilters).toMatchObject([
            { field: 'entity', values: ['test'] },
            { field: 'platform', values: ['one', 'two'] },
        ]);
    });

    it('should get the correct list of filters when adding filters where the filter field does already exist', () => {
        const activeFilters = [{ field: 'entity', values: ['test'] }];
        const selectedFilterValues = ['one', 'two'];
        const newFilters = getNewFilters('entity', activeFilters, selectedFilterValues);
        expect(newFilters).toMatchObject([{ field: 'entity', values: ['one', 'two'] }]);
    });

    it('should get the correct list of filters when adding filters where the filter field does already exist with other filters', () => {
        const activeFilters = [
            { field: 'entity', values: ['test'] },
            { field: 'platform', values: ['one'] },
        ];
        const selectedFilterValues = ['one', 'two'];
        const newFilters = getNewFilters('platform', activeFilters, selectedFilterValues);
        expect(newFilters).toMatchObject([
            { field: 'entity', values: ['test'] },
            { field: 'platform', values: ['one', 'two'] },
        ]);
    });

    it('should get the correct list of filters when removing filters all of the filters for a filter type', () => {
        const activeFilters = [
            { field: 'entity', values: ['test'] },
            { field: 'platform', values: ['one'] },
        ];
        const selectedFilterValues = [];
        const newFilters = getNewFilters('platform', activeFilters, selectedFilterValues);
        expect(newFilters).toMatchObject([{ field: 'entity', values: ['test'] }]);
    });

    it('should get the correct list of filters when removing filters one of multiple of the filters for a filter type', () => {
        const activeFilters = [
            { field: 'entity', values: ['test'] },
            { field: 'platform', values: ['one', 'two'] },
        ];
        const selectedFilterValues = ['two'];
        const newFilters = getNewFilters('platform', activeFilters, selectedFilterValues);
        expect(newFilters).toMatchObject([
            { field: 'entity', values: ['test'] },
            { field: 'platform', values: ['two'] },
        ]);
    });

    it('should default domains filters to DescendantsIncl (Within)', () => {
        const newFilters = getNewFilters('domains', [], ['urn:li:domain:marketing']);
        expect(newFilters).toMatchObject([
            {
                field: 'domains',
                values: ['urn:li:domain:marketing'],
                condition: 'DESCENDANTS_INCL',
            },
        ]);
    });

    it('should default container filters to DescendantsIncl (Within)', () => {
        const newFilters = getNewFilters('container', [], ['urn:li:container:abc']);
        expect(newFilters).toMatchObject([
            {
                field: 'container',
                values: ['urn:li:container:abc'],
                condition: 'DESCENDANTS_INCL',
            },
        ]);
    });

    it('should default parentDocument filters to DescendantsIncl (Within)', () => {
        const newFilters = getNewFilters('parentDocument', [], ['urn:li:document:parent']);
        expect(newFilters).toMatchObject([
            {
                field: 'parentDocument',
                values: ['urn:li:document:parent'],
                condition: 'DESCENDANTS_INCL',
            },
        ]);
    });
});

describe('filter utils - isFilterOptionSelected', () => {
    const selectedFilterOptions = [
        { value: 'one', field: 'test' },
        { value: 'two', field: 'test' },
        { value: 'DATASETS', field: 'test' },
    ];
    it('should return true if the given filter value exists in the list', () => {
        expect(isFilterOptionSelected(selectedFilterOptions, 'two')).toBe(true);
    });

    it('should return false if the given filter value does not exist in the list', () => {
        expect(isFilterOptionSelected(selectedFilterOptions, 'testing123')).toBe(false);
    });

    it('should return false if the given filter value does not exist in the list, even if values are similar', () => {
        expect(isFilterOptionSelected(selectedFilterOptions, 'tw')).toBe(false);
    });

    it('should return true if a parent filter is selected', () => {
        expect(isFilterOptionSelected(selectedFilterOptions, 'DATASETS␞view')).toBe(true);
    });
});

describe('filter utils - isAnyOptionSelected', () => {
    const selectedFilterOptions = [
        { value: 'one', field: 'test' },
        { value: 'two', field: 'test' },
        { value: 'DATASETS', field: 'test' },
    ];
    it('should return true if any of the given filter values exists in the selected values list', () => {
        expect(isAnyOptionSelected(selectedFilterOptions, ['two', 'four'])).toBe(true);
    });

    it('should return false if none of the given filter values exists in the selected values list', () => {
        expect(isAnyOptionSelected(selectedFilterOptions, ['three', 'four'])).toBe(false);
    });
});

describe('filter utils - getFilterIconAndLabel', () => {
    const mockEntityRegistry = getTestEntityRegistry();

    it('should get the correct icon and label for entity filters', () => {
        const { icon, label } = getFilterIconAndLabel('entity', EntityType.Dataset, mockEntityRegistry, dataset1);

        expect(icon).toMatchObject(mockEntityRegistry.getIcon(EntityType.Dataset, 12, IconStyleType.ACCENT));
        expect(label).toBe(mockEntityRegistry.getCollectionName(EntityType.Dataset));
    });

    it('should get the correct icon and label for platform filters', () => {
        const { icon, label } = getFilterIconAndLabel('platform', dataPlatform.urn, mockEntityRegistry, dataPlatform);

        expect(icon).toMatchObject(<PlatformIcon src={dataPlatform.properties.logoUrl} />);
        expect(label).toBe(mockEntityRegistry.getDisplayName(EntityType.DataPlatform, dataPlatform));
    });

    it('should get the correct icon and label for filters with associated entity', () => {
        const { icon, label } = getFilterIconAndLabel('domains', glossaryTerm1.urn, mockEntityRegistry, glossaryTerm1);

        expect(icon).toMatchObject(mockEntityRegistry.getIcon(EntityType.GlossaryTerm, 12, IconStyleType.ACCENT));
        expect(label).toBe(mockEntityRegistry.getDisplayName(EntityType.GlossaryTerm, glossaryTerm1));
    });

    it('should get the correct icon and label for filters with associated data platform instance entity', () => {
        const { icon, label } = getFilterIconAndLabel(
            'domains',
            glossaryTerm1.urn,
            mockEntityRegistry,
            dataPlatformInstance,
        );

        expect(icon).toMatchObject(<PlatformIcon src={dataPlatformInstance.platform.properties.logoUrl} />);
        expect(label).toBe(dataPlatformInstance.instanceId);
    });

    it('should get the correct icon and label for filters with no associated entity', () => {
        const { icon, label } = getFilterIconAndLabel('origin', 'PROD', mockEntityRegistry, null);

        expect(icon).toBe(null);
        expect(label).toBe('PROD');
    });

    it('should get the correct icon and label for browse v2 filters', () => {
        const { icon, label } = getFilterIconAndLabel(
            'browsePathV2',
            '␟long-tail-companions␟view',
            mockEntityRegistry,
            null,
        );

        expect(icon).toMatchObject(<Folder size={undefined} weight="fill" />);
        expect(label).toBe('view');
    });

    it('should override the filter label if we provide an override', () => {
        const { icon, label } = getFilterIconAndLabel(
            'browsePathV2',
            '␟long-tail-companions␟view',
            mockEntityRegistry,
            null,
            12,
            'TESTING',
        );

        expect(icon).toMatchObject(<Folder size={12} weight="fill" />);
        expect(label).toBe('TESTING');
    });

    it('labels a custom environment with its display name, falling back to its id', () => {
        const environment: CustomFabricType = {
            urn: 'urn:li:customFabricType:PERF',
            type: EntityType.CustomFabricType,
            id: 'PERF',
            properties: { displayName: 'Performance' },
        };

        const withoutDisplayName: CustomFabricType = { ...environment, properties: null };

        expect(getFilterIconAndLabel('origin', 'PERF', mockEntityRegistry, environment).label).toBe('Performance');
        expect(getFilterIconAndLabel('origin', 'PERF', mockEntityRegistry, withoutDisplayName).label).toBe('PERF');
        expect(getFilterIconAndLabel('origin', 'PROD', mockEntityRegistry, null).label).toBe('PROD');
    });
});

describe('filter utils - getFilterEntity', () => {
    const availableFilters = [
        {
            field: 'owners',
            aggregations: [{ value: 'chris', count: 15 }],
        },
        {
            field: 'platform',
            aggregations: [
                { value: 'snowflake', count: 12 },
                { value: 'dbt', count: 4, entity: dataPlatform },
            ],
        },
    ];

    it('should find and return the filter entity given a filter field and value and availableFilters', () => {
        expect(getFilterEntity('platform', 'dbt', availableFilters)).toMatchObject(dataPlatform);
    });

    it('should return null if the given filter has no associated entity in availableFilters', () => {
        expect(getFilterEntity('platform', 'nonExistent', availableFilters)).toBe(null);
    });
});

describe('filter utils - getNumActiveFiltersForFilter', () => {
    const activeFilters = [
        { field: 'owners', values: ['chris', 'john'] },
        { field: 'platform', values: ['dbt'] },
    ];

    it('should get the number of active filters for a given filter group when there are active filters', () => {
        const filter = {
            field: 'owners',
            aggregations: [
                { value: 'chris', count: 15 },
                { value: 'john', count: 11 },
            ],
        };

        expect(getNumActiveFiltersForFilter(activeFilters, filter)).toBe(2);
    });

    it('should get the number of active filters for a given filter group when there are no active filters', () => {
        const filter = {
            field: 'tags',
            aggregations: [{ value: 'tag', count: 15 }],
        };

        expect(getNumActiveFiltersForFilter(activeFilters, filter)).toBe(0);
    });
});

describe('filter utils - getNumActiveFiltersForGroupOfFilters', () => {
    const activeFilters = [
        { field: 'owners', values: ['chris', 'john'] },
        { field: 'platform', values: ['dbt'] },
    ];

    it('should get the number of active filters for a given filter group when there are active filters', () => {
        const filters = [
            {
                field: 'owners',
                aggregations: [
                    { value: 'chris', count: 15 },
                    { value: 'john', count: 11 },
                ],
            },
            {
                field: 'tags',
                aggregations: [{ value: 'tag1', count: 15 }],
            },
        ];

        expect(getNumActiveFiltersForGroupOfFilters(activeFilters, filters)).toBe(2);
    });

    it('should get the number of active filters for a given filter group when there are no active filters', () => {
        const filters = [
            {
                field: 'tags',
                aggregations: [{ value: 'tag', count: 15 }],
            },
            {
                field: 'origin',
                aggregations: [
                    { value: 'prod', count: 15 },
                    { value: 'dev', count: 15 },
                ],
            },
        ];

        expect(getNumActiveFiltersForGroupOfFilters(activeFilters, filters)).toBe(0);
    });
});

describe('filter utils - combineAggregations', () => {
    const originalAggs = [
        { value: 'aditya', count: 10 },
        { value: 'maggie', count: 5 },
        { value: 'brittanie', count: 500 },
    ];

    it('should combine aggregations given some original aggregations, a list of new facets, and a filter field', () => {
        const newFacets = [
            {
                field: 'platform',
                aggregations: [{ value: 'dbt', count: 15 }],
            },
            {
                field: 'owners',
                aggregations: [
                    { value: 'chris', count: 15 },
                    { value: 'john', count: 20 },
                ],
            },
        ];

        const combinedAggregations = combineAggregations('owners', originalAggs, newFacets);

        expect(combinedAggregations).toMatchObject([
            { value: 'aditya', count: 10 },
            { value: 'maggie', count: 5 },
            { value: 'brittanie', count: 500 },
            { value: 'chris', count: 15 },
            { value: 'john', count: 20 },
        ]);
    });

    it('should return the original aggs when newFacets are not provided', () => {
        const combinedAggregations = combineAggregations('owners', originalAggs);

        expect(combinedAggregations).toMatchObject([
            { value: 'aditya', count: 10 },
            { value: 'maggie', count: 5 },
            { value: 'brittanie', count: 500 },
        ]);
    });
});

describe('filter utils - filterEmptyAggregations', () => {
    const originalAggs = [
        { value: 'aditya', count: 10 },
        { value: 'maggie', count: 5 },
        { value: 'brittanie', count: 0 },
        { value: 'john', count: 0 },
    ];

    it('should filter out empty aggregations unless they are in activeFilters', () => {
        const activeFilters = [
            { field: 'owners', values: ['chris', 'john'] },
            { field: 'platform', values: ['dbt'] },
        ];

        const filteredAggregations = filterEmptyAggregations(originalAggs, activeFilters);

        expect(filteredAggregations).toMatchObject([
            { value: 'aditya', count: 10 },
            { value: 'maggie', count: 5 },
            { value: 'john', count: 0 },
        ]);
    });
});

describe('deduplicateAggregations() deduplicateAggregations method', () => {
    // Happy Path Tests
    describe('Happy Paths', () => {
        it('should return an empty array when both baseAggs and secondaryAggs are empty', () => {
            const baseAggs: AggregationMetadata[] = [];
            const secondaryAggs: AggregationMetadata[] = [];
            const result = deduplicateAggregations(baseAggs, secondaryAggs);
            expect(result).toEqual([]);
        });

        it('should return secondaryAggs when baseAggs is empty', () => {
            const baseAggs: AggregationMetadata[] = [];
            const secondaryAggs: AggregationMetadata[] = [
                { count: 0, value: 'value1' },
                { count: 0, value: 'value2' },
            ];
            const result = deduplicateAggregations(baseAggs, secondaryAggs);
            expect(result).toEqual(secondaryAggs);
        });

        it('should return an empty array when all secondaryAggs are in baseAggs', () => {
            const baseAggs: AggregationMetadata[] = [
                { count: 0, value: 'value1' },
                { count: 0, value: 'value2' },
            ];
            const secondaryAggs: AggregationMetadata[] = [
                { count: 1, value: 'value1' },
                { count: 2, value: 'value2' },
            ];
            const result = deduplicateAggregations(baseAggs, secondaryAggs);
            expect(result).toEqual([]);
        });

        it('should return only the unique secondaryAggs not present in baseAggs', () => {
            const baseAggs: AggregationMetadata[] = [{ count: 0, value: 'value1' }];
            const secondaryAggs: AggregationMetadata[] = [
                { count: 0, value: 'value1' },
                { count: 2, value: 'value2' },
            ];
            const result = deduplicateAggregations(baseAggs, secondaryAggs);
            expect(result).toEqual([{ count: 2, value: 'value2' }]);
        });
    });

    // Edge Case Tests
    describe('Edge Cases', () => {
        it('should handle case sensitivity correctly', () => {
            const baseAggs: AggregationMetadata[] = [{ count: 0, value: 'Value1' }];
            const secondaryAggs: AggregationMetadata[] = [
                { count: 0, value: 'value1' },
                { count: 0, value: 'Value2' },
            ];
            const result = deduplicateAggregations(baseAggs, secondaryAggs);
            expect(result).toEqual([
                { count: 0, value: 'value1' },
                { count: 0, value: 'Value2' },
            ]);
        });

        it('should handle large arrays efficiently', () => {
            const baseAggs: AggregationMetadata[] = Array.from({ length: 1000 }, (_, i) => ({
                count: 0,
                value: `value${i}`,
            }));
            const secondaryAggs: AggregationMetadata[] = Array.from({ length: 2000 }, (_, i) => ({
                count: 0,
                value: `value${i}`,
            }));
            const result = deduplicateAggregations(baseAggs, secondaryAggs);
            expect(result.length).toBe(1000);
            expect(result[0]).toEqual({ count: 0, value: 'value1000' });
        });
    });
});

describe('filter utils - getFilterOptions', () => {
    const originalAggs = [
        { value: 'aditya', count: 10 },
        { value: 'maggie', count: 5 },
        { value: 'brittanie', count: 0 },
        { value: 'john', count: 0 },
    ];
    const selectedFilterOptions = [
        { value: 'aditya', field: 'owners' },
        { value: 'chris', field: 'owners' },
    ];

    it('should convert aggregations into filterOptions while adding missing filterOptions to the beginning', () => {
        const filterOptions = getFilterOptions('glossaryTerms', originalAggs, selectedFilterOptions);

        expect(filterOptions).toMatchObject([
            { value: 'chris' },
            { value: 'aditya', count: 10 },
            { value: 'maggie', count: 5 },
            { value: 'brittanie', count: 0 },
            { value: 'john', count: 0 },
        ]);
    });

    it('should add auto complete results to the returned list', () => {
        const autoCompleteResults = {
            autoCompleteForMultiple: { suggestions: [{ type: EntityType.CorpUser, entities: [user1] }] },
        };
        const filterOptions = getFilterOptions(
            'owners',
            originalAggs,
            selectedFilterOptions,
            autoCompleteResults as any,
        );

        expect(filterOptions).toMatchObject([
            { value: 'chris', field: 'owners' },
            { value: 'aditya', count: 10, field: 'owners' },
            { value: 'maggie', count: 5, field: 'owners' },
            { value: 'brittanie', count: 0, field: 'owners' },
            { value: 'john', count: 0, field: 'owners' },
            { value: user1.urn, entity: user1, field: 'owners' },
        ]);
    });
});

describe('filter utils - filterOptionsWithSearch', () => {
    it('should return true if the name includes the search query', () => {
        expect(filterOptionsWithSearch('test', 'testing123')).toBe(true);
    });

    it('should return false if the name includes the search query', () => {
        expect(filterOptionsWithSearch('test', 'hello')).toBe(false);
    });

    it('should return true if there is no search query', () => {
        expect(filterOptionsWithSearch('', 'hello')).toBe(true);
    });

    it('should ignore underscores and spaces', () => {
        expect(filterOptionsWithSearch('dataproduct', 'DATA_PRODUCT')).toBe(true);
        expect(filterOptionsWithSearch('data product', 'DATA_PRODUCT')).toBe(true);
    });
});

describe('filter utils - canCreateViewFromFilters', () => {
    it('should return false if there is mixing of entity type and subtypes in the nested subtypes filter', () => {
        const activeFilters = [
            { field: 'platform', values: ['one', 'two'] },
            { field: ENTITY_SUB_TYPE_FILTER_NAME, values: ['DATASETS', 'CONTAINERS␞schema'] },
        ];
        expect(canCreateViewFromFilters(activeFilters)).toBe(false);
    });

    it('should return true if there is no mixing of entity type and subtypes in the nested subtypes filter', () => {
        const activeFilters = [
            { field: 'platform', values: ['one', 'two'] },
            { field: ENTITY_SUB_TYPE_FILTER_NAME, values: ['DATASETS', 'CONTAINERS'] },
        ];
        expect(canCreateViewFromFilters(activeFilters)).toBe(true);
    });
});

describe('filter utils - getStructuredPropFilterDisplayName', () => {
    it('should return undefined if the field is not a structured property filter', () => {
        expect(getStructuredPropFilterDisplayName('test', 'test')).toBe(undefined);
    });

    it('should return undefined if the value is an entity since those are handled separately', () => {
        expect(getStructuredPropFilterDisplayName('structuredProperties.steward', 'urn:li:corpuser:admin')).toBe(
            undefined,
        );
    });

    it('should return a formatted date if the structured property has type date', () => {
        const structuredProperty = { definition: { valueType: { urn: DATE_TYPE_URN } } } as any;
        expect(
            getStructuredPropFilterDisplayName(
                'structuredProperties.deprecationDate',
                '1727740800000',
                structuredProperty,
            ),
        ).toBe('10/01/2024');
    });

    it('should return a properly formatted number when entity has NUMBER valueType', () => {
        const entity = { definition: { valueType: { urn: NUMBER_TYPE_URN } } } as any;
        expect(getStructuredPropFilterDisplayName('structuredProperties.retentionTime', '90.0', entity)).toBe('90');
    });

    it('should return the raw string when no entity is provided (avoids parseFloat corrupting UUIDs)', () => {
        // Without entity type info we cannot safely call parseFloat — a value like "02d22a5f-..."
        // would be silently truncated to "2". Fall through to raw rendering instead.
        expect(getStructuredPropFilterDisplayName('structuredProperties.retentionTime', '90.0')).toBe('90.0');
    });

    it('should strip rich text formatting to be displayed', () => {
        expect(
            getStructuredPropFilterDisplayName(
                'structuredProperties.retentionTime',
                '`test` _value_ for a [rich](www.google.com) text **situation** right here!',
            ),
        ).toBe('test value for a rich text situation right here!');
    });
});

describe('filter utils - getFilterDisplayName', () => {
    it('should return the displayName for an option if it exists', () => {
        const option = { value: 'testValue', displayName: 'test name' };
        const field: FilterField = { type: FieldType.ENUM, field: 'test', displayName: 'test' };
        expect(getFilterDisplayName(option, field)).toBe('test name');
    });

    it('should return undefined if no display name and field is not a structured property filter', () => {
        const option = { value: 'testValue' };
        const field: FilterField = { type: FieldType.ENUM, field: 'structuredProperties.test', displayName: 'test' };
        expect(getFilterDisplayName(option, field)).toBe('testValue');
    });

    it('should return the structured property value properly if this is a structured property filter (structured prop value is tested above)', () => {
        const option = { value: 'testValue' };
        const field: FilterField = { type: FieldType.ENUM, field: 'test', displayName: 'test' };
        expect(getFilterDisplayName(option, field)).toBe(undefined);
    });
});

describe('filter utils - getStructuredPropFilterDisplayName NUMBER type', () => {
    it('should format a number value correctly when entity has NUMBER valueType', () => {
        const entity = { definition: { valueType: { urn: NUMBER_TYPE_URN } } } as any;
        expect(getStructuredPropFilterDisplayName('structuredProperties.count', '42.0', entity)).toBe('42');
        expect(getStructuredPropFilterDisplayName('structuredProperties.count', '1000.0', entity)).toBe('1000');
    });

    it('should NOT corrupt a UUID-shaped value when no entity/type info is provided', () => {
        // parseFloat('550e8400-e29b-41d4-a716-446655440000') === Infinity before the fix
        const result = getStructuredPropFilterDisplayName(
            'structuredProperties.uuidProp',
            '550e8400-e29b-41d4-a716-446655440000',
        );
        expect(result).toBe('550e8400-e29b-41d4-a716-446655440000');
    });

    it('should NOT corrupt a UUID-shaped value even when entity has STRING valueType', () => {
        const entity = { definition: { valueType: { urn: STRING_TYPE_URN } } } as any;
        const result = getStructuredPropFilterDisplayName(
            'structuredProperties.uuidProp',
            '550e8400-e29b-41d4-a716-446655440000',
            entity,
        );
        expect(result).toBe('550e8400-e29b-41d4-a716-446655440000');
    });

    it('should return undefined for URN values regardless of entity type', () => {
        const entity = { definition: { valueType: { urn: URN_TYPE_URN } } } as any;
        expect(
            getStructuredPropFilterDisplayName('structuredProperties.steward', 'urn:li:corpuser:admin', entity),
        ).toBe(undefined);
    });
});

describe('filter utils - getNewFilters with availableFilters (TEXT condition)', () => {
    const makeStringPropFilter = (hasAllowedValues: boolean) => ({
        field: `${STRUCTURED_PROPERTIES_FILTER_NAME}.uuidProp`,
        aggregations: [],
        entity: {
            __typename: 'StructuredPropertyEntity',
            definition: {
                valueType: { urn: STRING_TYPE_URN },
                allowedValues: hasAllowedValues ? [{ value: { __typename: 'StringValue', stringValue: 'a' } }] : [],
            },
        } as any,
    });

    it('should set condition=CONTAIN for a free-form STRING structured property', () => {
        const availableFilters = [makeStringPropFilter(false)];
        const result = getNewFilters(
            `${STRUCTURED_PROPERTIES_FILTER_NAME}.uuidProp`,
            [],
            ['550e8400-e29b-41d4-a716-446655440000'],
            availableFilters,
        );
        expect(result[0].condition).toBe(FilterOperator.Contain);
    });

    it('should NOT set condition=CONTAIN for a STRING structured property with allowedValues (ENUM)', () => {
        const availableFilters = [makeStringPropFilter(true)];
        const result = getNewFilters(
            `${STRUCTURED_PROPERTIES_FILTER_NAME}.uuidProp`,
            [],
            ['someValue'],
            availableFilters,
        );
        expect(result[0].condition).toBeUndefined();
    });

    it('should set condition=CONTAIN for a free-form RICH_TEXT structured property', () => {
        const richTextFilter = {
            field: `${STRUCTURED_PROPERTIES_FILTER_NAME}.notes`,
            aggregations: [],
            entity: {
                __typename: 'StructuredPropertyEntity',
                definition: {
                    valueType: { urn: RICH_TEXT_TYPE_URN },
                    allowedValues: [],
                },
            } as any,
        };
        const result = getNewFilters(
            `${STRUCTURED_PROPERTIES_FILTER_NAME}.notes`,
            [],
            ['hello world'],
            [richTextFilter],
        );
        expect(result[0].condition).toBe(FilterOperator.Contain);
    });

    it('should NOT set condition for a NUMBER structured property', () => {
        const numberFilter = {
            field: `${STRUCTURED_PROPERTIES_FILTER_NAME}.count`,
            aggregations: [],
            entity: {
                __typename: 'StructuredPropertyEntity',
                definition: { valueType: { urn: NUMBER_TYPE_URN }, allowedValues: [] },
            } as any,
        };
        const result = getNewFilters(`${STRUCTURED_PROPERTIES_FILTER_NAME}.count`, [], ['42'], [numberFilter]);
        expect(result[0].condition).toBeUndefined();
    });

    it('should default to no condition when availableFilters is omitted', () => {
        const result = getNewFilters('platform', [], ['snowflake']);
        expect(result[0].condition).toBeUndefined();
    });
});

describe('filter utils - convertToSelectedFilterPredictes operator for free-form TEXT fields', () => {
    const field = `${STRUCTURED_PROPERTIES_FILTER_NAME}.businessName`;
    const availableFilters = [
        {
            field,
            aggregations: [],
            entity: {
                __typename: 'StructuredPropertyEntity',
                definition: { valueType: { urn: STRING_TYPE_URN }, allowedValues: [] },
            } as any,
        },
    ];
    const toPredicate = (condition?: FilterOperator, negated?: boolean) =>
        convertToSelectedFilterPredictes(
            [{ field, condition, negated, values: ['Customer Orders'] }],
            availableFilters,
        )[0];

    it('keeps an explicit EQUAL condition instead of falling back to CONTAINS', () => {
        const predicate = toPredicate(FilterOperator.Equal, false);
        expect(predicate.field.type).toBe(FieldType.TEXT);
        expect(predicate.operator).toBe(FilterOperatorType.EQUALS);
    });

    it('keeps an explicit CONTAIN condition', () => {
        expect(toPredicate(FilterOperator.Contain, false).operator).toBe(FilterOperatorType.CONTAINS);
    });

    it('defaults to CONTAINS when no condition is set', () => {
        expect(toPredicate(undefined).operator).toBe(FilterOperatorType.CONTAINS);
    });

    it('defaults a field that is not free-form text to EQUALS when no condition is set', () => {
        const predicate = convertToSelectedFilterPredictes([{ field: 'platform', values: ['one'] }], [])[0];
        expect(predicate.field.type).not.toBe(FieldType.TEXT);
        expect(predicate.operator).toBe(FilterOperatorType.EQUALS);
    });
});

describe('filter utils - getDynamicFilterField structured-property type routing', () => {
    const makeSpFacet = (
        fieldSuffix: string,
        valueTypeUrn: string,
        allowedValues: any[] = [],
        typeQualifier?: any,
    ) => ({
        field: `${STRUCTURED_PROPERTIES_FILTER_NAME}.${fieldSuffix}`,
        aggregations: [],
        entity: {
            __typename: 'StructuredPropertyEntity',
            definition: {
                valueType: { urn: valueTypeUrn },
                allowedValues,
                ...(typeQualifier ? { typeQualifier } : {}),
            },
        } as any,
    });

    it('returns FieldType.TEXT for a free-form STRING structured property', () => {
        const field = `${STRUCTURED_PROPERTIES_FILTER_NAME}.uuidProp`;
        const result = getDynamicFilterField(field, [makeSpFacet('uuidProp', STRING_TYPE_URN)]);
        expect(result.type).toBe(FieldType.TEXT);
    });

    it('returns FieldType.TEXT for a free-form RICH_TEXT structured property', () => {
        const field = `${STRUCTURED_PROPERTIES_FILTER_NAME}.notes`;
        const result = getDynamicFilterField(field, [makeSpFacet('notes', RICH_TEXT_TYPE_URN)]);
        expect(result.type).toBe(FieldType.TEXT);
    });

    it('returns FieldType.ENUM for a STRING structured property with allowedValues', () => {
        const field = `${STRUCTURED_PROPERTIES_FILTER_NAME}.status`;
        const result = getDynamicFilterField(field, [
            makeSpFacet('status', STRING_TYPE_URN, [{ value: { __typename: 'StringValue', stringValue: 'open' } }]),
        ]);
        expect(result.type).toBe(FieldType.ENUM);
    });

    it('returns FieldType.ENTITY for a URN structured property', () => {
        const field = `${STRUCTURED_PROPERTIES_FILTER_NAME}.steward`;
        const result = getDynamicFilterField(field, [makeSpFacet('steward', URN_TYPE_URN)]);
        expect(result.type).toBe(FieldType.ENTITY);
    });

    it('uses typeQualifier.allowedTypes for URN structured property entityTypes', () => {
        const field = `${STRUCTURED_PROPERTIES_FILTER_NAME}.steward`;
        const result = getDynamicFilterField(field, [
            makeSpFacet('steward', URN_TYPE_URN, [], {
                allowedTypes: [{ type: EntityType.CorpUser }, { type: EntityType.CorpGroup }],
            }),
        ]);
        expect(result.type).toBe(FieldType.ENTITY);
        expect(result.type === FieldType.ENTITY && result.entityTypes).toEqual([
            EntityType.CorpUser,
            EntityType.CorpGroup,
        ]);
    });
});

describe('filter utils - localized filter labels', () => {
    const facet = (field: string, displayName: string) => ({ field, displayName, aggregations: [] }) as any;

    it('prefers the localized label over the backend displayName when building a filter field', () => {
        expect(getDynamicFilterField('applications', [facet('applications', 'Backend Override')]).displayName).toBe(
            'Application',
        );
    });

    it('falls back to the backend displayName for a field with no localized label', () => {
        expect(getDynamicFilterField('someCustomField', [facet('someCustomField', 'Custom Label')]).displayName).toBe(
            'Custom Label',
        );
    });

    it('localizes a raw facet passed straight to useFilterDisplayName', () => {
        const { result } = renderHook(() => useFilterDisplayName(facet('topUsersLast30Days', 'Backend Override')));
        expect(result.current).toBe('Top users last 30 days');
    });

    it('keeps the backend displayName for a raw facet with no localized label', () => {
        const { result } = renderHook(() => useFilterDisplayName(facet('someCustomField', 'Custom Label')));
        expect(result.current).toBe('Custom Label');
    });
});
