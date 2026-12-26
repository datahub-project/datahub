import { beforeEach, describe, expect, it, vi } from 'vitest';

import { FieldType, FilterField, FilterOperatorType, FilterValueOption } from '@app/searchV2/filters/types';
import {
    deduplicateOptions,
    getDefaultFieldOperatorType,
    getEntityTypeFilterValueDisplayName,
    mapFilterCountsToZero,
    mergeFilterOptionsInAllowedValuesOrder,
    useFilterOptionsBySearchQuery,
    useLoadAggregationOptions,
} from '@app/searchV2/filters/value/utils';
import useSearchTemplateOverride from '@app/searchV2/useSearchTemplateOverride';
import { FILTER_DELIMITER } from '@app/searchV2/utils/constants';
import useGetSearchQueryInputs from '@src/app/search/useGetSearchQueryInputs';
import { renderHook } from '@utils/test-utils/renderHook';

import { useAggregateAcrossEntitiesQuery } from '@graphql/search.generated';
import { AllowedValue, Entity, EntityType } from '@types';

// Mock the GraphQL queries
vi.mock('@graphql/search.generated', async (importOriginal) => {
    const actual = (await importOriginal()) as any;
    return {
        ...actual,
        useAggregateAcrossEntitiesQuery: vi.fn(),
        useGetAutoCompleteMultipleResultsQuery: vi.fn(),
        useGetSearchResultsForMultipleQuery: vi.fn(),
    };
});

// Mock the search query inputs hook
vi.mock('@src/app/search/useGetSearchQueryInputs', () => ({
    default: vi.fn(),
}));

vi.mock('@app/searchV2/useSearchTemplateOverride', () => ({
    default: vi.fn(() => ({ searchTemplate: undefined, searchTemplateReady: true })),
}));

// Mock the entity registry hook
vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: vi.fn(() => ({
        getDisplayName: vi.fn((type: EntityType, entity: any) => entity?.name || 'Test Entity'),
        getCollectionName: vi.fn((type: string) => `${type.toLowerCase()}s`),
    })),
}));

describe('deduplicateOptions', () => {
    it('should remove options from moreOptions that have the same value as baseOptions', () => {
        const baseOptions: FilterValueOption[] = [
            { value: 'option1', displayName: 'Option 1' },
            { value: 'option2', displayName: 'Option 2' },
        ];

        const moreOptions: FilterValueOption[] = [
            { value: 'option2', displayName: 'Option 2 Duplicate' },
            { value: 'option3', displayName: 'Option 3' },
            { value: 'option4', displayName: 'Option 4' },
        ];

        const result = deduplicateOptions(baseOptions, moreOptions);

        expect(result).toHaveLength(2);
        expect(result).toEqual([
            { value: 'option3', displayName: 'Option 3' },
            { value: 'option4', displayName: 'Option 4' },
        ]);
    });

    it('should return all moreOptions when there are no duplicates', () => {
        const baseOptions: FilterValueOption[] = [
            { value: 'option1', displayName: 'Option 1' },
            { value: 'option2', displayName: 'Option 2' },
        ];

        const moreOptions: FilterValueOption[] = [
            { value: 'option3', displayName: 'Option 3' },
            { value: 'option4', displayName: 'Option 4' },
        ];

        const result = deduplicateOptions(baseOptions, moreOptions);

        expect(result).toHaveLength(2);
        expect(result).toEqual(moreOptions);
    });

    it('should return empty array when all moreOptions are duplicates', () => {
        const baseOptions: FilterValueOption[] = [
            { value: 'option1', displayName: 'Option 1' },
            { value: 'option2', displayName: 'Option 2' },
        ];

        const moreOptions: FilterValueOption[] = [
            { value: 'option1', displayName: 'Option 1 Duplicate' },
            { value: 'option2', displayName: 'Option 2 Duplicate' },
        ];

        const result = deduplicateOptions(baseOptions, moreOptions);

        expect(result).toHaveLength(0);
        expect(result).toEqual([]);
    });

    it('should handle empty arrays correctly', () => {
        expect(deduplicateOptions([], [])).toEqual([]);

        const moreOptions: FilterValueOption[] = [{ value: 'option1', displayName: 'Option 1' }];
        expect(deduplicateOptions([], moreOptions)).toEqual(moreOptions);

        const baseOptions: FilterValueOption[] = [{ value: 'option1', displayName: 'Option 1' }];
        expect(deduplicateOptions(baseOptions, [])).toEqual([]);
    });
});

const stringAllowedValue = (value: string): AllowedValue => ({
    value: { __typename: 'StringValue', stringValue: value },
    description: null,
});

describe('mergeFilterOptionsInAllowedValuesOrder', () => {
    it('preserves definition order instead of aggregation order', () => {
        const allowedValues = [
            stringAllowedValue('Zebra'),
            stringAllowedValue('Delta'),
            stringAllowedValue('Charlie'),
            stringAllowedValue('Bravo'),
            stringAllowedValue('Alpha'),
        ];

        const aggregationOptions: FilterValueOption[] = [
            { value: 'Alpha', count: 1, displayName: 'Alpha' },
            { value: 'Bravo', count: 2, displayName: 'Bravo' },
            { value: 'Charlie', count: 3, displayName: 'Charlie' },
            { value: 'Delta', count: 4, displayName: 'Delta' },
            { value: 'Zebra', count: 5, displayName: 'Zebra' },
        ];

        const merged = mergeFilterOptionsInAllowedValuesOrder(aggregationOptions, allowedValues, (rawValue) => ({
            value: rawValue,
            count: 0,
            displayName: rawValue,
        }));

        expect(merged.map((option) => option.value)).toEqual(['Zebra', 'Delta', 'Charlie', 'Bravo', 'Alpha']);
        expect(merged[0].count).toBe(5);
        expect(merged[4].count).toBe(1);
    });

    it('includes definition values missing from aggregations', () => {
        const allowedValues = [stringAllowedValue('Zebra'), stringAllowedValue('Alpha')];

        const merged = mergeFilterOptionsInAllowedValuesOrder(
            [{ value: 'Alpha', count: 1, displayName: 'Alpha' }],
            allowedValues,
            (rawValue) => ({ value: rawValue, count: 0, displayName: rawValue }),
        );

        expect(merged.map((option) => option.value)).toEqual(['Zebra', 'Alpha']);
        expect(merged[0].count).toBe(0);
    });
});

describe('mapFilterCountsToZero', () => {
    it('should set all option counts to 0', () => {
        const options: FilterValueOption[] = [
            { value: 'option1', count: 5, displayName: 'Option 1' },
            { value: 'option2', count: 10, displayName: 'Option 2' },
            { value: 'option3', count: undefined, displayName: 'Option 3' },
        ];

        const result = mapFilterCountsToZero(options);

        expect(result).toEqual([
            { value: 'option1', count: 0, displayName: 'Option 1' },
            { value: 'option2', count: 0, displayName: 'Option 2' },
            { value: 'option3', count: 0, displayName: 'Option 3' },
        ]);
    });

    it('should handle empty array', () => {
        const result = mapFilterCountsToZero([]);
        expect(result).toEqual([]);
    });
});

describe('useLoadAggregationOptions', () => {
    const mockField: FilterField = {
        field: 'platform',
        displayName: 'Platform',
        type: FieldType.TEXT,
    };

    const mockSearchQueryInputs = {
        entityFilters: [EntityType.Dataset],
        query: 'test query',
        orFilters: [],
        viewUrn: 'urn:li:view:test',
    };

    beforeEach(() => {
        vi.clearAllMocks();
        (useGetSearchQueryInputs as any).mockReturnValue(mockSearchQueryInputs);
        (useSearchTemplateOverride as any).mockReturnValue({ searchTemplate: undefined, searchTemplateReady: true });
    });

    it('should return loading false and empty options when not visible', () => {
        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: null,
            loading: false,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: mockField,
                visible: false,
                includeCounts: true,
            }),
        );

        expect(result.current).toEqual({
            loading: false,
            options: [],
        });
    });

    it('should return loading true while query is loading', () => {
        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: null,
            loading: true,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: mockField,
                visible: true,
                includeCounts: true,
            }),
        );

        expect(result.current.loading).toBe(true);
        expect(result.current.options).toEqual([]);
    });

    it('should process aggregation data correctly with counts', () => {
        const mockAggregationData = {
            aggregateAcrossEntities: {
                facets: [
                    {
                        field: 'platform',
                        aggregations: [
                            { value: 'snowflake', count: 10, entity: null },
                            { value: 'bigquery', count: 5, entity: null },
                        ],
                    },
                ],
            },
        };

        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: mockAggregationData,
            loading: false,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: mockField,
                visible: true,
                includeCounts: true,
            }),
        );

        expect(result.current.loading).toBe(false);
        expect(result.current.options).toHaveLength(2);
        expect(result.current.options[0]).toEqual({
            value: 'snowflake',
            entity: null,
            count: 10,
            displayName: undefined,
        });
        expect(result.current.options[1]).toEqual({
            value: 'bigquery',
            entity: null,
            count: 5,
            displayName: undefined,
        });
    });

    it('should process aggregation data correctly without counts', () => {
        const mockAggregationData = {
            aggregateAcrossEntities: {
                facets: [
                    {
                        field: 'platform',
                        aggregations: [
                            { value: 'snowflake', count: 10, entity: null },
                            { value: 'bigquery', count: 5, entity: null },
                        ],
                    },
                ],
            },
        };

        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: mockAggregationData,
            loading: false,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: mockField,
                visible: true,
                includeCounts: false,
            }),
        );

        expect(result.current.loading).toBe(false);
        expect(result.current.options).toHaveLength(2);
        expect(result.current.options[0].count).toBeUndefined();
        expect(result.current.options[1].count).toBeUndefined();
    });

    it('should filter out options with no count when removeOptionsWithNoCount is true', () => {
        const mockAggregationData = {
            aggregateAcrossEntities: {
                facets: [
                    {
                        field: 'platform',
                        aggregations: [
                            { value: 'snowflake', count: 10, entity: null },
                            { value: 'bigquery', count: 0, entity: null },
                            { value: 'redshift', count: 5, entity: null },
                        ],
                    },
                ],
            },
        };

        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: mockAggregationData,
            loading: false,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: mockField,
                visible: true,
                includeCounts: true,
                removeOptionsWithNoCount: true,
            }),
        );

        expect(result.current.loading).toBe(false);
        expect(result.current.options).toHaveLength(2);
        expect(result.current.options.map((opt) => opt.value)).toEqual(['snowflake', 'redshift']);
    });

    it('formats structured-property values using the aggregation facet entity valueType', () => {
        const structuredPropField: FilterField = {
            field: 'structuredProperties.io.acryl.privacy.retentionTime',
            displayName: 'Retention Time',
            type: FieldType.TEXT,
            // No entity on the field itself: the definition must come from the facet.
        };
        const mockAggregationData = {
            aggregateAcrossEntities: {
                facets: [
                    {
                        field: structuredPropField.field,
                        entity: {
                            __typename: 'StructuredPropertyEntity',
                            urn: 'urn:li:structuredProperty:io.acryl.privacy.retentionTime',
                            definition: {
                                valueType: { urn: 'urn:li:dataType:datahub.number' },
                            },
                        },
                        aggregations: [{ value: '42000.0', count: 3, entity: null }],
                    },
                ],
            },
        };

        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: mockAggregationData,
            loading: false,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: structuredPropField,
                visible: true,
                includeCounts: true,
            }),
        );

        // Raw Elasticsearch double renders as the formatted number, not "42000.0".
        expect(result.current.options).toHaveLength(1);
        expect(result.current.options[0].displayName).toEqual('42000');
    });

    it('falls back to the raw structured-property value when the facet carries no entity', () => {
        const structuredPropField: FilterField = {
            field: 'structuredProperties.io.acryl.privacy.retentionTime',
            displayName: 'Retention Time',
            type: FieldType.TEXT,
        };
        const mockAggregationData = {
            aggregateAcrossEntities: {
                facets: [
                    {
                        field: structuredPropField.field,
                        entity: null,
                        aggregations: [{ value: '42000.0', count: 3, entity: null }],
                    },
                ],
            },
        };

        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: mockAggregationData,
            loading: false,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: structuredPropField,
                visible: true,
                includeCounts: true,
            }),
        );

        // Without a definition the value type is unknown, so the raw value renders verbatim.
        expect(result.current.options).toHaveLength(1);
        expect(result.current.options[0].displayName).toEqual('42000.0');
    });

    it('should handle missing facet data', () => {
        const mockAggregationData = {
            aggregateAcrossEntities: {
                facets: [
                    {
                        field: 'other_field',
                        aggregations: [{ value: 'test', count: 1, entity: null }],
                    },
                ],
            },
        };

        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: mockAggregationData,
            loading: false,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: mockField,
                visible: true,
                includeCounts: true,
            }),
        );

        expect(result.current.loading).toBe(false);
        expect(result.current.options).toEqual([]);
    });

    it('should handle null aggregations', () => {
        const mockAggregationData = {
            aggregateAcrossEntities: {
                facets: [
                    {
                        field: 'platform',
                        aggregations: null,
                    },
                ],
            },
        };

        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({
            data: mockAggregationData,
            loading: false,
        });

        const { result } = renderHook(() =>
            useLoadAggregationOptions({
                field: mockField,
                visible: true,
                includeCounts: true,
            }),
        );

        expect(result.current.loading).toBe(false);
        expect(result.current.options).toEqual([]);
    });

    it('requests the given number of values per facet', () => {
        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({ data: null, loading: false });

        renderHook(() =>
            useLoadAggregationOptions({
                field: mockField,
                visible: true,
                includeCounts: true,
                maxAggValues: 60,
            }),
        );

        expect(useAggregateAcrossEntitiesQuery).toHaveBeenCalledWith(
            expect.objectContaining({
                variables: { input: expect.objectContaining({ searchFlags: { maxAggValues: 60 } }) },
            }),
        );
    });

    it('counts with the search template the URL names, once app config says whether to', () => {
        (useAggregateAcrossEntitiesQuery as any).mockReturnValue({ data: null, loading: false });
        (useSearchTemplateOverride as any).mockReturnValue({ searchTemplate: undefined, searchTemplateReady: false });
        const waiting = renderHook(() =>
            useLoadAggregationOptions({ field: mockField, visible: true, includeCounts: true }),
        );
        expect((useAggregateAcrossEntitiesQuery as any).mock.lastCall[0].skip).toBe(true);
        expect(waiting.result.current.loading).toBe(true);

        (useSearchTemplateOverride as any).mockReturnValue({
            searchTemplate: 'urn:li:searchTemplate:override',
            searchTemplateReady: true,
        });
        renderHook(() => useLoadAggregationOptions({ field: mockField, visible: true, includeCounts: true }));
        const options = (useAggregateAcrossEntitiesQuery as any).mock.lastCall[0];
        expect(options.skip).toBe(false);
        expect(options.variables.input.searchFlags.searchTemplate).toBe('urn:li:searchTemplate:override');
    });
});

describe('getEntityTypeFilterValueDisplayName', () => {
    const mockEntityRegistry = {
        getCollectionName: vi.fn((type: string) => `${type.toLowerCase()}s`),
    };

    it('should handle values with filter delimiter', () => {
        const result = getEntityTypeFilterValueDisplayName(
            `DATASET${FILTER_DELIMITER}subType`,
            mockEntityRegistry as any,
        );
        expect(result).toBe('SubType');
    });

    it('should handle values without filter delimiter', () => {
        const result = getEntityTypeFilterValueDisplayName('DATASET', mockEntityRegistry as any);
        expect(result).toBe('datasets');
        expect(mockEntityRegistry.getCollectionName).toHaveBeenCalledWith('DATASET');
    });
});

describe('getDefaultFieldOperatorType', () => {
    it('should return CONTAINS for TEXT field type', () => {
        const field: FilterField = {
            field: 'test',
            displayName: 'Test Field',
            type: FieldType.TEXT,
        };

        const result = getDefaultFieldOperatorType(field);
        expect(result).toBe(FilterOperatorType.CONTAINS);
    });

    it('should return EQUALS for non-TEXT field types', () => {
        const enumField: FilterField = {
            field: 'test',
            displayName: 'Test Enum Field',
            type: FieldType.ENUM,
        };

        const booleanField: FilterField = {
            field: 'test',
            displayName: 'Test Boolean Field',
            type: FieldType.BOOLEAN,
        };

        expect(getDefaultFieldOperatorType(enumField)).toBe(FilterOperatorType.EQUALS);
        expect(getDefaultFieldOperatorType(booleanField)).toBe(FilterOperatorType.EQUALS);
    });

    it('should return WITHIN for domains, container, and parentDocument fields', () => {
        const domainsField: FilterField = {
            field: 'domains',
            displayName: 'Domain',
            type: FieldType.ENTITY,
            entityTypes: [],
        };

        const containerField: FilterField = {
            field: 'container',
            displayName: 'Container',
            type: FieldType.ENTITY,
            entityTypes: [],
        };

        const parentDocumentField: FilterField = {
            field: 'parentDocument',
            displayName: 'Parent Document',
            type: FieldType.ENTITY,
            entityTypes: [],
        };

        expect(getDefaultFieldOperatorType(domainsField)).toBe(FilterOperatorType.WITHIN);
        expect(getDefaultFieldOperatorType(containerField)).toBe(FilterOperatorType.WITHIN);
        expect(getDefaultFieldOperatorType(parentDocumentField)).toBe(FilterOperatorType.WITHIN);
    });
});

describe('useFilterOptionsBySearchQuery', () => {
    const container = (urn: string, name: string, parents: Entity[] = []) =>
        ({ urn, type: EntityType.Container, name, parentContainers: { containers: parents } }) as unknown as Entity;
    const petshopEast = container('urn:li:container:petshop_east', 'petshop_east');
    const petshopWest = container('urn:li:container:petshop_west', 'petshop_west');
    const options: FilterValueOption[] = [
        container('urn:li:container:east_store', 'store', [petshopEast]),
        container('urn:li:container:west_store', 'store', [petshopWest]),
        { urn: 'urn:li:tag:petshop_east', type: EntityType.Tag, name: 'petshop_tag' } as unknown as Entity,
    ].map((entity) => ({ value: entity.urn, entity }));

    it('matches containers on their whole path and other entities on their name', () => {
        const { result } = renderHook(() => useFilterOptionsBySearchQuery(options, 'petshop_east'));

        expect(result.current.map((option) => option.value)).toEqual(['urn:li:container:east_store']);
    });
});
