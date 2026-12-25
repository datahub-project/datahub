import EntityRegistry from '@app/entityV2/EntityRegistry';
import useStructuredProperties, {
    getStructuredPropertyRows,
    identifyAndAddParentRows,
} from '@app/entityV2/shared/tabs/Properties/useStructuredProperties';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { renderHook } from '@utils/test-utils/renderHook';

import { PropertyValueInput, StructuredPropertyEntity } from '@types';

const PROPAGATED = { attribution: { sourceDetail: [{ key: 'propagated', value: 'true' }] } };

const structuredProperty = (urn: string, propagated = false) => ({
    structuredProperty: { urn, exists: true, definition: { displayName: urn, qualifiedName: urn, valueType: {} } },
    values: [],
    ...(propagated && PROPAGATED),
});

const entityWith = (properties: unknown[]) =>
    ({ structuredProperties: { properties } }) as unknown as GenericEntityProperties;

describe('getStructuredPropertyRows deduplication', () => {
    it('collapses duplicate structured property urns to a single row', () => {
        const rows = getStructuredPropertyRows(
            entityWith([
                structuredProperty('urn:li:structuredProperty:p'),
                structuredProperty('urn:li:structuredProperty:p'),
            ]),
        );
        expect(rows).toHaveLength(1);
        expect(rows[0].structuredProperty?.urn).toBe('urn:li:structuredProperty:p');
    });

    it('prefers the user-applied entry over a propagated duplicate', () => {
        const rows = getStructuredPropertyRows(
            entityWith([
                structuredProperty('urn:li:structuredProperty:p', true),
                structuredProperty('urn:li:structuredProperty:p'),
            ]),
        );
        expect(rows).toHaveLength(1);
        expect(rows[0].attribution).toBeUndefined();
    });

    it('still keeps a propagated property that has no duplicate', () => {
        const rows = getStructuredPropertyRows(entityWith([structuredProperty('urn:li:structuredProperty:p', true)]));
        expect(rows).toHaveLength(1);
        expect(rows[0].attribution).toBeDefined();
    });
});

describe('getStructuredPropertyRows attribution', () => {
    const stringValue = (value: string) => ({ __typename: 'StringValue', stringValue: value });

    it('gives each value its own attribution, from the source that takes precedence', () => {
        const direct = { time: 1, sourceDetail: [] };
        const [row] = getStructuredPropertyRows(
            entityWith([
                {
                    ...structuredProperty('urn:li:structuredProperty:p'),
                    values: [stringValue('b'), stringValue('c'), stringValue('d')],
                    allAttributedValues: [
                        { value: stringValue('b'), attribution: direct },
                        { value: stringValue('d'), attribution: null },
                        { value: stringValue('b'), ...PROPAGATED },
                        { value: stringValue('c'), ...PROPAGATED },
                    ],
                },
            ]),
        );
        expect(row.values?.map((value) => value.attribution)).toEqual([direct, PROPAGATED.attribution, undefined]);
    });
});

const mockUseEntityData = vi.hoisted(() => vi.fn());
const mockUseGetEntityWithSchema = vi.hoisted(() => vi.fn());

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: mockUseEntityData,
}));

vi.mock('@app/entityV2/shared/tabs/Dataset/Schema/useGetEntitySchema', () => ({
    useGetEntityWithSchema: mockUseGetEntityWithSchema,
}));

const entityRegistry = new EntityRegistry();

const FIELD_PATH = 'fieldA';

function buildStructuredPropertiesEntry(qualifiedName: string, value: string, propagated = false, exists = true) {
    return {
        structuredProperty: {
            urn: `urn:li:structuredProperty:${qualifiedName}`,
            exists,
            definition: {
                displayName: qualifiedName,
                qualifiedName,
                valueType: {} as StructuredPropertyEntity['definition']['valueType'],
            },
        },
        values: [{ __typename: 'StringValue', stringValue: value } as unknown as PropertyValueInput],
        valueEntities: [],
        associatedUrn: 'urn:li:schemaField:1',
        attribution: propagated ? { sourceDetail: [{ key: 'propagated', value: 'true' }] } : undefined,
    };
}

describe('useStructuredProperties', () => {
    beforeEach(() => {
        mockUseEntityData.mockReturnValue({ entityData: null });
        mockUseGetEntityWithSchema.mockReturnValue({ entityWithSchema: null, loading: false, refetch: vi.fn() });
    });

    afterEach(() => {
        // resetAllMocks also drops mockReturnValue implementations, so a test that overrides
        // the hook's return cannot leak into the next one (beforeEach re-installs the defaults).
        vi.resetAllMocks();
    });

    it('derives field-level rows directly from fieldEntity without relying on entity-with-schema query', () => {
        const fieldEntity = {
            structuredProperties: {
                properties: [buildStructuredPropertiesEntry('testProp', 'value1')],
            },
        } as any;

        const { result } = renderHook(() =>
            useStructuredProperties(entityRegistry, FIELD_PATH, undefined, fieldEntity),
        );

        // the query should be skipped since fieldEntity was already provided
        expect(mockUseGetEntityWithSchema).toHaveBeenCalledWith(true);
        expect(result.current.loading).toBe(false);
        expect(result.current.structuredPropertyRowsRaw).toHaveLength(1);
        // Assert the full derived row, not just its key: a wrong displayName, value mapping, or
        // inferred value type through the new fieldEntity code path must not pass silently.
        expect(result.current.structuredPropertyRowsRaw[0]).toMatchObject({
            displayName: 'testProp',
            qualifiedName: 'testProp',
            values: [{ value: 'value1', entity: null }],
            type: { type: 'string', nativeDataType: 'text' },
        });
    });

    it('drops fieldEntity-derived rows whose property definition no longer exists', () => {
        const fieldEntity = {
            structuredProperties: {
                properties: [
                    buildStructuredPropertiesEntry('deletedProp', 'orphanValue', false, false),
                    buildStructuredPropertiesEntry('liveProp', 'value1'),
                ],
            },
        } as any;

        const { result } = renderHook(() =>
            useStructuredProperties(entityRegistry, FIELD_PATH, undefined, fieldEntity),
        );

        expect(result.current.structuredPropertyRowsRaw).toHaveLength(1);
        expect(result.current.structuredPropertyRowsRaw[0]).toMatchObject({ qualifiedName: 'liveProp' });
    });

    it('dedupes fieldEntity-derived rows by property urn, preferring direct over propagated', () => {
        const fieldEntity = {
            structuredProperties: {
                properties: [
                    buildStructuredPropertiesEntry('testProp', 'propagatedValue', true),
                    buildStructuredPropertiesEntry('testProp', 'directValue'),
                ],
            },
        } as any;

        const { result } = renderHook(() =>
            useStructuredProperties(entityRegistry, FIELD_PATH, undefined, fieldEntity),
        );

        expect(result.current.structuredPropertyRowsRaw).toHaveLength(1);
        expect(result.current.structuredPropertyRowsRaw[0]).toMatchObject({
            qualifiedName: 'testProp',
            values: [{ value: 'directValue', entity: null }],
        });
    });

    it('falls back to the entity-with-schema query when fieldEntity is not provided', () => {
        mockUseGetEntityWithSchema.mockReturnValue({
            entityWithSchema: {
                schemaMetadata: {
                    fields: [
                        {
                            fieldPath: FIELD_PATH,
                            schemaFieldEntity: {
                                structuredProperties: {
                                    // A propagated duplicate and an orphaned definition ride along:
                                    // the direct value must win and the orphan must be dropped.
                                    properties: [
                                        buildStructuredPropertiesEntry('testProp', 'propagatedValue', true),
                                        buildStructuredPropertiesEntry('testProp', 'value1'),
                                        buildStructuredPropertiesEntry('goneProp', 'orphan', false, false),
                                    ],
                                },
                            },
                        },
                    ],
                },
            },
            loading: true,
            refetch: vi.fn(),
        });

        const { result } = renderHook(() => useStructuredProperties(entityRegistry, FIELD_PATH, undefined));

        // the query should not be skipped since fieldEntity was not provided
        expect(mockUseGetEntityWithSchema).toHaveBeenCalledWith(false);
        expect(result.current.loading).toBe(true);
        expect(result.current.structuredPropertyRowsRaw).toHaveLength(1);
        expect(result.current.structuredPropertyRowsRaw[0]).toMatchObject({
            displayName: 'testProp',
            qualifiedName: 'testProp',
            values: [{ value: 'value1', entity: null }],
            type: { type: 'string', nativeDataType: 'text' },
        });
    });

    it('derives entity-level rows from entity context when no fieldPath is given', () => {
        // The entity-level Properties tab: no field, no schema query, rows come from entityData.
        mockUseEntityData.mockReturnValue({
            entityData: {
                structuredProperties: {
                    properties: [
                        buildStructuredPropertiesEntry('entityProp', 'propagatedValue', true),
                        buildStructuredPropertiesEntry('entityProp', 'entityValue'),
                        buildStructuredPropertiesEntry('goneProp', 'orphan', false, false),
                    ],
                },
            },
        });

        const { result } = renderHook(() => useStructuredProperties(entityRegistry, null, undefined));

        // No field means the schema query is skipped outright.
        expect(mockUseGetEntityWithSchema).toHaveBeenCalledWith(true);
        expect(result.current.structuredPropertyRowsRaw).toHaveLength(1);
        expect(result.current.structuredPropertyRowsRaw[0]).toMatchObject({
            displayName: 'entityProp',
            qualifiedName: 'entityProp',
            values: [{ value: 'entityValue', entity: null }],
            type: { type: 'string', nativeDataType: 'text' },
        });
    });
});

describe('identifyAndAddParentRows', () => {
    it('should not return parent rows when there are none', () => {
        const propertyRows = [
            { displayName: 'test1', qualifiedName: 'test1' },
            { displayName: 'test2', qualifiedName: 'test2' },
        ];
        expect(identifyAndAddParentRows(propertyRows)).toMatchObject([]);
    });

    it('should not return parent rows when another row starts with the same letters but is a different token', () => {
        const propertyRows = [
            { displayName: 'test1', qualifiedName: 'testing.one' },
            { displayName: 'test2', qualifiedName: 'testingAgain.two' },
        ];
        expect(identifyAndAddParentRows(propertyRows)).toMatchObject([]);
    });

    it('should return parent rows properly', () => {
        const propertyRows = [
            { displayName: 'test1', qualifiedName: 'testing.one' },
            { displayName: 'test2', qualifiedName: 'testing.two' },
            { displayName: 'test3', qualifiedName: 'testing.three' },
        ];
        expect(identifyAndAddParentRows(propertyRows)).toMatchObject([
            { displayName: 'testing', qualifiedName: 'testing', childrenCount: 3 },
        ]);
    });

    it('should return parent rows properly with multiple layers of nesting', () => {
        const propertyRows = [
            { displayName: 'test1', qualifiedName: 'testing.one.two.a.1' },
            { displayName: 'test1', qualifiedName: 'testing.one.two.a.2' },
            { displayName: 'test1', qualifiedName: 'testing.one.two.b' },
            { displayName: 'test1', qualifiedName: 'testing.one.three' },
            { displayName: 'test2', qualifiedName: 'testing.two.c.d' },
            { displayName: 'test3', qualifiedName: 'testing.three' },
            { displayName: 'test3', qualifiedName: 'testParent' },
        ];
        expect(identifyAndAddParentRows(propertyRows)).toMatchObject([
            { displayName: 'testing', qualifiedName: 'testing', isParentRow: true, childrenCount: 6 },
            { displayName: 'testing.one', qualifiedName: 'testing.one', isParentRow: true, childrenCount: 4 },
            { displayName: 'testing.one.two', qualifiedName: 'testing.one.two', isParentRow: true, childrenCount: 3 },
            {
                displayName: 'testing.one.two.a',
                qualifiedName: 'testing.one.two.a',
                isParentRow: true,
                childrenCount: 2,
            },
        ]);
    });

    it('should return parent rows properly with multiple layers of nesting regardless of order', () => {
        const propertyRows = [
            { displayName: 'test1', qualifiedName: 'testing.one.two.a.1' },
            { displayName: 'test3', qualifiedName: 'testParent' },
            { displayName: 'test1', qualifiedName: 'testing.one.three' },
            { displayName: 'test2', qualifiedName: 'testing.two.c.d' },
            { displayName: 'test1', qualifiedName: 'testing.one.two.b' },
            { displayName: 'test3', qualifiedName: 'testing.three' },
            { displayName: 'test1', qualifiedName: 'testing.one.two.a.2' },
        ];
        expect(identifyAndAddParentRows(propertyRows)).toMatchObject([
            { displayName: 'testing', qualifiedName: 'testing', isParentRow: true, childrenCount: 6 },
            { displayName: 'testing.one', qualifiedName: 'testing.one', isParentRow: true, childrenCount: 4 },
            { displayName: 'testing.one.two', qualifiedName: 'testing.one.two', isParentRow: true, childrenCount: 3 },
            {
                displayName: 'testing.one.two.a',
                qualifiedName: 'testing.one.two.a',
                isParentRow: true,
                childrenCount: 2,
            },
        ]);
    });

    it('should return parent rows properly with simpler layers of nesting', () => {
        const propertyRows = [
            { displayName: 'test2', qualifiedName: 'testing.two.c.d' },
            { displayName: 'test3', qualifiedName: 'testing.three' },
            { displayName: 'test3', qualifiedName: 'testParent' },
        ];
        expect(identifyAndAddParentRows(propertyRows)).toMatchObject([
            { displayName: 'testing', qualifiedName: 'testing', isParentRow: true, childrenCount: 2 },
        ]);
    });
});
