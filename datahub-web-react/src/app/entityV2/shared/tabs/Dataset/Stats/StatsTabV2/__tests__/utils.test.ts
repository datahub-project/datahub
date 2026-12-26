import { getSiblingEntityWithStats } from '@app/entityV2/shared/tabs/Dataset/Stats/StatsTabV2/utils';
import { GetDatasetQuery } from '@src/graphql/dataset.generated';
import { EntityType } from '@src/types.generated';

type Dataset = NonNullable<GetDatasetQuery['dataset']>;
type Stats = Pick<Dataset, 'latestFullTableProfile' | 'latestPartitionProfile' | 'usageStats' | 'operations'>;

const DBT_URN = 'urn:li:dataset:(urn:li:dataPlatform:dbt,orders,PROD)';
const WAREHOUSE_URN = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,orders,PROD)';
const COLUMN_COUNT_ONLY = { timestampMillis: 1, columnCount: 3 };
const WAREHOUSE_STATS = { latestFullTableProfile: [{ timestampMillis: 1, rowCount: 100 }] };

function getDatasetQuery(dbtStats: Stats, warehouseStats: Stats): GetDatasetQuery {
    return {
        dataset: {
            urn: DBT_URN,
            type: EntityType.Dataset,
            ...dbtStats,
            siblingsSearch: {
                count: 1,
                total: 1,
                searchResults: [{ entity: { urn: WAREHOUSE_URN, type: EntityType.Dataset, ...warehouseStats } }],
            },
        },
    } as GetDatasetQuery;
}

describe('getSiblingEntityWithStats', () => {
    it('selects the warehouse sibling when dbt has only a column count', () => {
        const data = getDatasetQuery(
            {
                latestFullTableProfile: [COLUMN_COUNT_ONLY],
                latestPartitionProfile: [
                    { ...COLUMN_COUNT_ONLY, rowCount: null, sizeInBytes: null, fieldProfiles: [] },
                ],
            },
            WAREHOUSE_STATS,
        );

        expect(getSiblingEntityWithStats(data)).toBe(WAREHOUSE_URN);
    });

    it.each([
        ['a row count of zero', { latestFullTableProfile: [{ ...COLUMN_COUNT_ONLY, rowCount: 0 }] }],
        ['a size of zero', { latestPartitionProfile: [{ ...COLUMN_COUNT_ONLY, sizeInBytes: 0 }] }],
        [
            'field statistics',
            { latestFullTableProfile: [{ ...COLUMN_COUNT_ONLY, fieldProfiles: [{ fieldPath: 'id' }] }] },
        ],
        [
            'an operation',
            {
                latestFullTableProfile: [COLUMN_COUNT_ONLY],
                operations: [{ timestampMillis: 1, lastUpdatedTimestamp: 1 }],
            },
        ],
    ] satisfies [string, Stats][])('keeps the dbt dataset when it has %s', (_description, dbtStats) => {
        expect(getSiblingEntityWithStats(getDatasetQuery(dbtStats, WAREHOUSE_STATS))).toBe(DBT_URN);
    });

    it('keeps the base dataset when the sibling only has a column count', () => {
        const data = getDatasetQuery({}, { latestFullTableProfile: [COLUMN_COUNT_ONLY] });

        expect(getSiblingEntityWithStats(data)).toBe(DBT_URN);
    });

    it('returns undefined when there is no dataset', () => {
        expect(getSiblingEntityWithStats({ dataset: null })).toBeUndefined();
    });
});
