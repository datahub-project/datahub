import { countTopLevelFields } from '@app/entityV2/dataset/profile/schema/utils/utils';
import { useGetEntityWithSchema } from '@app/entityV2/shared/tabs/Dataset/Schema/useGetEntitySchema';
import { useStatsSectionsContext } from '@app/entityV2/shared/tabs/Dataset/Stats/StatsTabV2/StatsSectionsContext';
import {
    latestProfileTimeWithField,
    resolveHasRecentUsage,
} from '@app/entityV2/shared/tabs/Dataset/Stats/StatsTabV2/graphs/getInitialLookbackWindowType';
import { getIsSiblingsMode } from '@app/entityV2/shared/tabs/Dataset/Stats/StatsTabV2/utils';
import { useBaseEntity } from '@src/app/entityV2/shared/EntityContext';
import { useIsSeparateSiblingsMode } from '@src/app/entityV2/shared/useIsSeparateSiblingsMode';
import {
    GetDatasetQuery,
    useGetLastMonthUsageAggregationsQuery,
    useGetOperationsStatsQuery,
} from '@src/graphql/dataset.generated';
import { SchemaField, TimeRange, UsageQueryResult } from '@src/types.generated';

export const useGetStatsData = () => {
    const baseEntity = useBaseEntity<GetDatasetQuery>();
    const { entityWithSchema } = useGetEntityWithSchema();

    const { statsEntity, statsEntityUrn } = useStatsSectionsContext();

    const isSeparateSiblingsMode = useIsSeparateSiblingsMode();
    const isSiblingsMode = baseEntity && getIsSiblingsMode(baseEntity, isSeparateSiblingsMode);

    const { data: usageStatsData, loading: lastMonthUsageLoading } = useGetLastMonthUsageAggregationsQuery({
        variables: { urn: statsEntityUrn as string },
        skip: !statsEntityUrn,
    });

    const { data: operationsStats } = useGetOperationsStatsQuery({
        variables: { urn: statsEntityUrn as string, range: TimeRange.Month },
        skip: !statsEntityUrn,
    });

    const latestFullTableProfile = (statsEntity as any)?.latestFullTableProfile?.[0];
    const latestPartitionProfile = (statsEntity as any)?.latestPartitionProfile?.[0];
    const latestProfile = latestFullTableProfile || latestPartitionProfile;
    const queryCountLast30Days = (statsEntity as any)?.statsSummary?.queryCountLast30Days;

    const usageStats = (usageStatsData?.dataset?.usageStats as UsageQueryResult) ?? undefined;
    const users = usageStats?.aggregations?.users;
    const totalSqlQueries = usageStats?.aggregations?.totalSqlQueries;

    const columnStats = (latestProfile && latestProfile.fieldProfiles) || [];
    const rowCount = latestProfile?.rowCount ?? undefined;
    // Same cast as SchemaFieldPrompts: the full schema query's field type is a narrower Pick of SchemaField.
    const schemaFields = entityWithSchema?.schemaMetadata?.fields as SchemaField[] | undefined;
    // Same top-level count as the Columns tab; nested struct/array members are not columns.
    const columnCount = latestProfile?.columnCount ?? (schemaFields ? countTopLevelFields(schemaFields) : undefined);
    const recentQueryCount = queryCountLast30Days ?? totalSqlQueries;
    const queryCount = recentQueryCount ?? undefined;
    const totalOperations = operationsStats?.dataset?.operationsStats?.aggregations?.totalOperations ?? undefined;
    const profiles = [latestFullTableProfile, latestPartitionProfile];

    return {
        usageStats,
        columnStats,
        rowCount,
        columnCount,
        queryCount,
        totalOperations,
        users,
        isSiblingsMode,
        partitionSpec: latestProfile?.partitionSpec,
        profileTimestampMillis: latestProfile?.timestampMillis as number | undefined,
        latestRowCountProfileTime: latestProfileTimeWithField(profiles, 'rowCount'),
        latestStorageSizeProfileTime: latestProfileTimeWithField(profiles, 'sizeInBytes'),
        hasRecentUsage: resolveHasRecentUsage(
            queryCountLast30Days,
            totalSqlQueries,
            Boolean(statsEntityUrn) && !lastMonthUsageLoading && usageStatsData !== undefined,
        ),
    };
};
