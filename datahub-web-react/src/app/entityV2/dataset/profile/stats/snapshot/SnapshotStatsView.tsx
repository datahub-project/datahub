import { Pill, Table, Text } from '@components';
import React, { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import styled, { useTheme } from 'styled-components';

import type { Column } from '@components/components/Table/types';

import { Highlight } from '@app/analyticsDashboardV2/components/Highlight';
import StatsSection from '@app/entityV2/dataset/profile/stats/StatsSection';

import { DatasetProfile } from '@types';

const HighlightsRow = styled.div`
    display: flex;
    flex-flow: row wrap;
    align-items: flex-start;
    justify-content: flex-start;
`;

const SampleValues = styled.div`
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
`;

const ColumnStatsTableContainer = styled.div`
    margin-top: 24px;
`;

const isPresent = (val: any) => {
    return val !== undefined && val !== null;
};

const decimalToPercentStr = (decimal: number, precision: number): string => {
    return `${(decimal * 100).toFixed(precision)}%`;
};

type Props = {
    profile: DatasetProfile;
};

export default function DataProfileView({ profile }: Props) {
    const { t } = useTranslation('entity.types');
    const { t: tl } = useTranslation('common.labels');
    const theme = useTheme();
    const columnStatsTableData = useMemo(
        () =>
            profile.fieldProfiles?.map((doc) => ({
                name: doc.fieldPath,
                min: doc.min,
                max: doc.max,
                mean: doc.mean,
                median: doc.median,
                stdev: doc.stdev,
                nullCount: isPresent(doc.nullCount) && doc.nullCount!.toString(),
                nullPercentage: isPresent(doc.nullProportion) && decimalToPercentStr(doc.nullProportion!, 2),
                distinctCount: isPresent(doc.uniqueCount) && doc.uniqueCount!.toString(),
                distinctPercentage: isPresent(doc.uniqueProportion) && decimalToPercentStr(doc.uniqueProportion!, 2),
                sampleValues: doc.sampleValues,
            })) || [],
        [profile],
    );

    /**
     * Returns a placeholder value to show in the column data table when data is null.
     */
    const unknownValue = () => {
        return (
            <Text type="span" style={{ color: theme.colors.textTertiary }}>
                {t('dataset.unknown')}
            </Text>
        );
    };

    /**
     * Computes a set of the object keys across all items in a given array.
     */
    const getItemKeySet = (items: Array<any>) => {
        const keySet = new Set<string>();
        items.forEach((item) => {
            Object.keys(item).forEach((key) => {
                keySet.add(key);
            });
        });
        return keySet;
    };

    /**
     * Dynamically builds column stat table columns based on the fields present in the dataset profile data.
     */
    const buildColumnStatsColumns = (tableData: Array<any>) => {
        // Optional columns. Defines how to render a column given a value exists somewhere in the profile.
        const optionalColumns: Column<any>[] = [
            {
                title: t('dataset.statMin'),
                key: 'min',
                dataIndex: 'min',
                render: (record) => record.min || unknownValue(),
            },
            {
                title: t('dataset.statMax'),
                key: 'max',
                dataIndex: 'max',
                render: (record) => record.max || unknownValue(),
            },
            {
                title: t('dataset.statMean'),
                key: 'mean',
                dataIndex: 'mean',
                render: (record) => record.mean || unknownValue(),
            },
            {
                title: t('dataset.statMedian'),
                key: 'median',
                dataIndex: 'median',
                render: (record) => record.median || unknownValue(),
            },
            {
                title: t('dataset.statNullCount'),
                key: 'nullCount',
                dataIndex: 'nullCount',
                render: (record) => record.nullCount || unknownValue(),
            },
            {
                title: t('dataset.statNullPercent'),
                key: 'nullPercentage',
                dataIndex: 'nullPercentage',
                render: (record) => record.nullPercentage || unknownValue(),
            },
            {
                title: t('dataset.statDistinctCount'),
                key: 'distinctCount',
                dataIndex: 'distinctCount',
                render: (record) => record.distinctCount || unknownValue(),
            },
            {
                title: t('dataset.statDistinctPercent'),
                key: 'distinctPercentage',
                dataIndex: 'distinctPercentage',
                render: (record) => record.distinctPercentage || unknownValue(),
            },
            {
                title: t('dataset.statStdDev'),
                key: 'stdev',
                dataIndex: 'stdev',
                render: (record) => record.stdev || unknownValue(),
            },
            {
                title: t('dataset.statSampleValues'),
                key: 'sampleValues',
                dataIndex: 'sampleValues',
                render: (record) => {
                    const { sampleValues }: { sampleValues?: Array<string> } = record;
                    return (
                        (sampleValues && (
                            <SampleValues>
                                {sampleValues
                                    .slice(0, sampleValues.length < 3 ? sampleValues?.length : 3)
                                    .map((value) => (
                                        <Pill
                                            key={value}
                                            label={value}
                                            size="sm"
                                            color="gray"
                                            variant="outline"
                                            clickable={false}
                                        />
                                    ))}
                            </SampleValues>
                        )) ||
                        unknownValue()
                    );
                },
            },
        ];

        // Name column always required.
        const requiredColumns: Column<any>[] = [
            {
                title: tl('name'),
                key: 'name',
                dataIndex: 'name',
            },
        ];

        // Retrieves a set of names of columns that should be shown based on their presence in the data profile.
        const columnsPresent: Set<string> = getItemKeySet(tableData);

        // Compute the final columns to render.
        const columns = [...requiredColumns, ...optionalColumns.filter((column) => columnsPresent.has(column.key))];

        // TODO: Support Quantiles && Distinct Value Frequencies.
        return columns;
    };

    const columnStatsColumns = buildColumnStatsColumns(columnStatsTableData);

    const rowCount = (isPresent(profile?.rowCount) ? profile?.rowCount : -1) as number;
    const rowCountTitle = (rowCount >= 0 && tl('rows')) || t('dataset.rowCountUnknown');

    const columnCount = (isPresent(profile?.columnCount) ? profile?.columnCount : -1) as number;
    const columnCountTitle = (columnCount >= 0 && tl('columns')) || t('dataset.columnCountUnknown');

    return (
        <>
            <StatsSection title={t('dataset.tableStats')}>
                <HighlightsRow>
                    <Highlight highlight={{ value: rowCount, title: rowCountTitle, body: '' }} />
                    <Highlight highlight={{ value: columnCount, title: columnCountTitle, body: '' }} />
                </HighlightsRow>
            </StatsSection>
            <StatsSection title={t('dataset.columnStats')}>
                <ColumnStatsTableContainer>
                    <Table
                        columns={columnStatsColumns}
                        data={columnStatsTableData}
                        // TODO: this table's types should be cleaned up so `any` is not needed here or in the column definitions
                        rowKey={(record: any) => record.name}
                        isScrollable
                    />
                </ColumnStatsTableContainer>
            </StatsSection>
        </>
    );
}
