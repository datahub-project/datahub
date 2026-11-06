import { Table, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import type { Column } from '@components/components/Table/types';

import { EntityTabPath } from '@app/entityV2/shared/constants';
import { CompactFieldIconWithTooltip } from '@app/sharedV2/icons/CompactFieldIcon';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { EntityType, SchemaField } from '@types';

const MAX_ROWS = 5;

const TableContainer = styled.div`
    display: flex;
    flex-direction: column;
    gap: 10px;
`;

const SeeMoreLink = styled(Link)`
    color: ${(props) => props.theme.colors.text};
    font-size: 12px;
    font-weight: 600;
`;

interface Props {
    urn: string;
    rows: SchemaField[];
}

export default function ChartFieldsTable({ urn, rows }: Props) {
    const { t } = useTranslation('entity.types');
    const { t: tl } = useTranslation('common.labels');
    const entityRegistry = useEntityRegistry();
    const hasSeeMore = rows.length > MAX_ROWS;

    const nameColumn: Column<SchemaField> = {
        ellipsis: true,
        width: '45%',
        title: tl('name'),
        key: 'fieldPath',
        render: (row) => nameRender(row.fieldPath, row),
    };

    const descriptionColumn: Column<SchemaField> = {
        ellipsis: true,
        width: '45%',
        title: tl('description'),
        key: 'description',
        render: (row) => descriptionRender(row.description ?? ''),
    };

    return (
        <TableContainer>
            <Table<SchemaField>
                columns={[nameColumn, descriptionColumn]}
                data={rows.slice(0, MAX_ROWS)}
                rowKey="fieldPath"
                rowProps={(record) => ({
                    style: {
                        padding: '0px',
                        maxWidth: '300px',
                        minWidth: '300px',
                    },
                    id: `column-${record.fieldPath}`,
                })}
            />
            {hasSeeMore && (
                <SeeMoreLink
                    type="text"
                    to={`${entityRegistry.getEntityUrl(EntityType.Chart, urn)}/${EntityTabPath.FIELDS}`}
                >
                    {t('chart.viewCountMore', { count: rows.length - MAX_ROWS })}
                </SeeMoreLink>
            )}
        </TableContainer>
    );
}

const TypeWrapper = styled.span`
    color: ${(props) => props.theme.colors.text};
    margin-right: 4px;
    width: 11px;
`;

const FieldPathText = styled(Text)`
    font-size: 12px;
    font-weight: 500;
    color: ${(props) => props.theme.colors.text};
`;

const Description = styled(Text)`
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    color: ${(props) => props.theme.colors.text};
`;

function nameRender(fieldPath: string, row: SchemaField) {
    return (
        <FieldPathText type="span">
            <TypeWrapper>
                <CompactFieldIconWithTooltip type={row.type} nativeDataType={row.nativeDataType} />
            </TypeWrapper>
            {fieldPath}
        </FieldPathText>
    );
}

function descriptionRender(description: string) {
    return <Description type="span">{description}</Description>;
}
