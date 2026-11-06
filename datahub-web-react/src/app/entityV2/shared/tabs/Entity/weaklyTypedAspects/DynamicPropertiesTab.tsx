import { Table, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { SortingState } from '@components/components/Table/types';

import TableValueElement from '@app/entityV2/shared/tabs/Entity/weaklyTypedAspects/TableValueElement';

type Props = {
    payload: string | undefined | null;
};

const NAME_COLUMN_KEY = 'key';

type PropertyRow = {
    key: string;
    value: any;
};

const NameText = styled(Text).attrs({ type: 'span' })`
    font-weight: 600;
    font-size: 12px;
    color: ${(props) => props.theme.colors.text};
    line-height: inherit;
    word-break: break-word;
`;

export default function DynamicTabularTab({ payload: rawPayload }: Props) {
    const { t: tc } = useTranslation('common.labels');
    const aspectData = JSON.parse(rawPayload || '{}');
    const transformedRowData: PropertyRow[] = Object.keys(aspectData).map((key) => ({ key, value: aspectData[key] }));

    const propertyTableColumns = [
        {
            width: '210px',
            title: tc('name'),
            key: NAME_COLUMN_KEY,
            sorter: (a: PropertyRow, b: PropertyRow) => a.key.localeCompare(b.key),
            render: (row: PropertyRow) => <NameText>{row.key}</NameText>,
        },
        {
            title: tc('value'),
            key: 'value',
            render: (row: PropertyRow) => <TableValueElement value={row.value} />,
        },
    ];

    return (
        <Table
            columns={propertyTableColumns}
            data={transformedRowData}
            rowKey="key"
            defaultSortColumn={NAME_COLUMN_KEY}
            defaultSortOrder={SortingState.ASCENDING}
        />
    );
}
