import { EmptyState, Heading, Table } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { Column, SortingState } from '@components/components/Table/types';

import { StringMapEntry } from '@types';

// Matches the antd Space (direction="vertical", size="large") this replaced.
const Container = styled.div`
    display: flex;
    flex-direction: column;
    gap: 24px;
    width: 100%;
`;

// alchemy table cells don't wrap by default; property values can be long.
const WrappingCell = styled.div`
    white-space: normal;
    word-break: break-word;
`;

const NAME_COLUMN_KEY = 'key';

type Props = {
    properties: StringMapEntry[];
};

export function Properties({ properties }: Props) {
    const { t } = useTranslation('entity.shared.components');
    const { t: tcl } = useTranslation('common.labels');
    const { t: ta } = useTranslation('alchemy');
    const propertyTableColumns: Column<StringMapEntry>[] = [
        {
            title: tcl('name'),
            key: NAME_COLUMN_KEY,
            dataIndex: 'key',
            sorter: (a, b) => a.key.localeCompare(b.key),
        },
        {
            title: t('legacy.value'),
            key: 'value',
            render: (record) => <WrappingCell>{record.value}</WrappingCell>,
        },
    ];

    return (
        <Container>
            <Heading type="h3" size="4xl" weight="semiBold">
                {t('legacy.propertiesTitle')}
            </Heading>
            <Table<StringMapEntry>
                columns={propertyTableColumns}
                data={properties}
                rowKey="key"
                defaultSortColumn={NAME_COLUMN_KEY}
                defaultSortOrder={SortingState.ASCENDING}
                emptyState={<EmptyState title={ta('noData')} size="sm" />}
                isScrollable
            />
        </Container>
    );
}
