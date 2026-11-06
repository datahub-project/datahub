import { Table, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { Column } from '@components/components/Table/types';

import { ActionsColumn } from '@app/entityV2/ownership/table/ActionsColumn';

import { OwnershipTypeEntity } from '@types';

const NameText = styled(Text).attrs({ type: 'span', size: 'inherit', weight: 'bold' })`
    line-height: inherit;
`;

type Props = {
    ownershipTypes: OwnershipTypeEntity[];
    setIsOpen: (isOpen: boolean) => void;
    setOwnershipType: (ownershipType: OwnershipTypeEntity) => void;
    refetch: () => void;
};

export const OwnershipTable = ({ ownershipTypes, setIsOpen, setOwnershipType, refetch }: Props) => {
    const { t } = useTranslation('entity.ownership');

    const columns: Column<OwnershipTypeEntity>[] = [
        {
            title: t('table.name'),
            key: 'name',
            width: '25%',
            sorter: (a, b) => (a?.info?.name || '').localeCompare(b?.info?.name || ''),
            render: (record) => <NameText>{record?.info?.name || record?.urn}</NameText>,
        },
        {
            title: t('table.description'),
            key: 'description',
            width: '65%',
            render: (record) => record?.info?.description || '',
        },
        {
            title: '',
            key: 'actions',
            width: '10%',
            alignment: 'right',
            render: (record) => (
                <div style={{ display: 'flex', justifyContent: 'flex-end' }}>
                    <ActionsColumn
                        ownershipType={record}
                        setIsOpen={setIsOpen}
                        setOwnershipType={setOwnershipType}
                        refetch={refetch}
                    />
                </div>
            ),
        },
    ];

    return (
        <Table<OwnershipTypeEntity>
            columns={columns}
            data={ownershipTypes}
            rowKey={(record) => record?.info?.name || record.urn}
            isScrollable
            style={{ tableLayout: 'fixed' }}
        />
    );
};
