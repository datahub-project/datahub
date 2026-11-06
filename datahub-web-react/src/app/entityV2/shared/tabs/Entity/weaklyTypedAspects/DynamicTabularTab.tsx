import { Table } from '@components';
import React from 'react';

import TableValueElement from '@app/entityV2/shared/tabs/Entity/weaklyTypedAspects/TableValueElement';

type Props = {
    payload: string | undefined | null;
    tableKey: string | undefined | null;
};

export default function DynamicTabularTab({ payload: rawPayload, tableKey }: Props) {
    const aspectData = JSON.parse(rawPayload || '{}');
    const rowData = tableKey ? aspectData[tableKey] : aspectData[Object.keys(aspectData)[0]];
    const columns = Object.keys(rowData[0]).map((columnName) => ({
        title: columnName,
        key: columnName,
        render: (row: Record<string, any>) => <TableValueElement value={row[columnName]} />,
    }));

    return <Table columns={columns} data={rowData} />;
}
