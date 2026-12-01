import { Table } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { renderAccessButton } from '@app/entityV2/shared/tabs/Dataset/AccessManagement/AccessButtonHelpers';
import AccessManagerDescription from '@app/entityV2/shared/tabs/Dataset/AccessManagement/AccessManagerDescription';
import { handleAccessRoles } from '@app/entityV2/shared/tabs/Dataset/AccessManagement/utils';

import { useGetExternalRolesQuery } from '@graphql/dataset.generated';

const SCROLL_X = 'max-content';

type AccessRow = {
    name: string;
    description: string;
    accessType: string;
    hasAccess: boolean;
    url?: string;
};

/**
 * AccessManagement component displays a table of roles with access request functionality.
 * Shows "Granted" (disabled) buttons for roles the user already has access to,
 * "Not Granted" (disabled) buttons for roles the user has no access to and cannot request access to (no request link)
 * and "Request" (enabled) buttons for roles they can request access to.
 */
export default function AccessManagement() {
    const { t } = useTranslation('entity.profile.access');
    const { t: tl } = useTranslation('common.labels');
    const { urn: entityUrn } = useEntityData();

    const { data: externalRoles } = useGetExternalRolesQuery({
        variables: { urn: entityUrn },
        skip: !entityUrn,
    });

    const columns = [
        {
            title: t('accessManagement.columnRoleName'),
            dataIndex: 'name',
            key: 'name',
        },
        {
            title: tl('description'),
            dataIndex: 'description',
            key: 'description',
            render: (record: AccessRow) => <AccessManagerDescription description={record.description} />,
        },
        {
            title: t('accessManagement.columnAccessType'),
            dataIndex: 'accessType',
            key: 'accessType',
        },
        {
            title: t('accessManagement.columnAccess'),
            dataIndex: 'hasAccess',
            key: 'hasAccess',
            render: (record: AccessRow) =>
                renderAccessButton({ hasAccess: record.hasAccess, url: record.url, name: record.name }),
        },
    ];

    const tableData: AccessRow[] = handleAccessRoles(externalRoles);

    return (
        <Table
            data={tableData}
            columns={columns}
            scrollX={SCROLL_X}
            aria-label={t('accessManagement.tableAriaLabel')}
        />
    );
}
