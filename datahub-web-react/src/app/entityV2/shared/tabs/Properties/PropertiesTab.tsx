import { Column, EmptyState, Table } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import ExpandIcon from '@app/entityV2/shared/tabs/Dataset/Schema/components/ExpandIcon';
import NameColumn from '@app/entityV2/shared/tabs/Properties/NameColumn';
import TabHeader from '@app/entityV2/shared/tabs/Properties/TabHeader';
import ValuesColumn from '@app/entityV2/shared/tabs/Properties/ValuesColumn';
import { PropertyRow } from '@app/entityV2/shared/tabs/Properties/types';
import useStructuredProperties from '@app/entityV2/shared/tabs/Properties/useStructuredProperties';
import useUpdateExpandedRowsFromFilter from '@app/entityV2/shared/tabs/Properties/useUpdateExpandedRowsFromFilter';
import {
    filterHiddenProperties,
    getFilteredCustomProperties,
    mapCustomPropertiesToPropertyRows,
} from '@app/entityV2/shared/tabs/Properties/utils';
import { TabRenderType } from '@app/entityV2/shared/types';
import Loading from '@app/sharedV2/Loading';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { EditColumn } from '@src/app/entityV2/shared/tabs/Properties/Edit/EditColumn';
import { Maybe, SchemaFieldEntity } from '@src/types.generated';

const PROPERTY_ROW_KEY = 'qualifiedName';
const CHILDREN_FIELD = 'children';

// Aligns the expand toggle rendered by ExpandIcon with the property name.
const TableWrapper = styled.div`
    .row-icon-container {
        margin-bottom: 4px;
    }
`;

interface Props {
    properties?: {
        fieldPath?: string;
        fieldUrn?: string;
        fieldEntity?: Maybe<SchemaFieldEntity>;
        refetch?: () => void;
        disableEdit?: boolean;
        disableSearch?: boolean;
    };
    renderType?: TabRenderType;
}

export const PropertiesTab = ({ renderType = TabRenderType.DEFAULT, properties }: Props) => {
    const { t } = useTranslation('entity.profile.tabs');
    const { t: tc } = useTranslation('common.labels');
    const fieldPath = properties?.fieldPath;
    const fieldUrn = properties?.fieldUrn;
    const fieldEntity = properties?.fieldEntity;
    const fieldProperties = fieldEntity?.structuredProperties;
    const refetch = properties?.refetch;
    const [filterText, setFilterText] = useState('');
    const { entityData } = useEntityData();
    const entityRegistry = useEntityRegistry();

    const {
        structuredPropertyRows,
        expandedRowsFromFilter,
        loading: structuredPropertiesLoading,
    } = useStructuredProperties(entityRegistry, fieldPath || null, filterText, fieldEntity);

    // avoid flashing an empty table when revisiting this tab before the parent drawer's
    // field entity has loaded
    const isLoadingFieldProperties = !!fieldPath && !fieldEntity && structuredPropertiesLoading;

    // only show entity custom properties on entity level, not on field level
    const customProperties = !fieldPath ? getFilteredCustomProperties(filterText, entityData) || [] : [];
    const customPropertyRows = mapCustomPropertiesToPropertyRows(customProperties);
    const dataSource: PropertyRow[] = filterHiddenProperties(structuredPropertyRows)
        .concat(customPropertyRows)
        .filter((row) => !row.structuredProperty?.settings?.isHidden);

    const [expandedRows, setExpandedRows] = useState<Set<string>>(new Set());

    useUpdateExpandedRowsFromFilter({ expandedRowsFromFilter, setExpandedRows });

    const propertyTableColumns: Column<PropertyRow>[] = [
        {
            key: 'name',
            width: '40%',
            title: tc('name'),
            render: (propertyRow: PropertyRow) => <NameColumn propertyRow={propertyRow} filterText={filterText} />,
        },
        {
            key: 'value',
            title: tc('value'),
            ellipsis: true,
            render: (propertyRow: PropertyRow) => (
                <ValuesColumn
                    propertyRow={propertyRow}
                    filterText={filterText}
                    renderType={renderType}
                    scopeKey={fieldPath ? `${entityData?.urn}:${fieldPath}` : (entityData?.urn ?? '')}
                />
            ),
        },
    ];

    const canEditProperties =
        (entityData?.parent?.privileges?.canEditProperties || entityData?.privileges?.canEditProperties) &&
        !properties?.disableEdit;

    if (canEditProperties) {
        propertyTableColumns.push({
            key: 'edit',
            title: '',
            width: '10%',
            render: (propertyRow: PropertyRow) => (
                <EditColumn
                    structuredProperty={propertyRow.structuredProperty}
                    associatedUrn={propertyRow.associatedUrn}
                    values={propertyRow.values?.map((v) => v.value) || []}
                    refetch={refetch}
                />
            ),
        });
    }

    return (
        <>
            {!properties?.disableSearch && (
                <TabHeader
                    setFilterText={setFilterText}
                    fieldUrn={fieldUrn}
                    fieldProperties={fieldProperties}
                    refetch={refetch}
                />
            )}
            <TableWrapper data-testid="entity-properties-table">
                {isLoadingFieldProperties ? (
                    <Loading />
                ) : (
                    <Table
                        columns={propertyTableColumns}
                        data={dataSource}
                        emptyState={<EmptyState title={t('properties.empty')} size="sm" />}
                        rowKey={PROPERTY_ROW_KEY}
                        isBorderless
                        expandable={{
                            childrenColumnName: CHILDREN_FIELD,
                            expandedRowKeys: [...Array.from(expandedRows)],
                            expandIcon: (props) => <ExpandIcon {...props} isCompact />,
                            onExpand: (expanded, record) => {
                                if (expanded) {
                                    setExpandedRows((previousRows) => new Set(previousRows.add(record.qualifiedName)));
                                } else {
                                    setExpandedRows((previousRows) => {
                                        previousRows.delete(record.qualifiedName);
                                        return new Set(previousRows);
                                    });
                                }
                            },
                            indentSize: 16,
                        }}
                    />
                )}
            </TableWrapper>
        </>
    );
};
