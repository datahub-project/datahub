import { Menu } from '@components';
import { Copy } from '@phosphor-icons/react/dist/csr/Copy';
import { PencilSimple } from '@phosphor-icons/react/dist/csr/PencilSimple';
import { Prohibit } from '@phosphor-icons/react/dist/csr/Prohibit';
import { Trash } from '@phosphor-icons/react/dist/csr/Trash';
import { TreeStructure } from '@phosphor-icons/react/dist/csr/TreeStructure';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { ItemType } from '@components/components/Menu/types';

import { useUserContext } from '@app/context/useUserContext';
import { useEntityData, useMutationUrn, useRefetch, useRouteToTab } from '@app/entityV2/shared/EntityContext';
import { MenuIcon } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { useUndeprecateResource } from '@app/entityV2/shared/EntityDropdown/useUndeprecateResource';
import { canShowEditDeprecation } from '@app/entityV2/shared/EntityDropdown/utils';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import DeleteLogicalModelColumnButton from '@app/entityV2/shared/logicalModels/DeleteLogicalModelColumnButton';
import EditLogicalModelColumnModal from '@app/entityV2/shared/logicalModels/EditLogicalModelColumnModal';
import { isLogicalModel } from '@app/entityV2/shared/logicalModels/logicalModels.utils';
import { useSchemaRefetch } from '@app/entityV2/shared/tabs/Dataset/Schema/SchemaContext';
import { generateSchemaFieldUrn } from '@app/entityV2/shared/tabs/Lineage/utils';
import { useIsReadOnly } from '@app/entityV2/shared/useIsReadOnly';
import { useAppConfig } from '@app/useAppConfig';

import { SchemaField, SchemaFieldDataType, SubResourceType } from '@types';

export const ImpactAnalysisIcon = styled(TreeStructure).attrs({ size: 18 })`
    flex-shrink: 0;
`;

interface Props {
    field: SchemaField;
}

export default function MenuColumn({ field }: Props) {
    const { t } = useTranslation('entity.profile.schema');
    const { t: tl } = useTranslation('logicalModels');
    const { t: te } = useTranslation('entity.shared.entityDropdown');
    const routeToTab = useRouteToTab();
    const { urn, entityType, entityData } = useEntityData();
    const isReadOnly = useIsReadOnly();
    const mutationUrn = useMutationUrn();
    const refetch = useRefetch();
    // A column's deprecation is carried by the schema query, which the entity refetch doesn't cover,
    // so both are refreshed — the same pairing the other column mutations use.
    const schemaRefetch = useSchemaRefetch();
    const selectedColumnUrn = generateSchemaFieldUrn(field.fieldPath, urn);
    const { logicalModelsEnabled } = useAppConfig().config.featureFlags;
    const { platformPrivileges } = useUserContext();
    // Editing columns runs through updateLogicalModelSchema, which requires the
    // CREATE_LOGICAL_MODELS platform privilege — hide the actions from users who lack it.
    const showLogicalActions =
        logicalModelsEnabled &&
        !isReadOnly &&
        isLogicalModel(entityType, entityData) &&
        !!platformPrivileges?.createLogicalModels;
    const childCount = entityData?.physicalChildren?.total ?? 0;
    const [editOpen, setEditOpen] = useState(false);
    const [deleteOpen, setDeleteOpen] = useState(false);

    const isDeprecated = !!field.schemaFieldEntity?.deprecation?.deprecated;
    // A column's deprecation is authorized against its parent asset, the same privilege the mutation
    // itself checks, so users who lack it aren't offered the action.
    const canUndeprecate = canShowEditDeprecation(entityData?.privileges);
    const undeprecateField = useUndeprecateResource({
        // The deprecation was written against the mutation urn — the primary of a sibling pair, not
        // whichever side is being viewed — so the clear has to address that same urn, as the deprecate
        // flow in FieldDetails does.
        urn: mutationUrn,
        subResource: field.fieldPath,
        subResourceType: SubResourceType.DatasetField,
        refetch: () => Promise.all([refetch?.(), schemaRefetch?.()]),
    });

    const items: ItemType[] = [
        {
            type: 'item',
            key: 'column-lineage',
            title: t('menuColumn.seeColumnLineage'),
            icon: ImpactAnalysisIcon,
            onClick: () => routeToTab({ tabName: EntityTabPath.LINEAGE, tabParams: { column: field.fieldPath } }),
        },
    ];

    if (navigator.clipboard) {
        items.push({
            type: 'item',
            key: 'copy-field-path',
            title: t('menuColumn.copyColumnFieldPath'),
            icon: Copy,
            onClick: () => navigator.clipboard.writeText(field.fieldPath),
        });
        items.push({
            type: 'item',
            key: 'copy-column-urn',
            title: t('menuColumn.copyColumnUrn'),
            icon: Copy,
            onClick: () => navigator.clipboard.writeText(selectedColumnUrn || ''),
        });
    }

    if (showLogicalActions) {
        items.push({
            type: 'item',
            key: 'edit-column',
            title: tl('editColumn.menuLabel'),
            icon: PencilSimple,
            dataTestId: 'edit-logical-model-column',
            onClick: () => setEditOpen(true),
        });
        items.push({
            type: 'item',
            key: 'delete-column',
            title: tl('deleteColumn.menuLabel'),
            icon: Trash,
            danger: true,
            dataTestId: 'delete-logical-model-column',
            onClick: () => setDeleteOpen(true),
        });
    }

    if (isDeprecated && canUndeprecate) {
        items.push({
            type: 'item',
            key: 'un-deprecate-column',
            title: te('deprecation.markUnDeprecated'),
            icon: Prohibit,
            dataTestId: 'un-deprecate-column',
            onClick: () => undeprecateField(),
        });
    }

    return (
        <>
            <Menu items={items} trigger={['click']}>
                <MenuIcon fontSize={16} onClick={(e) => e.stopPropagation()} />
            </Menu>
            {editOpen && (
                <EditLogicalModelColumnModal
                    datasetUrn={urn}
                    fieldPath={field.fieldPath}
                    currentType={(field.type as SchemaFieldDataType) ?? SchemaFieldDataType.String}
                    childCount={childCount}
                    onClose={() => setEditOpen(false)}
                    onUpdated={refetch}
                />
            )}
            <DeleteLogicalModelColumnButton
                datasetUrn={urn}
                fieldPath={field.fieldPath}
                childCount={childCount}
                open={deleteOpen}
                onClose={() => setDeleteOpen(false)}
                onDeleted={refetch}
            />
        </>
    );
}
