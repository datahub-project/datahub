import { ListBullets } from '@phosphor-icons/react/dist/csr/ListBullets';
import { Rows } from '@phosphor-icons/react/dist/csr/Rows';
import { TreeStructure } from '@phosphor-icons/react/dist/csr/TreeStructure';
import i18next from 'i18next';
import * as React from 'react';

import { Entity, IconStyleType, PreviewType } from '@app/entityV2/Entity';
import { Preview } from '@app/entityV2/schemaField/preview/Preview';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { TYPE_ICON_CLASS_NAME } from '@app/entityV2/shared/components/subtypes';
import { EntitySidebarTabKey, EntityTabPath } from '@app/entityV2/shared/constants';
import { getDataForEntityType } from '@app/entityV2/shared/containers/profile/entityData';
import {
    EntityProfile,
    LineageTab,
    PropertiesTab,
    SidebarEntityHeader,
    SidebarNotesSection,
} from '@app/entityV2/shared/profileChunks';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { SidebarTitleActionType } from '@app/entityV2/shared/utils';
import globalEntityRegistryV2 from '@app/globalEntityRegistryV2';
import { FetchedEntity } from '@app/lineageV3/types';
import { decodeSchemaField } from '@app/lineageV3/utils/columnLineageUtils';
import { downgradeV2FieldPath } from '@app/lineageV3/utils/downgradeV2FieldPath';
import TabFullsizedContext from '@src/app/sharedV2/TabFullsizedContext';

import { useGetSchemaFieldQuery } from '@graphql/schemaField.generated';
import { EntityType, SchemaFieldEntity as SchemaField, SearchResult } from '@types';

const headerDropdownItems = new Set([EntityMenuItems.SHARE, EntityMenuItems.ANNOUNCE]);

export class SchemaFieldEntity implements Entity<SchemaField> {
    type: EntityType = EntityType.SchemaField;

    icon = (fontSize?: number, styleType?: IconStyleType, color?: string) => (
        <Rows
            className={TYPE_ICON_CLASS_NAME}
            size={fontSize || 14}
            color={color || 'currentColor'}
            weight={styleType === IconStyleType.HIGHLIGHT ? 'fill' : 'regular'}
        />
    );

    isSearchEnabled = () => true;

    isBrowseEnabled = () => false;

    isLineageEnabled = () => false;

    // Currently unused.
    getAutoCompleteFieldName = () => 'schemaField';

    getPathName = () => 'schemaField';

    getEntityName = () => i18next.t('entity.types:schemaField.name');

    getCollectionName = () => i18next.t('entity.types:schemaField.namePlural');

    useEntityQuery = useGetSchemaFieldQuery;

    renderProfile = (urn: string) => (
        <TabFullsizedContext.Provider value={{ isTabFullsize: true }}>
            <EntityProfile
                urn={urn}
                entityType={EntityType.SchemaField}
                useEntityQuery={useGetSchemaFieldQuery}
                headerDropdownItems={headerDropdownItems}
                tabs={[
                    {
                        name: i18next.t('entity.types:tab.lineage'),
                        path: EntityTabPath.LINEAGE,
                        component: LineageTab,
                        icon: TreeStructure,
                        supportsFullsize: true,
                    },
                    {
                        name: i18next.t('entity.types:tab.properties'),
                        path: EntityTabPath.PROPERTIES,
                        component: PropertiesTab,
                        icon: ListBullets,
                    },
                ]}
                sidebarSections={this.getSidebarSections()}
                sidebarTabs={this.getSidebarTabs()}
            />
        </TabFullsizedContext.Provider>
    );

    getSidebarSections = () => [{ component: SidebarEntityHeader }, { component: SidebarNotesSection }];

    getSidebarTabs = () => [
        {
            key: EntitySidebarTabKey.LINEAGE,
            name: i18next.t('entity.types:tab.lineage'),
            component: LineageTab,
            description: i18next.t('entity.types:sidebar.lineageDescription'),
            icon: TreeStructure,
            properties: {
                actionType: SidebarTitleActionType.LineageExplore,
            },
        },
    ];

    getGraphName = () => 'schemaField';

    renderPreview = (previewType: PreviewType, data: SchemaField) => {
        const genericProperties = this.getGenericEntityProperties(data);
        return (
            <Preview
                data={genericProperties}
                previewType={previewType}
                datasetUrn={data.parent.urn}
                name={this.displayName(data)}
                fieldPath={data.fieldPath}
                parent={data?.parent as GenericEntityProperties}
            />
        );
    };

    renderSearch = (result: SearchResult) => this.renderPreview(PreviewType.SEARCH, result.entity as SchemaField);

    displayName = (data: SchemaField) => decodeSchemaField(downgradeV2FieldPath(data?.fieldPath) || '') || data.urn;

    getOverridePropertiesFromEntity = (schemaField?: SchemaField | null): GenericEntityProperties => {
        const parent =
            schemaField?.parent &&
            globalEntityRegistryV2.getGenericEntityProperties(schemaField?.parent.type, schemaField?.parent);
        return {
            platform: parent?.platform,
        };
    };

    getGenericEntityProperties = (data: SchemaField): GenericEntityProperties | null =>
        getDataForEntityType({
            data,
            entityType: this.type,
            getOverrideProperties: this.getOverridePropertiesFromEntity,
        });

    getLineageVizConfig = (entity: SchemaField): FetchedEntity => {
        const parent =
            entity.parent && globalEntityRegistryV2.getGenericEntityProperties(entity.parent.type, entity.parent);
        const decodedFieldPath = this.displayName(entity);
        return {
            urn: entity.urn,
            type: EntityType.SchemaField,
            name: decodedFieldPath,
            expandedName: `${parent?.name}.${decodedFieldPath}`,
            icon: parent?.platform?.properties?.logoUrl ?? undefined,
            parent: parent ?? undefined,
        };
    };

    supportedCapabilities = () => new Set([]);
}
