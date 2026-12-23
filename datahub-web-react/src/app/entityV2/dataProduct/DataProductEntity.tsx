import { BookOpen } from '@phosphor-icons/react/dist/csr/BookOpen';
import { Export } from '@phosphor-icons/react/dist/csr/Export';
import { ListBullets } from '@phosphor-icons/react/dist/csr/ListBullets';
import { LockOpen } from '@phosphor-icons/react/dist/csr/LockOpen';
import { SquaresFour } from '@phosphor-icons/react/dist/csr/SquaresFour';
import { Storefront } from '@phosphor-icons/react/dist/csr/Storefront';
import { TreeStructure } from '@phosphor-icons/react/dist/csr/TreeStructure';
import i18next from 'i18next';
import * as React from 'react';

import { Entity, EntityCapabilityType, IconStyleType, PreviewType } from '@app/entityV2/Entity';
import { Preview } from '@app/entityV2/dataProduct/preview/Preview';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { TYPE_ICON_CLASS_NAME } from '@app/entityV2/shared/components/subtypes';
import { EntityProfileTab, EntitySidebarTabKey, EntityTabPath } from '@app/entityV2/shared/constants';
import { getDataForEntityType } from '@app/entityV2/shared/containers/profile/entityData';
import { EntityActionItem } from '@app/entityV2/shared/entity/EntityActions';
import { lazyProfileComponent } from '@app/entityV2/shared/lazyEntityProfile';
import {
    AccessManagement,
    DAGTab,
    EntityProfile,
    PropertiesTab,
    SidebarAboutSection,
    SidebarApplicationSection,
    SidebarDomainSection,
    SidebarEntityHeader,
    SidebarGlossaryTermsSection,
    SidebarNotesSection,
    SidebarOwnerSection,
    SidebarStructuredProperties,
    SidebarTagsSection,
    StatusSection,
    SummaryTab,
} from '@app/entityV2/shared/profileChunks';
import { EntityTab } from '@app/entityV2/shared/types';
import { useAppConfig } from '@app/useAppConfig';

import { useGetDataProductQuery } from '@graphql/dataProduct.generated';
import { GetDatasetQuery } from '@graphql/dataset.generated';
import { DataProduct, EntityType, SearchResult } from '@types';

const DataProductEntitiesTab = lazyProfileComponent('DataProductEntitiesTab', () =>
    import('@app/entityV2/dataProduct/DataProductEntitiesTab').then((module) => ({
        default: module.DataProductEntitiesTab,
    })),
);
const OutputPortsTab = lazyProfileComponent('OutputPortsTab', () =>
    import('@app/entityV2/dataProduct/OutputPortsTab').then((module) => ({
        default: module.OutputPortsTab,
    })),
);
const SidebarViewDefinitionSection = lazyProfileComponent('SidebarViewDefinitionSection', () =>
    import('@app/entityV2/shared/containers/profile/sidebar/Dataset/View/SidebarViewDefinitionSection').then(
        (module) => ({
            default: module.SidebarViewDefinitionSection,
        }),
    ),
);

const OutputPortsTabIcon = () => <Export size={14} />;

const headerDropdownItems = new Set([
    EntityMenuItems.CHANGE_HISTORY,
    EntityMenuItems.MOVE,
    EntityMenuItems.SHARE,
    EntityMenuItems.UPDATE_DEPRECATION,
    EntityMenuItems.DELETE,
    EntityMenuItems.EDIT,
    EntityMenuItems.ANNOUNCE,
]);

/**
 * Definition of the DataHub Data Product entity.
 */
export class DataProductEntity implements Entity<DataProduct> {
    type: EntityType = EntityType.DataProduct;

    appconfig = useAppConfig;

    icon = (fontSize?: number, styleType?: IconStyleType, color?: string) => {
        if (styleType === IconStyleType.SVG) {
            return (
                <path d="M832 64H192c-17.7 0-32 14.3-32 32v832c0 17.7 14.3 32 32 32h640c17.7 0 32-14.3 32-32V96c0-17.7-14.3-32-32-32zm-600 72h560v208H232V136zm560 480H232V408h560v208zm0 272H232V680h560v208zM304 240a40 40 0 1080 0 40 40 0 10-80 0zm0 272a40 40 0 1080 0 40 40 0 10-80 0zm0 272a40 40 0 1080 0 40 40 0 10-80 0z" />
            );
        }

        return (
            <Storefront
                className={TYPE_ICON_CLASS_NAME}
                size={fontSize || 14}
                color={color || 'currentColor'}
                weight={styleType === IconStyleType.HIGHLIGHT ? 'fill' : 'regular'}
            />
        );
    };

    isSearchEnabled = () => true;

    isBrowseEnabled = () => true;

    isLineageEnabled = () => true;

    getAutoCompleteFieldName = () => 'name';

    getPathName = () => 'dataProduct';

    getEntityName = () => i18next.t('entity.types:dataProduct.name');

    getCollectionName = () => i18next.t('entity.types:dataProduct.namePlural');

    useEntityQuery = useGetDataProductQuery;

    renderProfile = (urn: string) => (
        <EntityProfile
            urn={urn}
            entityType={EntityType.DataProduct}
            useEntityQuery={useGetDataProductQuery}
            useUpdateQuery={undefined}
            getOverrideProperties={this.getOverridePropertiesFromEntity}
            headerActionItems={new Set([EntityActionItem.BATCH_ADD_DATA_PRODUCT])}
            headerDropdownItems={headerDropdownItems}
            isNameEditable
            tabs={this.getProfileTabs()}
            sidebarSections={this.getSidebarSections()}
            sidebarTabs={this.getSidebarTabs()}
        />
    );

    getSidebarSections = () => [
        {
            component: SidebarEntityHeader,
        },
        {
            component: SidebarAboutSection,
        },
        {
            component: SidebarNotesSection,
        },
        {
            component: SidebarOwnerSection,
        },
        {
            component: SidebarDomainSection,
        },
        {
            component: SidebarApplicationSection,
        },
        // TODO: Is someone actually using the below code?
        {
            component: SidebarViewDefinitionSection,
            display: {
                // to do - change when we have a GetDataProductQuery
                visible: (_, dataset: GetDatasetQuery) => (dataset?.dataset?.viewProperties && true) || false,
            },
        },
        {
            component: SidebarTagsSection,
        },
        {
            component: SidebarGlossaryTermsSection,
        },
        {
            component: SidebarStructuredProperties,
        },
        {
            component: StatusSection,
        },
    ];

    getProfileTabs = (): EntityTab[] => {
        return [
            {
                id: EntityProfileTab.SUMMARY_TAB,
                name: i18next.t('entity.types:tab.summary'),
                path: EntityTabPath.SUMMARY,
                component: SummaryTab,
                icon: BookOpen,
            },
            {
                name: i18next.t('entity.types:tab.outputPorts'),
                path: EntityTabPath.OUTPUT_PORTS,
                component: OutputPortsTab,
                icon: OutputPortsTabIcon,
            },
            {
                name: i18next.t('entity.types:tab.assets'),
                path: EntityTabPath.ASSETS,
                getCount: (entityData, _) => {
                    return entityData?.entities?.total;
                },
                component: DataProductEntitiesTab,
                icon: SquaresFour,
            },
            {
                name: i18next.t('entity.types:tab.lineage'),
                path: EntityTabPath.LINEAGE,
                // Data products show the explorer only, without the impact analysis tab — as data flows do
                component: DAGTab,
                icon: TreeStructure,
                supportsFullsize: true,
                display: {
                    visible: (_, _1) => this.appconfig().config.featureFlags.dataProductLineageEnabled,
                    enabled: (_, _2) => true,
                },
            },
            {
                name: i18next.t('entity.types:tab.properties'),
                path: EntityTabPath.PROPERTIES,
                component: PropertiesTab,
                icon: ListBullets,
            },
            {
                name: i18next.t('entity.types:shared.accessTab'),
                path: EntityTabPath.ACCESS,
                component: AccessManagement,
                icon: LockOpen,
                display: {
                    visible: (_, _1) => this.appconfig().config.featureFlags.showAccessManagement,
                    enabled: (_, _2) => true,
                },
            },
        ];
    };

    getSidebarTabs = () => [
        {
            key: EntitySidebarTabKey.PROPERTIES,
            name: i18next.t('entity.types:tab.properties'),
            component: PropertiesTab,
            description: i18next.t('entity.types:sidebar.propertiesDescription'),
            icon: ListBullets,
        },
    ];

    renderPreview = (previewType: PreviewType, data: DataProduct, actions) => {
        const genericProperties = this.getGenericEntityProperties(data);
        return (
            <Preview
                urn={data.urn}
                data={genericProperties}
                name={data.properties?.name || ''}
                description={data.properties?.description}
                owners={data.ownership?.owners}
                globalTags={data.tags}
                glossaryTerms={data.glossaryTerms}
                domain={data.domain?.domain}
                entityCount={data?.entities?.total || undefined}
                externalUrl={data.properties?.externalUrl}
                deprecation={data.deprecation}
                headerDropdownItems={headerDropdownItems}
                previewType={previewType}
                actions={actions}
            />
        );
    };

    renderSearch = (result: SearchResult) => {
        const data = result.entity as DataProduct;
        const genericProperties = this.getGenericEntityProperties(data);
        return (
            <Preview
                urn={data.urn}
                data={genericProperties}
                name={data.properties?.name || ''}
                description={data.properties?.description}
                owners={data.ownership?.owners}
                globalTags={data.tags}
                glossaryTerms={data.glossaryTerms}
                domain={data.domain?.domain}
                entityCount={data?.entities?.total || undefined}
                externalUrl={data.properties?.externalUrl}
                degree={(result as any).degree}
                paths={(result as any).paths}
                deprecation={data.deprecation}
                headerDropdownItems={headerDropdownItems}
                previewType={PreviewType.SEARCH}
            />
        );
    };

    displayName = (data: DataProduct) => {
        return data?.properties?.name || data.urn;
    };

    getLineageVizConfig = (entity: DataProduct) => {
        return {
            urn: entity.urn,
            name: entity.properties?.name || entity.urn,
            type: EntityType.DataProduct,
        };
    };

    getOverridePropertiesFromEntity = (data: DataProduct) => {
        const name = data?.properties?.name;
        const externalUrl = data?.properties?.externalUrl;
        const entityCount = data?.entities?.total || undefined;
        const parentDomains = {
            domains: (data?.domain && [data?.domain?.domain]) || [],
            count: (data?.domain && 1) || 0,
        };
        // Exposed as `children`, like domains and glossary nodes, so the entity menu can disable delete.
        const children = data?.childDataProducts
            ? { relationships: [], total: data.childDataProducts.total }
            : undefined;
        return {
            name,
            externalUrl,
            entityCount,
            parentDomains,
            children,
        };
    };

    getGenericEntityProperties = (data: DataProduct) => {
        return getDataForEntityType({
            data,
            entityType: this.type,
            getOverrideProperties: this.getOverridePropertiesFromEntity,
        });
    };

    supportedCapabilities = () => {
        return new Set([
            EntityCapabilityType.OWNERS,
            EntityCapabilityType.GLOSSARY_TERMS,
            EntityCapabilityType.TAGS,
            EntityCapabilityType.DOMAINS,
            EntityCapabilityType.APPLICATIONS,
            EntityCapabilityType.DEPRECATION,
            EntityCapabilityType.RELATED_DOCUMENTS,
            EntityCapabilityType.FORMS,
        ]);
    };

    getGraphName = () => {
        return 'dataProduct';
    };
}
