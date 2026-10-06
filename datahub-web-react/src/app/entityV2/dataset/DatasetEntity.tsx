import { ChartLine } from '@phosphor-icons/react/dist/csr/ChartLine';
import { CheckCircle } from '@phosphor-icons/react/dist/csr/CheckCircle';
import { Code } from '@phosphor-icons/react/dist/csr/Code';
import { Columns } from '@phosphor-icons/react/dist/csr/Columns';
import { Eye } from '@phosphor-icons/react/dist/csr/Eye';
import { File } from '@phosphor-icons/react/dist/csr/File';
import { Layout } from '@phosphor-icons/react/dist/csr/Layout';
import { ListBullets } from '@phosphor-icons/react/dist/csr/ListBullets';
import { LockOpen } from '@phosphor-icons/react/dist/csr/LockOpen';
import { ShieldCheck } from '@phosphor-icons/react/dist/csr/ShieldCheck';
import { Table } from '@phosphor-icons/react/dist/csr/Table';
import { Terminal } from '@phosphor-icons/react/dist/csr/Terminal';
import { TreeStructure } from '@phosphor-icons/react/dist/csr/TreeStructure';
import { Warning } from '@phosphor-icons/react/dist/csr/Warning';
import i18next from 'i18next';
import * as React from 'react';

import { Entity, EntityCapabilityType, IconStyleType, PreviewType } from '@app/entityV2/Entity';
import { getGovernanceTabName, getQualityTabName } from '@app/entityV2/dataset/constants';
import { Preview } from '@app/entityV2/dataset/preview/Preview';
import { useGetColumnTabCount } from '@app/entityV2/dataset/profile/useGetColumnTabCount';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { SubType, TYPE_ICON_CLASS_NAME } from '@app/entityV2/shared/components/subtypes';
import { EntitySidebarTabKey, EntityTabPath } from '@app/entityV2/shared/constants';
import { getDataForEntityType } from '@app/entityV2/shared/containers/profile/entityData';
import { lazyProfileComponent } from '@app/entityV2/shared/lazyEntityProfile';
import {
    AccessManagement,
    DataProductSection,
    DocumentationTab,
    EmbedTab,
    EmbeddedProfile,
    EntityProfile,
    IncidentTab,
    LineageTab,
    PropertiesTab,
    SchemaTab,
    SidebarAboutSection,
    SidebarApplicationSection,
    SidebarDomainSection,
    SidebarEntityHeader,
    SidebarGlossaryTermsSection,
    SidebarLineageSection,
    SidebarNotesSection,
    SidebarOwnerSection,
    SidebarQueryOperationsSection,
    SidebarStructuredProperties,
    SidebarTagsSection,
    StatusSection,
    SummaryTab,
} from '@app/entityV2/shared/profileChunks';
import { SUMMARY_TAB_ICON } from '@app/entityV2/shared/summary/HeaderComponents';
import { EntityTab, GenericEntityProperties } from '@app/entityV2/shared/types';
import {
    SidebarTitleActionType,
    getDatasetLastUpdatedMs,
    getFirstSubType,
    isOutputPort,
} from '@app/entityV2/shared/utils';
import { useShowDatasetSummaryPage } from '@app/entityV2/summary/useShowDatasetSummaryPage';
import { DBT_URN } from '@app/ingest/source/builder/constants';
import { SQLMESH_URN } from '@app/ingestV2/source/builder/constants';
import { MatchedFieldList } from '@app/searchV2/matches/MatchedFieldList';
import { matchedFieldPathsRenderer } from '@app/searchV2/matches/matchedFieldPathsRenderer';
import { capitalizeFirstLetterOnly } from '@app/sharedV2/textUtil';
import { useAppConfig } from '@app/useAppConfig';
import { FeatureFlags } from '@src/appConfigContext';

import { GetDatasetQuery, useGetDatasetQuery, useUpdateDatasetMutation } from '@graphql/dataset.generated';
import { Dataset, DatasetProperties, EntityType, SearchResult } from '@types';

const OperationsTab = lazyProfileComponent('OperationsTab', () =>
    import('@app/entityV2/dataset/profile/OperationsTab').then((module) => ({
        default: module.OperationsTab,
    })),
);
const DatasetStatsSummarySubHeader = lazyProfileComponent('DatasetStatsSummarySubHeader', () =>
    import('@app/entityV2/dataset/profile/stats/stats/DatasetStatsSummarySubHeader').then((module) => ({
        default: module.DatasetStatsSummarySubHeader,
    })),
);
const SidebarDatasetHeaderSection = lazyProfileComponent(
    'SidebarDatasetHeaderSection',
    () => import('@app/entityV2/shared/containers/profile/sidebar/Dataset/Header/SidebarDatasetHeaderSection'),
);
const SidebarLogicalSection = lazyProfileComponent(
    'SidebarLogicalSection',
    () => import('@app/entityV2/shared/containers/profile/sidebar/Logical/SidebarLogicalSection'),
);
const SidebarDatasetViewDefinitionSection = lazyProfileComponent('SidebarDatasetViewDefinitionSection', () =>
    import('@app/entityV2/shared/containers/profile/sidebar/SidebarLogicSection').then((module) => ({
        default: module.SidebarDatasetViewDefinitionSection,
    })),
);
const SidebarSiblingsSection = lazyProfileComponent('SidebarSiblingsSection', () =>
    import('@app/entityV2/shared/containers/profile/sidebar/SidebarSiblingsSection').then((module) => ({
        default: module.SidebarSiblingsSection,
    })),
);
const QueriesTab = lazyProfileComponent(
    'QueriesTab',
    () => import('@app/entityV2/shared/tabs/Dataset/Queries/QueriesTab'),
);
const StatsTabWrapper = lazyProfileComponent(
    'StatsTabWrapper',
    () => import('@app/entityV2/shared/tabs/Dataset/Stats/StatsTabWrapper'),
);
const AcrylValidationsTab = lazyProfileComponent('AcrylValidationsTab', () =>
    import('@app/entityV2/shared/tabs/Dataset/Validations/AcrylValidationsTab').then((module) => ({
        default: module.AcrylValidationsTab,
    })),
);
const ViewDefinitionTab = lazyProfileComponent(
    'ViewDefinitionTab',
    () => import('@app/entityV2/shared/tabs/Dataset/View/ViewDefinitionTab'),
);
const GovernanceTab = lazyProfileComponent('GovernanceTab', () =>
    import('@src/app/entityV2/shared/tabs/Dataset/Governance/GovernanceTab').then((module) => ({
        default: module.GovernanceTab,
    })),
);

const SUBTYPES = {
    VIEW: 'view',
};

const headerDropdownItems = new Set([
    EntityMenuItems.SHARE,
    EntityMenuItems.UPDATE_DEPRECATION,
    EntityMenuItems.RAISE_INCIDENT,
    EntityMenuItems.ANNOUNCE,
    EntityMenuItems.LINK_VERSION,
    EntityMenuItems.CHANGE_HISTORY,
]);

/**
 * Definition of the DataHub Dataset entity.
 */
/**
 * Sources (warehouse tables a transformation tool reads but doesn't build) that a feature flag
 * merges into their warehouse sibling in lineage. dbt and SQLMesh both type them 'Source'.
 */
const MERGED_SOURCES_IN_LINEAGE: {
    platformUrn: string;
    flag: 'hideDbtSourceInLineage' | 'hideSqlmeshSourceInLineage';
}[] = [
    { platformUrn: DBT_URN, flag: 'hideDbtSourceInLineage' },
    { platformUrn: SQLMESH_URN, flag: 'hideSqlmeshSourceInLineage' },
];

export class DatasetEntity implements Entity<Dataset> {
    type: EntityType = EntityType.Dataset;

    icon = (fontSize?: number, styleType?: IconStyleType, color?: string) => {
        if (styleType === IconStyleType.SVG) {
            return <path d="M2 4v16h20V4zm2 2h16v5H4zm0 12v-5h4v5zm6 0v-5h10v5z" fill="currentColor" />;
        }
        return (
            <Table
                className={TYPE_ICON_CLASS_NAME}
                size={fontSize || 14}
                color={color || 'currentColor'}
                weight={styleType === IconStyleType.HIGHLIGHT ? 'fill' : 'regular'}
            />
        );
    };

    isSearchEnabled = () => true;

    appconfig = useAppConfig;

    isBrowseEnabled = () => true;

    isLineageEnabled = () => true;

    getAutoCompleteFieldName = () => 'name';

    getGraphName = () => 'dataset';

    getPathName = () => this.getGraphName();

    getEntityName = () => i18next.t('entity.types:dataset.name');

    getCollectionName = () => i18next.t('entity.types:dataset.namePlural');

    useEntityQuery = useGetDatasetQuery;

    renderProfile = (urn: string) => (
        <EntityProfile
            urn={urn}
            entityType={EntityType.Dataset}
            useEntityQuery={useGetDatasetQuery}
            useUpdateQuery={useUpdateDatasetMutation}
            getOverrideProperties={this.getOverridePropertiesFromEntity}
            headerDropdownItems={headerDropdownItems}
            subHeader={{
                component: DatasetStatsSummarySubHeader,
            }}
            tabs={this.getProfileTabs()}
            sidebarSections={this.getSidebarSections()}
            sidebarTabs={this.getSidebarTabs()}
        />
    );

    getProfileTabs = (): EntityTab[] => {
        const showSummaryTab = useShowDatasetSummaryPage();
        return [
            ...(showSummaryTab
                ? [
                      {
                          name: i18next.t('entity.types:tab.summary'),
                          path: EntityTabPath.SUMMARY,
                          component: SummaryTab,
                          icon: SUMMARY_TAB_ICON,
                      },
                  ]
                : []),
            {
                name: i18next.t('common.labels:columns'),
                path: EntityTabPath.COLUMNS,
                component: SchemaTab,
                icon: Layout,
                getCount: useGetColumnTabCount,
            },
            {
                name: i18next.t('entity.types:dataset.viewDefinitionTab'),
                path: EntityTabPath.VIEW_DEFINITION,
                component: ViewDefinitionTab,
                icon: Code,
                display: {
                    // Presence of viewProperties (not .logic) reflects whether this dataset is a
                    // view at all -- materialized/language are always populated when it is, but
                    // .logic/.formattedLogic are null when the actor lacks VIEW_ENTITY_QUERIES,
                    // and the tab must stay visible/enabled either way so it can show the
                    // no-permission message inside instead of disappearing.
                    visible: (_, dataset: GetDatasetQuery) =>
                        !!dataset?.dataset?.viewProperties ||
                        !!dataset?.dataset?.subTypes?.typeNames
                            ?.map((t) => t.toLocaleLowerCase())
                            .includes(SUBTYPES.VIEW.toLocaleLowerCase()),
                    enabled: (_, dataset: GetDatasetQuery) => !!dataset?.dataset?.viewProperties,
                },
            },
            ...(!showSummaryTab
                ? [
                      {
                          name: i18next.t('entity.types:tab.documentation'),
                          path: EntityTabPath.DOCUMENTATION,
                          component: DocumentationTab,
                          icon: File,
                      },
                  ]
                : []),
            {
                name: i18next.t('common.actions:preview'),
                path: EntityTabPath.PREVIEW,
                component: EmbedTab,
                icon: Eye,
                display: {
                    visible: (_, dataset: GetDatasetQuery) => !!dataset?.dataset?.embed?.renderUrl,
                    enabled: (_, dataset: GetDatasetQuery) => !!dataset?.dataset?.embed?.renderUrl,
                },
            },
            {
                name: i18next.t('entity.types:tab.lineage'),
                path: EntityTabPath.LINEAGE,
                component: LineageTab,
                icon: TreeStructure,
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
            {
                name: i18next.t('entity.types:tab.properties'),
                path: EntityTabPath.PROPERTIES,
                component: PropertiesTab,
                icon: ListBullets,
                getCount: (_, dataset: GetDatasetQuery) => {
                    const customPropertiesCount = dataset?.dataset?.properties?.customProperties?.length || 0;
                    const visibleStructuredPropertiesCount =
                        dataset?.dataset?.structuredProperties?.properties?.filter(
                            (prop) => !prop.structuredProperty?.settings?.isHidden,
                        ).length || 0;
                    const propertiesCount = customPropertiesCount + visibleStructuredPropertiesCount;
                    return propertiesCount;
                },
            },
            {
                name: i18next.t('entity.types:tab.queries'),
                path: EntityTabPath.QUERIES,
                component: QueriesTab,
                icon: Terminal,
                display: {
                    visible: (_, _1) => true,
                    enabled: (_, _2) => true,
                },
            },
            {
                name: i18next.t('entity.types:dataset.statsTab'),
                path: EntityTabPath.STATS,
                component: StatsTabWrapper,
                icon: ChartLine,
                display: {
                    visible: (_, _1) => true,
                    enabled: (_, dataset: GetDatasetQuery) =>
                        (dataset?.dataset?.latestFullTableProfile?.length || 0) > 0 ||
                        (dataset?.dataset?.latestPartitionProfile?.length || 0) > 0 ||
                        (dataset?.dataset?.usageStats?.buckets?.length || 0) > 0 ||
                        (dataset?.dataset?.operations?.length || 0) > 0,
                },
            },
            {
                name: getQualityTabName(),
                path: EntityTabPath.QUALITY,
                component: AcrylValidationsTab, // Use SaaS specific Validations Tab.
                icon: CheckCircle,
            },
            {
                name: getGovernanceTabName(),
                path: EntityTabPath.GOVERNANCE,
                icon: ShieldCheck,
                component: GovernanceTab,
                getCount: (_, dataset) => {
                    const passingTests = dataset?.dataset?.testResults?.passing || [];
                    const failingTests = dataset?.dataset?.testResults?.failing || [];
                    return passingTests.length + failingTests.length;
                },
            },
            {
                name: i18next.t('entity.types:tab.runs'), // TODO: Rename this to DatasetRunsTab.
                path: EntityTabPath.RUNS,
                component: OperationsTab,
                display: {
                    visible: (_, dataset: GetDatasetQuery) => {
                        return (dataset?.dataset?.runs?.total || 0) > 0;
                    },
                    enabled: (_, dataset: GetDatasetQuery) => {
                        return (dataset?.dataset?.runs?.total || 0) > 0;
                    },
                },
            },
            {
                name: i18next.t('entity.types:tab.incidents'),
                path: EntityTabPath.INCIDENTS,
                icon: Warning,
                component: IncidentTab,
                getCount: (_, dataset) => {
                    return dataset?.dataset?.activeIncidents?.total;
                },
            },
        ];
    };

    getSidebarSections = () => [
        { component: SidebarEntityHeader },
        { component: SidebarDatasetHeaderSection },
        { component: SidebarAboutSection },
        { component: SidebarNotesSection },
        { component: SidebarLogicalSection },
        { component: SidebarLineageSection },
        { component: SidebarOwnerSection },
        { component: SidebarDomainSection },
        { component: SidebarApplicationSection },
        { component: DataProductSection },
        { component: SidebarTagsSection },
        { component: SidebarGlossaryTermsSection },
        {
            component: SidebarSiblingsSection,
            display: {
                visible: (_, dataset: GetDatasetQuery) => !!dataset?.dataset?.siblingsSearch?.total,
            },
        },
        { component: SidebarDatasetViewDefinitionSection },
        { component: SidebarQueryOperationsSection },
        { component: SidebarStructuredProperties },
        { component: StatusSection },
        // {
        //    component: SidebarRecommendationsSection,
        // },
    ];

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
        {
            key: EntitySidebarTabKey.COLUMNS,
            name: i18next.t('common.labels:columns'),
            component: SchemaTab,
            description: i18next.t('entity.types:sidebar.columnsDescription'),
            icon: Columns,
            properties: {
                fullHeight: true,
            },
        },
        {
            key: EntitySidebarTabKey.PROPERTIES,
            name: i18next.t('entity.types:tab.properties'),
            component: PropertiesTab,
            description: i18next.t('entity.types:sidebar.propertiesDescription'),
            icon: ListBullets,
        },
    ];

    #shouldMergeInLineage(dataset?: Dataset | null, flags?: FeatureFlags): boolean {
        // Lineage query must include platform and typeNames on dataset and its sibling
        return MERGED_SOURCES_IN_LINEAGE.some(
            ({ platformUrn, flag }) =>
                !!flags?.[flag] &&
                dataset?.platform?.urn === platformUrn &&
                !!dataset?.subTypes?.typeNames?.includes(SubType.DbtSource),
        );
    }

    getOverridePropertiesFromEntity = (dataset?: Dataset | null, flags?: FeatureFlags): GenericEntityProperties => {
        // if dataset has subTypes filled out, pick the most specific subtype and return it
        const subTypes = dataset?.subTypes;

        const extendedProperties: DatasetProperties | undefined | null = dataset?.properties && {
            ...dataset?.properties,
            qualifiedName: dataset?.properties?.qualifiedName || this.displayName(dataset),
        };

        const firstSibling = dataset?.siblingsSearch?.searchResults?.[0]?.entity as Dataset | undefined;
        const isReplacedBySibling = this.#shouldMergeInLineage(dataset, flags);
        const isSiblingHidden = this.#shouldMergeInLineage(firstSibling, flags);

        const lineageUrn = isReplacedBySibling ? firstSibling?.urn : undefined;
        let lineageSiblingIcon: string | undefined;
        if (isReplacedBySibling) {
            // Swap lineage urn and show as merged with sibling, extra icon is the original entity icon
            lineageSiblingIcon = dataset?.platform?.properties?.logoUrl ?? undefined;
        } else if (isSiblingHidden) {
            // Same lineage urn but show as merged with sibling, extra icon is the sibling's icon
            lineageSiblingIcon = firstSibling?.platform?.properties?.logoUrl ?? undefined;
        }
        return {
            name: dataset && this.displayName(dataset),
            externalUrl: dataset?.properties?.externalUrl,
            entityTypeOverride: subTypes ? capitalizeFirstLetterOnly(subTypes.typeNames?.[0]) : '',
            properties: extendedProperties,
            lineageUrn,
            lineageSiblingIcon,
        };
    };

    renderPreview = (previewType: PreviewType, data: Dataset) => {
        const genericProperties = this.getGenericEntityProperties(data);
        const platformNames = genericProperties?.siblingPlatforms?.map(
            (platform) => platform.properties?.displayName || capitalizeFirstLetterOnly(platform.name),
        );
        return (
            <Preview
                urn={data.urn}
                data={genericProperties}
                name={this.displayName(data)}
                subtype={getFirstSubType(data)}
                description={data.editableProperties?.description || data.properties?.description}
                platformName={
                    data?.platform?.properties?.displayName || capitalizeFirstLetterOnly(data?.platform?.name)
                }
                platformNames={platformNames}
                platformLogo={data?.platform?.properties?.logoUrl}
                platformLogos={genericProperties?.siblingPlatforms?.map((platform) => platform.properties?.logoUrl)}
                platformInstanceId={data.dataPlatformInstance?.instanceId}
                owners={data.ownership?.owners}
                globalTags={data.globalTags}
                glossaryTerms={data.glossaryTerms}
                container={data.container}
                externalUrl={data.properties?.externalUrl}
                health={data.health}
                headerDropdownItems={headerDropdownItems}
                previewType={previewType}
                browsePaths={data.browsePathV2 || undefined}
            />
        );
    };

    renderSearch = (result: SearchResult) => {
        const data = result.entity as Dataset;
        const genericProperties = this.getGenericEntityProperties(data);
        const platformNames = genericProperties?.siblingPlatforms?.map(
            (platform) => platform.properties?.displayName || capitalizeFirstLetterOnly(platform.name),
        );

        return (
            <Preview
                urn={data.urn}
                data={genericProperties}
                name={this.displayName(data)}
                description={data.editableProperties?.description || data.properties?.description}
                platformName={
                    platformNames?.[0] ||
                    data?.platform?.properties?.displayName ||
                    capitalizeFirstLetterOnly(data?.platform?.name)
                }
                platformLogo={data.platform.properties?.logoUrl}
                platformInstanceId={data.dataPlatformInstance?.instanceId}
                platformNames={platformNames}
                platformLogos={genericProperties?.siblingPlatforms?.map((platform) => platform.properties?.logoUrl)}
                owners={data.ownership?.owners}
                globalTags={data.globalTags}
                deprecation={data.deprecation}
                glossaryTerms={data.glossaryTerms}
                subtype={getFirstSubType(data)}
                container={data.container}
                parentContainers={data.parentContainers}
                snippet={<MatchedFieldList customFieldRenderer={matchedFieldPathsRenderer} />}
                insights={result.insights}
                externalUrl={data.properties?.externalUrl}
                statsSummary={data.statsSummary}
                rowCount={(data as any).lastProfile?.length && (data as any).lastProfile[0].rowCount}
                columnCount={(data as any).lastProfile?.length && (data as any).lastProfile[0].columnCount}
                lastUpdatedMs={getDatasetLastUpdatedMs(
                    (data as any).properties,
                    (data as any).lastOperation?.length && (data as any).lastOperation[0],
                    data,
                )}
                health={data.health}
                degree={(result as any).degree}
                paths={(result as any).paths}
                isOutputPort={isOutputPort(result)}
                headerDropdownItems={headerDropdownItems}
                browsePaths={data.browsePathV2 || undefined}
                previewType={PreviewType.SEARCH}
            />
        );
    };

    renderSearchMatches = (_: SearchResult) => {
        return (
            <>
                <MatchedFieldList customFieldRenderer={matchedFieldPathsRenderer} />
            </>
        );
    };

    getLineageVizConfig = (entity: Dataset) => {
        return {
            urn: entity?.urn,
            name: this.displayName(entity),
            expandedName: entity?.properties?.qualifiedName || this.displayName(entity),
            type: EntityType.Dataset,
            subtype: getFirstSubType(entity) || undefined,
            icon: entity?.platform?.properties?.logoUrl || undefined,
            platform: entity?.platform,
            health: entity?.health || undefined,
            deprecation: entity?.deprecation,
        };
    };

    displayName = (data: Dataset) => {
        return data?.editableProperties?.name || data?.properties?.name || data.name || data.urn;
    };

    createdTime = (data: Dataset) => {
        return data?.properties?.created;
    };

    platformLogoUrl = (data: Dataset) => {
        return data.platform.properties?.logoUrl || undefined;
    };

    getGenericEntityProperties = (data: Dataset, flags?: FeatureFlags) => {
        return getDataForEntityType({
            data,
            entityType: this.type,
            getOverrideProperties: this.getOverridePropertiesFromEntity,
            flags,
        });
    };

    getPlatformProperties = (data: Dataset) => {
        return data?.platform;
    };

    supportedCapabilities = () => {
        return new Set([
            EntityCapabilityType.OWNERS,
            EntityCapabilityType.GLOSSARY_TERMS,
            EntityCapabilityType.TAGS,
            EntityCapabilityType.DOMAINS,
            EntityCapabilityType.DEPRECATION,
            EntityCapabilityType.SOFT_DELETE,
            EntityCapabilityType.DATA_PRODUCTS,
            EntityCapabilityType.TEST,
            EntityCapabilityType.LINEAGE,
            EntityCapabilityType.HEALTH,
            EntityCapabilityType.APPLICATIONS,
            EntityCapabilityType.RELATED_DOCUMENTS,
            EntityCapabilityType.FORMS,
        ]);
    };

    renderEmbeddedProfile = (urn: string) => (
        <EmbeddedProfile
            urn={urn}
            entityType={EntityType.Dataset}
            useEntityQuery={useGetDatasetQuery}
            getOverrideProperties={this.getOverridePropertiesFromEntity}
        />
    );
}
