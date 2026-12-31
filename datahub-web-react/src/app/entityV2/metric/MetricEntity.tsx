import { Sigma } from '@phosphor-icons/react/dist/csr/Sigma';
import i18next from 'i18next';
import React from 'react';

import { Entity, EntityCapabilityType, IconStyleType, PreviewType } from '@app/entityV2/Entity';
import { buildMetricContextParent } from '@app/entityV2/metric/MetricEntity.utils';
import MetricPreview from '@app/entityV2/metric/preview/MetricPreview';
import { EntityMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { TYPE_ICON_CLASS_NAME } from '@app/entityV2/shared/components/subtypes';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import { getDataForEntityType } from '@app/entityV2/shared/containers/profile/entityData';
import {
    DataProductSection,
    EntityProfile,
    LineageTab,
    PropertiesTab,
    SidebarApplicationSection,
    SidebarDomainSection,
    SidebarEntityHeader,
    SidebarGlossaryTermsSection,
    SidebarLineageSection,
    SidebarOwnerSection,
    SidebarStructuredProperties,
    SidebarTagsSection,
    SummaryTab,
} from '@app/entityV2/shared/profileChunks';
import { EntityTab, GenericEntityProperties } from '@app/entityV2/shared/types';

import { useGetMetricQuery } from '@graphql/metric.generated';
import { EntityType, Metric, SearchResult } from '@types';

const headerDropdownItems = new Set([EntityMenuItems.CHANGE_HISTORY, EntityMenuItems.SHARE]);

export class MetricEntity implements Entity<Metric> {
    type: EntityType = EntityType.Metric;

    icon = (fontSize?: number, styleType?: IconStyleType, color?: string) => {
        return (
            <Sigma
                className={TYPE_ICON_CLASS_NAME}
                size={fontSize || 14}
                color={color || 'currentColor'}
                weight={styleType === IconStyleType.HIGHLIGHT ? 'fill' : 'regular'}
            />
        );
    };

    isSearchEnabled = () => true;

    isBrowseEnabled = () => false;

    isLineageEnabled = () => true;

    getAutoCompleteFieldName = () => 'name';

    getPathName = () => 'metric';

    getEntityName = () => i18next.t('entity.types:metric.name', 'Metric');

    getCollectionName = () => i18next.t('entity.types:metric.namePlural', 'Metrics');

    useEntityQuery = useGetMetricQuery;

    renderProfile = (urn: string) => (
        <EntityProfile
            urn={urn}
            entityType={EntityType.Metric}
            useEntityQuery={useGetMetricQuery as any}
            headerDropdownItems={headerDropdownItems}
            tabs={this.getProfileTabs()}
            sidebarSections={this.getSidebarSections()}
            getOverrideProperties={this.getOverridePropertiesFromEntity}
        />
    );

    getSidebarSections = () => [
        {
            component: SidebarEntityHeader,
        },
        {
            component: SidebarLineageSection,
        },
        {
            component: SidebarOwnerSection,
        },
        {
            component: SidebarTagsSection,
        },
        {
            component: SidebarGlossaryTermsSection,
        },
        {
            component: SidebarDomainSection,
        },
        {
            component: SidebarApplicationSection,
        },
        {
            component: DataProductSection,
        },
        {
            component: SidebarStructuredProperties,
        },
    ];

    getProfileTabs = (): EntityTab[] => {
        return [
            {
                name: i18next.t('entity.types:tab.summary'),
                path: EntityTabPath.SUMMARY,
                component: SummaryTab,
                properties: {
                    hideEditDescription: true,
                },
            },
            {
                name: i18next.t('entity.types:tab.lineage'),
                path: EntityTabPath.LINEAGE,
                component: LineageTab,
            },
            {
                name: i18next.t('entity.types:tab.properties', 'Properties'),
                path: EntityTabPath.PROPERTIES,
                component: PropertiesTab,
            },
        ];
    };

    renderPreview = (previewType: PreviewType, data: Metric) => {
        const genericProperties = this.getGenericEntityProperties(data);
        return (
            <MetricPreview
                urn={data.urn}
                data={genericProperties}
                name={this.displayName(data)}
                description={data?.info?.description}
                owners={data?.ownership?.owners}
                globalTags={data?.tags}
                glossaryTerms={data?.glossaryTerms}
                domain={data?.domain?.domain}
                deprecation={data?.deprecation}
                headerDropdownItems={headerDropdownItems}
                previewType={previewType}
            />
        );
    };

    renderSearch = (result: SearchResult) => {
        const data = result.entity as Metric;
        const genericProperties = this.getGenericEntityProperties(data);
        return (
            <MetricPreview
                urn={data.urn}
                data={genericProperties}
                name={this.displayName(data)}
                description={data?.info?.description}
                owners={data?.ownership?.owners}
                globalTags={data?.tags}
                glossaryTerms={data?.glossaryTerms}
                domain={data?.domain?.domain}
                degree={(result as any).degree}
                paths={(result as any).paths}
                deprecation={data?.deprecation}
                headerDropdownItems={headerDropdownItems}
                previewType={PreviewType.SEARCH}
            />
        );
    };

    displayName = (data: Metric) => {
        return data?.info?.name || data?.id || data?.urn;
    };

    createdTime = (data: Metric) => {
        return data?.info?.created?.time;
    };

    getLineageVizConfig = (entity: Metric) => {
        return {
            urn: entity?.urn,
            name: entity?.info?.name || entity?.id || entity?.urn,
            type: EntityType.Metric,
            platform: entity?.platform,
            deprecation: entity?.deprecation,
            upstreamSchemaFieldUrns: entity?.metricUpstreams?.fieldUpstreams?.map((edge) => edge.destination.urn),
        };
    };

    getOverridePropertiesFromEntity = (data: Metric): GenericEntityProperties => {
        return {
            name: data?.info?.name,
            properties: {
                description: data?.info?.description ?? undefined,
            },
            parent: buildMetricContextParent(data),
        };
    };

    getGenericEntityProperties = (data: Metric) => {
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
            EntityCapabilityType.DATA_PRODUCTS,
            EntityCapabilityType.APPLICATIONS,
            EntityCapabilityType.LINEAGE,
            EntityCapabilityType.RELATED_DOCUMENTS,
        ]);
    };

    getGraphName = () => 'metric';
}
