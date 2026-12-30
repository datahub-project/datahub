import { QueryHookOptions, QueryResult } from '@apollo/client';
import React from 'react';

import DefaultEntity from '@app/entityV2/DefaultEntity';
import { Entity, EntityCapabilityType, EntityMenuActions, IconStyleType, PreviewType } from '@app/entityV2/Entity';
import PreviewContext, { PreviewContextProps } from '@app/entityV2/shared/PreviewContext';
import { GLOSSARY_ENTITY_TYPES } from '@app/entityV2/shared/constants';
import { EntitySidebarSection, EntitySidebarTab, GenericEntityProperties } from '@app/entityV2/shared/types';
import { dictToQueryStringParams, getFineGrainedLineageWithSiblings, urlEncodeUrn } from '@app/entityV2/shared/utils';
import {
    FetchedEntity,
    FetchedEntityV2,
    FetchedEntityV2Relationship,
    LineageAsset,
    LineageAssetType,
} from '@app/lineageV3/types';
import { downgradeV2FieldPath } from '@app/lineageV3/utils/downgradeV2FieldPath';
import { SearchResultProvider } from '@app/search/context/SearchResultContext';
import { FeatureFlags } from '@src/appConfigContext';

import { EntityLineageV2Fragment, LineageSchemaFieldFragment } from '@graphql/lineage.generated';
import { DataPlatform, Entity as EntityInterface, EntityType, Exact, SearchResult } from '@types';

function validatedGet<K, V>(key: K, map: Map<K, V>, def: V): V {
    if (map.has(key)) {
        return map.get(key) as V;
    }
    return def;
}

/**
 * Serves as a singleton registry for all DataHub entities to appear on the frontend.
 */
export default class EntityRegistry {
    entities: Array<Entity<any>> = new Array<Entity<any>>();

    entityTypeToEntity: Map<EntityType, Entity<any>> = new Map<EntityType, Entity<any>>();

    collectionNameToEntityType: Map<string, EntityType> = new Map<string, EntityType>();

    pathNameToEntityType: Map<string, EntityType> = new Map<string, EntityType>();

    graphNameToEntityType: Map<string, EntityType> = new Map<string, EntityType>();

    register(entity: Entity<any>) {
        this.entities.push(entity);
        this.entityTypeToEntity.set(entity.type, entity);
        this.collectionNameToEntityType.set(entity.getCollectionName(), entity.type);
        this.pathNameToEntityType.set(entity.getPathName(), entity.type);
        this.graphNameToEntityType.set(entity.getGraphName(), entity.type);
    }

    getEntity(type: EntityType): Entity<any> {
        return validatedGet(type, this.entityTypeToEntity, DefaultEntity);
    }

    hasEntity(type: EntityType): boolean {
        return this.entityTypeToEntity.has(type);
    }

    getEntities(): Array<Entity<any>> {
        return this.entities;
    }

    getEntitiesForSearchRoutes(): Array<Entity<any>> {
        return this.entities.filter(
            (entity) => !GLOSSARY_ENTITY_TYPES.includes(entity.type) && entity.type !== EntityType.Domain,
        );
    }

    getNonGlossaryEntities(): Array<Entity<any>> {
        return this.entities.filter((entity) => !GLOSSARY_ENTITY_TYPES.includes(entity.type));
    }

    getGlossaryEntities(): Array<Entity<any>> {
        return this.entities.filter((entity) => GLOSSARY_ENTITY_TYPES.includes(entity.type));
    }

    getSearchEntityTypes(): Array<EntityType> {
        return this.entities.filter((entity) => entity.isSearchEnabled()).map((entity) => entity.type);
    }

    getDefaultSearchEntityType(): EntityType {
        return this.entities[0].type;
    }

    getBrowseEntityTypes(): Array<EntityType> {
        return this.entities.filter((entity) => entity.isBrowseEnabled()).map((entity) => entity.type);
    }

    getLineageEntityTypes(): Array<EntityType> {
        return this.entities.filter((entity) => entity.isLineageEnabled()).map((entity) => entity.type);
    }

    getIcon(type: EntityType, fontSize?: number, styleType?: IconStyleType, color?: string): JSX.Element {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.icon(fontSize, styleType || IconStyleType.TAB_VIEW, color);
    }

    getCollectionName(type: EntityType): string {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.getCollectionName();
    }

    getEntityName(type: EntityType): string | undefined {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.getEntityName?.();
    }

    getTypeFromCollectionName(name: string): EntityType {
        return validatedGet(name, this.collectionNameToEntityType, DefaultEntity.type);
    }

    getPathName(type: EntityType): string {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.getPathName();
    }

    getEntityUrl(type: EntityType, urn: string, params?: Record<string, string | boolean>): string {
        return `/${this.getPathName(type)}/${urlEncodeUrn(urn)}${params ? `?${dictToQueryStringParams(params)}` : ''}`;
    }

    getTypeFromPathName(pathName: string): EntityType {
        return validatedGet(pathName, this.pathNameToEntityType, DefaultEntity.type);
    }

    getTypeOrDefaultFromPathName(pathName: string, def?: EntityType): EntityType | undefined {
        return validatedGet(pathName, this.pathNameToEntityType, def);
    }

    renderProfile(type: EntityType, urn: string): JSX.Element {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.renderProfile(urn);
    }

    renderPreview<T>(
        entityType: EntityType,
        type: PreviewType,
        data: T,
        actions?: EntityMenuActions,
        extraContext?: PreviewContextProps,
    ): JSX.Element {
        const entity = validatedGet(entityType, this.entityTypeToEntity, DefaultEntity);
        const previewData = entity.getGenericEntityProperties(data);
        return (
            <PreviewContext.Provider value={{ previewData, previewType: type, ...extraContext }}>
                {entity.renderPreview(type, data, actions)}
            </PreviewContext.Provider>
        );
    }

    renderSearchResult(type: EntityType, searchResult: SearchResult): JSX.Element {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        const previewData = entity.getGenericEntityProperties(searchResult.entity);
        return (
            <SearchResultProvider searchResult={searchResult}>
                <PreviewContext.Provider value={{ previewData, previewType: PreviewType.SEARCH }}>
                    {entity.renderSearch(searchResult)}
                </PreviewContext.Provider>
            </SearchResultProvider>
        );
    }

    renderSearchMatches(type: EntityType, searchResult: SearchResult): JSX.Element {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return (
            <SearchResultProvider searchResult={searchResult}>
                {entity?.renderSearchMatches?.(searchResult) || <></>}
            </SearchResultProvider>
        );
    }

    renderBrowse<T>(type: EntityType, data: T): JSX.Element {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.renderPreview(PreviewType.BROWSE, data);
    }

    // render the regular profile if embedded profile doesn't exist. Compact context should be set to true.
    renderEmbeddedProfile(type: EntityType, urn: string): JSX.Element {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.renderEmbeddedProfile ? entity.renderEmbeddedProfile(urn) : entity.renderProfile(urn);
    }

    getLineageVizConfig<T>(type: EntityType, data: T): FetchedEntity {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        const genericEntityProperties = this.getGenericEntityProperties(type, data);
        // combine fineGrainedLineages from this node as well as its siblings
        const fineGrainedLineages = getFineGrainedLineageWithSiblings(
            genericEntityProperties,
            (t: EntityType, d: EntityInterface) => this.getGenericEntityProperties(t, d),
        );
        return {
            ...entity.getLineageVizConfig?.(data),
            downstreamChildren: genericEntityProperties?.downstream?.relationships
                ?.filter((relationship) => relationship.entity)
                ?.map((relationship) => ({
                    entity: relationship.entity as EntityInterface,
                    type: (relationship.entity as EntityInterface).type,
                })),
            downstreamRelationships: genericEntityProperties?.downstream?.relationships?.filter(
                (relationship) => relationship.entity,
            ),
            numDownstreamChildren:
                (genericEntityProperties?.downstream?.total || 0) -
                (genericEntityProperties?.downstream?.filtered || 0),
            upstreamChildren: genericEntityProperties?.upstream?.relationships
                ?.filter((relationship) => relationship.entity)
                ?.map((relationship) => ({
                    entity: relationship.entity as EntityInterface,
                    type: (relationship.entity as EntityInterface).type,
                })),
            upstreamRelationships: genericEntityProperties?.upstream?.relationships?.filter(
                (relationship) => relationship.entity,
            ),
            numUpstreamChildren:
                (genericEntityProperties?.upstream?.total || 0) - (genericEntityProperties?.upstream?.filtered || 0),
            status: genericEntityProperties?.status,
            siblingPlatforms: genericEntityProperties?.siblingPlatforms,
            fineGrainedLineages,
            siblings: genericEntityProperties?.siblings,
            schemaMetadata: genericEntityProperties?.schemaMetadata,
            inputFields: genericEntityProperties?.inputFields,
            canEditLineage: genericEntityProperties?.privileges?.canEditLineage,
        } as FetchedEntity;
    }

    getLineageVizConfigV2<T>(type: EntityType, data: T, flags?: FeatureFlags): FetchedEntityV2 | null {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        const genericEntityProperties = this.getGenericEntityProperties(type, data, flags);
        if (!genericEntityProperties || !entity.getLineageVizConfig) return null;

        const reversedBrowsePath = genericEntityProperties.browsePathV2?.path?.slice();
        reversedBrowsePath?.reverse();
        const containers = genericEntityProperties?.parentContainers?.containers?.length
            ? genericEntityProperties?.parentContainers?.containers
                  ?.map((p) => this.getGenericEntityProperties(p.type, p))
                  .filter((p): p is GenericEntityProperties => !!p)
            : reversedBrowsePath
                  ?.map((p) => (p.entity ? this.getGenericEntityProperties(p.entity.type, p.entity) : { name: p.name }))
                  .filter((p): p is GenericEntityProperties => !!p);

        // Downgrade field paths in fine-grained lineages for v1/v2 compatibility
        const rawFineGrainedLineages =
            genericEntityProperties?.fineGrainedLineages ||
            genericEntityProperties?.inputOutput?.fineGrainedLineages ||
            [];
        const fineGrainedLineages = rawFineGrainedLineages.map((lineage) => ({
            ...lineage,
            upstreams: lineage.upstreams?.map((upstream) => ({
                ...upstream,
                path: downgradeV2FieldPath(upstream.path),
            })),
            downstreams: lineage.downstreams?.map((downstream) => ({
                ...downstream,
                path: downgradeV2FieldPath(downstream.path),
            })),
        }));

        return {
            ...entity.getLineageVizConfig(data),
            containers,
            fineGrainedLineages,
            numDownstreamChildren:
                (genericEntityProperties.downstream?.total || 0) - (genericEntityProperties.downstream?.filtered || 0),
            numUpstreamChildren:
                (genericEntityProperties.upstream?.total || 0) - (genericEntityProperties.upstream?.filtered || 0),
            downstreamRelationships: genericEntityProperties.downstream?.relationships
                ?.map((r) => ({ ...r, urn: r.entity?.urn }))
                .filter((r): r is FetchedEntityV2Relationship => !!r.urn),
            upstreamRelationships: genericEntityProperties.upstream?.relationships
                ?.map((r) => ({ ...r, urn: r.entity?.urn }))
                .filter((r): r is FetchedEntityV2Relationship => !!r.urn), // TODO: Clean up redundant values
            // Entity types that don't expose an `exists` field in GraphQL leave this undefined.
            // Default those to true so they aren't treated as ghost entities and filtered out of
            // the lineage graph. Types that do fetch `exists` keep their real boolean, so removed
            // entities stay hidden.
            exists: genericEntityProperties.exists ?? true,
            health: genericEntityProperties.health ?? undefined,
            status: genericEntityProperties.status ?? undefined,
            schemaMetadata: genericEntityProperties.schemaMetadata ?? undefined,
            inputFields: genericEntityProperties.inputFields ?? undefined,
            canEditLineage: genericEntityProperties.privileges?.canEditLineage ?? undefined,
            lineageSiblingIcon: genericEntityProperties?.lineageSiblingIcon,
            siblingUrns: genericEntityProperties.siblingsSearch?.searchResults
                ?.filter((result) => result.entity.type === EntityType.Dataset)
                .map((result) => result.entity.urn),
            isPrimarySibling: genericEntityProperties.siblings?.isPrimary ?? undefined,
            structuredProperties: genericEntityProperties.structuredProperties ?? undefined,
            versionProperties: genericEntityProperties.versionProperties ?? undefined,
            genericEntityProperties,
        };
    }

    getLineageAssets(type: EntityType, data: EntityLineageV2Fragment): Map<string, LineageAsset> | undefined {
        // TODO: Fold into entity registry?
        const fields = getSchemaFields(data, this.getGenericEntityProperties(type, data));
        if (fields) {
            return new Map(
                fields.map((field) => {
                    const name = downgradeV2FieldPath(field.fieldPath);
                    // Note: counts are not seeded from `lineageFeatures` -- they are rarely
                    // computed for schema fields and go stale; `useFetchColumnCounts` fetches
                    // live counts on hover instead
                    const value: LineageAsset = {
                        name,
                        type: LineageAssetType.Column,
                        dataType: field.type,
                        nativeDataType: field.nativeDataType,
                    };
                    return [name, value];
                }),
            );
        }
        return undefined;
    }

    getDisplayName<T>(type: EntityType, data: T): string {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.displayName(data);
    }

    getCreatedTime<T>(type: EntityType, data: T): number | undefined | null {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.createdTime?.(data);
    }

    getSidebarTabs(type: EntityType): EntitySidebarTab[] {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.getSidebarTabs ? entity.getSidebarTabs() : [];
    }

    getSidebarSections(type: EntityType): EntitySidebarSection[] {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.getSidebarSections ? entity.getSidebarSections() : [];
    }

    getGenericEntityProperties<T>(type: EntityType, data: T, flags?: FeatureFlags): GenericEntityProperties | null {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.getGenericEntityProperties(data, flags);
    }

    getSupportedEntityCapabilities(type: EntityType): Set<EntityCapabilityType> {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.supportedCapabilities();
    }

    getTypesWithSupportedCapabilities(capability: EntityCapabilityType): Set<EntityType> {
        return new Set(
            this.getEntities()
                .filter((entity) => entity.supportedCapabilities().has(capability))
                .map((entity) => entity.type),
        );
    }

    getCustomCardUrlPath(type: EntityType): string | undefined {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.getCustomCardUrlPath?.() as string | undefined;
    }

    getTypeFromGraphName(name: string): EntityType | undefined {
        return this.graphNameToEntityType.get(name);
    }

    getGraphNameFromType(type: EntityType): string {
        return validatedGet(type, this.entityTypeToEntity, DefaultEntity).getGraphName();
    }

    getEntityQuery(type: EntityType):
        | ((
              baseOptions: QueryHookOptions<
                  any,
                  Exact<{
                      urn: string;
                  }>
              >,
          ) => QueryResult<
              any,
              Exact<{
                  urn: string;
              }>
          >)
        | undefined {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.useEntityQuery;
    }

    /**
     * Converts an EntityType enum value to camelCase string representation.
     * e.g. EntityType.DataPlatform (DATA_PLATFORM) -> 'dataPlatform'
     */
    getEntityTypeAsCamelCase(type: EntityType): string {
        return type
            .toLowerCase()
            .split('_')
            .map((word, index) => (index === 0 ? word : word.charAt(0).toUpperCase() + word.slice(1)))
            .join('');
    }

    /**
     * Gets all search entity types converted to camelCase strings.
     * Useful for comparing with backend data that uses camelCase entity names.
     */
    getSearchEntityTypesAsCamelCase(): Array<string> {
        return this.getSearchEntityTypes().map((entityType) => this.getEntityTypeAsCamelCase(entityType));
    }

    /**
     * Utility method to safely extract the first subtype from entity data
     * @param data The entity data that may contain subTypes
     * @returns The first subtype name or undefined if not available
     */
    getFirstSubType(data?: { subTypes?: { typeNames?: string[] | null } | null } | null): string | undefined {
        return data?.subTypes?.typeNames?.[0];
    }

    getPlatformProperties<T>(type: EntityType, data: T): DataPlatform | null | undefined {
        const entity = validatedGet(type, this.entityTypeToEntity, DefaultEntity);
        return entity.getPlatformProperties?.(data);
    }
}

function getSchemaFields(
    data: EntityLineageV2Fragment,
    genericEntityProperties: GenericEntityProperties | null,
): LineageSchemaFieldFragment[] | undefined {
    if (data?.__typename === 'Dataset') {
        return data?.schemaMetadata?.fields;
    }
    if (data?.__typename === 'Chart') {
        return data?.inputFields?.fields
            ?.map((field) => field?.schemaField)
            .filter((field): field is LineageSchemaFieldFragment => !!field);
    }
    return genericEntityProperties?.schemaMetadata?.fields;
}
