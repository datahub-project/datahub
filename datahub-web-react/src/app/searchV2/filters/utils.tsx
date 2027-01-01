import { Folder } from '@phosphor-icons/react/dist/csr/Folder';
import i18next from 'i18next';
import React, { useCallback, useLayoutEffect, useState } from 'react';
import styled from 'styled-components';

import { Avatar } from '@components/components/Avatar';
import { AvatarType } from '@components/components/AvatarStack/types';

import { IconStyleType } from '@app/entityV2/Entity';
import { getSubTypeIcon } from '@app/entityV2/shared/components/subtypes';
import { DomainColoredIcon } from '@app/entityV2/shared/links/DomainColoredIcon';
import { TagColor } from '@app/searchV2/filters/FilterOption';
import { FACETS_TO_ENTITY_TYPES } from '@app/searchV2/filters/constants';
import { ALL_FILTER_FIELDS } from '@app/searchV2/filters/field/fields';
import { convertBackendToFrontendOperatorType } from '@app/searchV2/filters/operator/operator';
import {
    FieldType,
    FilterField,
    FilterOperatorType,
    FilterOptionType,
    FilterPredicate,
    FilterValueOption,
} from '@app/searchV2/filters/types';
import {
    BOOLEAN_FIELDS,
    BROWSE_PATH_V2_FILTER_NAME,
    CONTAINER_FILTER_NAME,
    DATA_PLATFORM_INSTANCE_FILTER_NAME,
    DOMAINS_FILTER_NAME,
    ENTITY_FIELDS,
    ENTITY_FILTER_NAME,
    ENTITY_SUB_TYPE_FILTER_NAME,
    ENTITY_TYPE_FIELDS,
    FIELD_GLOSSARY_TERMS_FILTER_NAME,
    FIELD_TAGS_FILTER_NAME,
    FIELD_TO_LABEL,
    FILTER_DELIMITER,
    GLOSSARY_TERMS_FILTER_NAME,
    LAST_MODIFIED_FILTER_NAME,
    LEGACY_ENTITY_FILTER_NAME,
    OWNERS_FILTER_NAME,
    PARENT_DOCUMENT_FILTER_NAME,
    PLATFORM_FILTER_NAME,
    PROPOSED_GLOSSARY_TERMS_FILTER_NAME,
    PROPOSED_SCHEMA_GLOSSARY_TERMS_FILTER_NAME,
    PROPOSED_SCHEMA_TAGS_FILTER_NAME,
    PROPOSED_TAGS_FILTER_NAME,
    STRUCTURED_PROPERTIES_FILTER_NAME,
    TAGS_FILTER_NAME,
    TEXT_FIELDS,
    TYPE_NAMES_FILTER_NAME,
    UNIT_SEPARATOR,
} from '@app/searchV2/utils/constants';
import { getEnvironmentLabel } from '@app/sharedV2/customFabricType/customFabricType.utils';
import getTypeIcon from '@app/sharedV2/icons/getTypeIcon';
import LogicalPlatformDefaultIcon from '@app/sharedV2/logical/LogicalPlatformDefaultIcon';
import { stripMarkdown } from '@app/sharedV2/stripMarkdown';
import { capitalizeFirstLetterOnly } from '@app/sharedV2/textUtil';
import {
    DATE_TYPE_URN,
    NUMBER_TYPE_URN,
    RICH_TEXT_TYPE_URN,
    STRING_TYPE_URN,
    URN_TYPE_URN,
} from '@src/app/sharedV2/constants';
import { useEntityRegistry } from '@src/app/useEntityRegistry';
import { EntityRegistry } from '@src/entityRegistryContext';
import dayjs from '@utils/dayjs';

import { GetAutoCompleteMultipleResultsQuery } from '@graphql/search.generated';
import {
    AggregationMetadata,
    CorpGroup,
    CorpUser,
    DataPlatform,
    DataPlatformInstance,
    Document,
    Domain,
    Entity,
    EntityType,
    FacetFilterInput,
    FacetMetadata,
    FilterOperator,
    GlossaryTerm,
    StructuredPropertyEntity,
    Tag,
} from '@types';

// either adds or removes selectedFilterValues to/from activeFilters for a given filterField
function getDefaultFilterCondition(filterField: string): FilterOperator | undefined {
    if (filterField === LAST_MODIFIED_FILTER_NAME) {
        return FilterOperator.GreaterThan;
    }
    if (
        filterField === DOMAINS_FILTER_NAME ||
        filterField === CONTAINER_FILTER_NAME ||
        filterField === PARENT_DOCUMENT_FILTER_NAME
    ) {
        return FilterOperator.DescendantsIncl;
    }
    return undefined;
}

/**
 * Picks the backend condition to use when a brand-new filter is created for a field. Mirrors the
 * field type's natural default: date fields use GreaterThan, free-form TEXT fields use CONTAINS, and
 * everything else falls back to the backend default (EQUAL). Without this, the "More" menu created
 * every filter with no condition, so a free-form text property (e.g. a UUID) applied as an exact
 * EQUAL match and partial values never matched.
 */
function getNewFilterCondition(filterField: string, availableFilters: FacetMetadata[]): FilterOperator | undefined {
    const defaultCondition = getDefaultFilterCondition(filterField);
    if (defaultCondition !== undefined) {
        return defaultCondition;
    }
    const field = getKnownFilterField(filterField) || getDynamicFilterField(filterField, availableFilters);
    return field.type === FieldType.TEXT ? FilterOperator.Contain : undefined;
}

export function getNewFilters(
    filterField: string,
    activeFilters: FacetFilterInput[],
    selectedFilterValues: string[],
    availableFilters: FacetMetadata[] = [],
): FacetFilterInput[] {
    if (activeFilters.find((activeFilter) => activeFilter.field === filterField)) {
        return activeFilters
            .map((f) => (f.field === filterField ? { ...f, values: selectedFilterValues } : f))
            .filter((f) => !(f.values?.length === 0));
    }

    return [
        ...activeFilters,
        {
            field: filterField,
            values: selectedFilterValues,
            // TODO: Define on filter field instead
            condition: getNewFilterCondition(filterField, availableFilters),
        },
    ].filter((f) => !(f.values?.length === 0));
}

export function isFilterOptionSelected(selectedFilterOptions: FilterOptionType[], filterValue: string) {
    const parentFilterValues = filterValue.includes(FILTER_DELIMITER)
        ? filterValue.split(FILTER_DELIMITER).slice(0, -1)
        : [];
    return !!selectedFilterOptions.find(
        (option) => option.value === filterValue || parentFilterValues.includes(option.value),
    );
}

export function isAnyOptionSelected(selectedFilterOptions: FilterOptionType[], filterValues?: string[]) {
    return selectedFilterOptions.some((option) => filterValues?.some((filterValue) => filterValue === option.value));
}

export function getFilterEntity(filterField: string, filterValue: string, availableFilters: FacetMetadata[] | null) {
    return (
        availableFilters
            ?.find((facet) => facet.field === filterField)
            ?.aggregations.find((agg) => agg.value === filterValue)?.entity || null
    );
}

export const PlatformIcon = styled.img<{ size?: number }>`
    max-height: ${(props) => (props.size ? props.size : 12)}px;
    width: auto;
    object-fit: contain;
    background-color: transparent;
`;

function getDataPlatformInstanceIconAndLabel(
    filterEntity: Entity | null,
    entityRegistry: EntityRegistry,
    size?: number,
) {
    let icon: React.ReactNode = null;
    let label: string | null = null;
    const logoUrl = (filterEntity as DataPlatformInstance)?.platform?.properties?.logoUrl;
    icon = logoUrl ? (
        <PlatformIcon src={logoUrl} size={size} />
    ) : (
        entityRegistry.getIcon(EntityType.DataPlatform, size || 12, IconStyleType.ACCENT)
    );
    label = (filterEntity as DataPlatformInstance).instanceId
        ? (filterEntity as DataPlatformInstance).instanceId
        : (filterEntity as DataPlatformInstance).urn;

    return { icon, label };
}

export function getLastBrowseEntryFromFilterValue(filterValue: string) {
    const browseEntries = filterValue.split(UNIT_SEPARATOR);
    return browseEntries[browseEntries.length - 1] || '';
}

const SubTypeIcon = styled.span`
    display: inline-flex;
    color: ${(props) => props.theme.colors.icon};
`;

// The label the Type filter shows for a subtype, e.g. "Databases" for "Database".
export function getSubTypeLabel(subType: string): string | undefined {
    return capitalizeFirstLetterOnly(i18next.t('search:filters.pluralizedTypeLabel', { type: subType }));
}

function getEntitySubtypeFilterIconAndLabel(filterValue: string, entityRegistry: EntityRegistry, size?: number) {
    let icon: React.ReactNode;
    let label: string | undefined;

    // If this includes a delimiter, it is a subType
    if (filterValue.includes(FILTER_DELIMITER)) {
        const [type, subType] = filterValue.split(FILTER_DELIMITER);
        label = getSubTypeLabel(subType);
        icon = <SubTypeIcon>{getTypeIcon(entityRegistry, type as EntityType, subType, false, size || 12)}</SubTypeIcon>;
    } else {
        icon = entityRegistry.getIcon(filterValue as EntityType, size || 12, IconStyleType.ACCENT);
        label = entityRegistry.getCollectionName(filterValue.toUpperCase() as EntityType);
    }

    return { icon, label };
}

function getFilterWithEntityIconAndLabel(
    filterValue: string,
    entityRegistry: EntityRegistry,
    filterEntity: Entity,
    size?: number,
) {
    let icon: React.ReactNode = null;
    let label: string | undefined;

    if (filterEntity.type === EntityType.DataPlatformInstance) {
        const { icon: newIcon, label: newLabel } = getDataPlatformInstanceIconAndLabel(
            filterEntity,
            entityRegistry,
            size,
        );
        icon = newIcon;
        label = newLabel;
    } else if (filterEntity.type === EntityType.CustomFabricType) {
        label = getEnvironmentLabel(filterValue, filterEntity);
    } else if (entityRegistry.hasEntity(filterEntity.type)) {
        icon = entityRegistry.getIcon(filterEntity.type, size || 12, IconStyleType.ACCENT);
        label = entityRegistry.getDisplayName(filterEntity.type, filterEntity);
    } else {
        label = filterValue;
    }

    return { icon, label };
}

export function getFilterIconAndLabel(
    filterField: string,
    filterValue: string,
    entityRegistry: EntityRegistry,
    filterEntity: Entity | null,
    size?: number,
    filterLabelOverride?: string | null,
) {
    let icon: React.ReactNode = null;
    let label: string | undefined;

    if (filterField === ENTITY_FILTER_NAME || filterField === LEGACY_ENTITY_FILTER_NAME) {
        icon = entityRegistry.getIcon(filterValue as EntityType, size || 12, IconStyleType.ACCENT);
        label = entityRegistry.getCollectionName(filterValue.toUpperCase() as EntityType);
    } else if (filterField === ENTITY_SUB_TYPE_FILTER_NAME) {
        const { icon: newIcon, label: newLabel } = getEntitySubtypeFilterIconAndLabel(
            filterValue,
            entityRegistry,
            size,
        );
        icon = newIcon;
        label = newLabel;
    } else if (filterField === TYPE_NAMES_FILTER_NAME) {
        icon = getSubTypeIcon(filterValue);
        label = getSubTypeLabel(filterValue);
    } else if (filterField === PLATFORM_FILTER_NAME) {
        const logoUrl = (filterEntity as DataPlatform)?.properties?.logoUrl;
        if (logoUrl) {
            icon = <PlatformIcon src={logoUrl} size={size} />;
        } else if ((filterEntity as DataPlatform)?.properties?.logical) {
            icon = <LogicalPlatformDefaultIcon size={size} />;
        } else {
            icon = entityRegistry.getIcon(EntityType.DataPlatform, size || 12, IconStyleType.ACCENT);
        }
        label = filterEntity ? entityRegistry.getDisplayName(EntityType.DataPlatform, filterEntity) : filterValue;
    } else if (filterField === BROWSE_PATH_V2_FILTER_NAME) {
        icon = <Folder size={size} weight="fill" />;
        label = getLastBrowseEntryFromFilterValue(filterValue);
    } else if (filterEntity) {
        const { icon: newIcon, label: newLabel } = getFilterWithEntityIconAndLabel(
            filterValue,
            entityRegistry,
            filterEntity,
            size,
        );
        icon = newIcon;
        label = newLabel;
    } else {
        label = filterValue;
    }

    if (filterLabelOverride) {
        label = filterLabelOverride;
    }

    return { icon, label };
}

export function getNumActiveFiltersForFilter(activeFilters: FacetFilterInput[], filter: FacetMetadata) {
    return activeFilters.find((f) => f.field === filter.field)?.values?.length || 0;
}

export function getNumActiveFiltersForGroupOfFilters(activeFilters: FacetFilterInput[], filters: FacetMetadata[]) {
    let numActiveFilters = 0;
    filters.forEach((filter) => {
        numActiveFilters += getNumActiveFiltersForFilter(activeFilters, filter);
    });
    return numActiveFilters;
}

// combine existing aggs from search response with new aggregateAcrossEntities response
export function combineAggregations(
    filterField: string,
    originalAggs: AggregationMetadata[],
    newFacets?: FacetMetadata[] | null,
) {
    const combinedAggregations = [...originalAggs];
    if (newFacets) {
        const newAggregations = newFacets.find((facet) => facet.field === filterField)?.aggregations;
        newAggregations?.forEach((agg) => {
            // only add the new aggregations if it is not already in the original to avoid dupes
            if (!originalAggs.find((existingAgg) => existingAgg.value === agg.value)) {
                combinedAggregations.push(agg);
            }
        });
    }
    return combinedAggregations;
}

// filter out any aggregations with a count of 0 unless it's already selected and in activeFilters
export function filterEmptyAggregations(aggregations: AggregationMetadata[], activeFilters: FacetFilterInput[]) {
    return aggregations.filter((agg) => {
        if (agg.count === 0) {
            return activeFilters.find((activeFilter) => activeFilter.values?.includes(agg.value));
        }
        return true;
    });
}

// Filters out values from the secondary aggregations that are present in the base aggregations.
export const deduplicateAggregations = (baseAggs: AggregationMetadata[], secondaryAggs: AggregationMetadata[]) => {
    const baseValues = baseAggs.map((agg) => agg.value);
    return secondaryAggs.filter((agg) => !baseValues.includes(agg.value));
};

export function sortFacets(facetA: FacetMetadata, facetB: FacetMetadata, sortedFacetFields: string[]) {
    if (sortedFacetFields.indexOf(facetA.field) === -1) return 1;
    if (sortedFacetFields.indexOf(facetB.field) === -1) return -1;
    return sortedFacetFields.indexOf(facetA.field) - sortedFacetFields.indexOf(facetB.field);
}

// maps aggregations and auto complete results to FilterOptionType[] and adds selected filter options if not already there
export function getFilterOptions(
    filterField: string,
    aggregations: AggregationMetadata[],
    selectedFilterOptions: FilterOptionType[],
    autoCompleteResults?: GetAutoCompleteMultipleResultsQuery,
) {
    const aggregationFilterOptions = aggregations.map((agg) => ({ field: filterField, ...agg }));

    const searchResults = autoCompleteResults?.autoCompleteForMultiple?.suggestions?.find((suggestion) =>
        FACETS_TO_ENTITY_TYPES[filterField]?.includes(suggestion.type),
    );
    const searchFilterOptions = searchResults?.entities
        .filter((entity) => !aggregations.find((agg) => agg.value === entity.urn))
        .map((entity) => ({ field: filterField, value: entity.urn, entity }));

    let filterOptions: FilterOptionType[] = searchFilterOptions
        ? [...aggregationFilterOptions, ...searchFilterOptions]
        : aggregationFilterOptions;

    // if a selected filter option is not in this list (because search results have changed) then insert at the beginning of the list
    selectedFilterOptions.forEach((selectedOption) => {
        if (!filterOptions.find((option) => option.value === selectedOption.value)) {
            filterOptions = [selectedOption, ...filterOptions];
        }
    });

    return filterOptions;
}

const normalize = (str) => str.replace(/[_␞\s]/g, '').toLowerCase();

export function filterOptionsWithSearch(searchQuery: string, name: string, nestedOptions: FilterOptionType[] = []) {
    if (searchQuery) {
        const query = normalize(searchQuery);
        return normalize(name).includes(query) || nestedOptions.some((o) => normalize(o.value).includes(query));
    }
    return true;
}

export const createBrowseV2SearchFilter = (path: Array<string>) => `${UNIT_SEPARATOR}${path.join(UNIT_SEPARATOR)}`;

export function canCreateViewFromFilters(activeFilters: FacetFilterInput[]) {
    const nestedSubTypeFilter = activeFilters?.find((f) => f.field === ENTITY_SUB_TYPE_FILTER_NAME);
    if (nestedSubTypeFilter) {
        const entityTypes = nestedSubTypeFilter.values?.filter((value) => !value.includes(FILTER_DELIMITER));
        const subTypes = nestedSubTypeFilter.values?.filter((value) => value.includes(FILTER_DELIMITER));

        if (entityTypes?.length && subTypes?.length) {
            return false;
        }
    }
    return true;
}

export function getParentEntities(entity: Entity): Entity[] | null {
    if (!entity) {
        return null;
    }
    if (entity.type === EntityType.GlossaryTerm || entity.type === EntityType.GlossaryNode) {
        return (entity as GlossaryTerm).parentNodes?.nodes || [];
    }
    if (entity.type === EntityType.Domain) {
        return (entity as Domain).parentDomains?.domains || [];
    }
    if (entity.type === EntityType.Document) {
        // Document type is generated and includes parentDocuments field
        return (entity as Document).parentDocuments?.documents || [];
    }
    return null;
}

const getInferredFieldType = (_: string, aggregationMetadata: AggregationMetadata[]) => {
    const entityAggregation = aggregationMetadata.find((agg) => agg.entity);
    if (entityAggregation) {
        return FieldType.ENTITY;
    }
    return undefined;
};

const getFilterFieldType = (field: string, aggregationMetadata: AggregationMetadata[]) => {
    if (ENTITY_TYPE_FIELDS.has(field)) {
        return FieldType.ENTITY_TYPE;
    }
    if (BOOLEAN_FIELDS.has(field)) {
        return FieldType.BOOLEAN;
    }
    if (TEXT_FIELDS.has(field)) {
        return FieldType.TEXT;
    }
    if (ENTITY_FIELDS.has(field)) {
        return FieldType.ENTITY;
    }
    const inferredType = getInferredFieldType(field, aggregationMetadata);
    if (inferredType) {
        // Inference - If there is an entity, we infer it as an entity type field.
        return inferredType;
    }
    // Select one of a few options.
    return FieldType.ENUM;
};

const getInferredFilterEntityTypes = (aggregationMetadata?: AggregationMetadata[]) => {
    const entityTypes = new Set<EntityType>();
    aggregationMetadata?.forEach((agg) => {
        const maybeEntity = agg.entity;
        if (maybeEntity) {
            entityTypes.add(maybeEntity.type);
        }
    });
    return Array.from(entityTypes);
};

const getFilterEntityTypes = (field: string, aggregationMetadata?: AggregationMetadata[]): EntityType[] => {
    if (OWNERS_FILTER_NAME === field) {
        return [EntityType.CorpUser, EntityType.CorpGroup];
    }
    if (DATA_PLATFORM_INSTANCE_FILTER_NAME === field) {
        return [EntityType.DataPlatformInstance];
    }
    if (DOMAINS_FILTER_NAME === field) {
        return [EntityType.Domain];
    }
    if (CONTAINER_FILTER_NAME === field) {
        return [EntityType.Container];
    }
    if (PLATFORM_FILTER_NAME === field) {
        return [EntityType.DataPlatform];
    }
    if (
        TAGS_FILTER_NAME === field ||
        FIELD_TAGS_FILTER_NAME === field ||
        PROPOSED_TAGS_FILTER_NAME === field ||
        PROPOSED_SCHEMA_TAGS_FILTER_NAME === field
    ) {
        return [EntityType.Tag];
    }
    if (
        GLOSSARY_TERMS_FILTER_NAME === field ||
        FIELD_GLOSSARY_TERMS_FILTER_NAME === field ||
        PROPOSED_GLOSSARY_TERMS_FILTER_NAME === field ||
        PROPOSED_SCHEMA_GLOSSARY_TERMS_FILTER_NAME === field
    ) {
        return [EntityType.GlossaryTerm];
    }
    const inferredTypes = getInferredFilterEntityTypes(aggregationMetadata);
    if (inferredTypes) {
        // Inference - If there is an entity, we infer it as an entity type field.
        return inferredTypes;
    }
    return [];
};

function getKnownFilterField(field: string): FilterField | undefined {
    return ALL_FILTER_FIELDS.find((filterField) => filterField.field === field);
}

export function getDynamicFilterField(field: string, availableFilters: FacetMetadata[]): FilterField {
    const associatedAvailableFilter = availableFilters?.find((availableFilter) => availableFilter.field === field);
    // FIELD_TO_LABEL before the facet's displayName: the backend ships an English displayName
    // (sometimes a PDL filterNameOverride) for fields we have a localized label for, and this
    // displayName is what SearchFilter passes down as the primary filter chip's label.
    const filterDisplayName = FIELD_TO_LABEL[field] ?? associatedAvailableFilter?.displayName;
    const filterAggregations = availableFilters?.find(
        (availableFilter) => availableFilter.field === field,
    )?.aggregations;
    const entity = associatedAvailableFilter?.entity || undefined;

    let type = getFilterFieldType(field, filterAggregations || []);
    let entityTypes = getFilterEntityTypes(field, filterAggregations);

    // For structured property fields, use the property's valueType definition to determine the
    // correct filter UI — prevents URN-type properties from falling back to a plain text dropdown.
    if (field.startsWith(STRUCTURED_PROPERTIES_FILTER_NAME) && entity) {
        const structuredPropEntity = entity as StructuredPropertyEntity;
        const valueTypeUrn = structuredPropEntity.definition?.valueType?.urn;
        const hasAllowedValues = !!structuredPropEntity.definition?.allowedValues?.length;
        if (valueTypeUrn === URN_TYPE_URN) {
            type = FieldType.ENTITY;
            // Prefer the explicit typeQualifier allowedTypes; fall back to inference from aggregations.
            const qualifierTypes = structuredPropEntity.definition?.typeQualifier?.allowedTypes;
            if (qualifierTypes?.length) {
                entityTypes = qualifierTypes.map((t) => t.type).filter(Boolean) as EntityType[];
            }
        } else if ((valueTypeUrn === STRING_TYPE_URN || valueTypeUrn === RICH_TEXT_TYPE_URN) && !hasAllowedValues) {
            // Free-form text properties (no constrained allowedValues) are not enumerable — e.g. one
            // holding arbitrary UUIDs. Render them as a type-a-value TEXT filter (which applies a
            // CONTAINS query), like the description / field-path text filters, instead of an
            // aggregation bucket picker that can only surface the top-N distinct values and breaks on
            // high-cardinality values. Properties WITH allowedValues stay ENUM so users can pick from
            // the constrained set.
            type = FieldType.TEXT;
        }
    }

    return {
        field,
        displayName: filterDisplayName || field,
        type,
        entityTypes,
        entity,
    };
}

function getFilterValues(filter: FacetFilterInput, availableFilters: FacetMetadata[]) {
    const filterAggregations = availableFilters?.find((availableFilter) =>
        availableFilter.field.includes(filter?.field),
    )?.aggregations;
    return (
        filter?.values?.map((value) => {
            // IMPORTANT CODE ALERT: This code assumes that the applied filter value has an aggregation returned as part of the available filters.
            const filterAggregation = filterAggregations?.find((agg) => agg.value === value);
            return {
                value,
                entity: filterAggregation?.entity || null,
                count: filterAggregation?.count,
                displayName: filterAggregation?.displayName || undefined,
            };
        }) || []
    );
}

function getDefaultFilterOptions(filter: FacetFilterInput, availableFilters: FacetMetadata[]) {
    const currentFilter = availableFilters?.find((availableFilter) => availableFilter.field.includes(filter?.field));
    const filterAggregations = currentFilter?.aggregations;
    return (
        filterAggregations?.map((agg) => {
            return {
                value: agg.value,
                entity: agg.entity || null,
                count: agg.count,
                displayName:
                    agg.displayName ||
                    getStructuredPropFilterDisplayName(filter.field, agg.value, currentFilter?.entity),
            };
        }) || []
    );
}

export function getStructuredPropFilterDisplayName(field: string, value: string, entity?: Entity | null) {
    const isStructuredPropertyValue = field.startsWith('structuredProperties.');
    if (!isStructuredPropertyValue) return undefined;

    // check for structured prop entity values
    if (value.startsWith('urn:li:')) {
        // this value is an urn, handle entity display names elsewhere
        return undefined;
    }

    // check for structured prop date values
    if (entity && (entity as StructuredPropertyEntity).definition?.valueType?.urn === DATE_TYPE_URN) {
        return dayjs(parseInt(value, 10)).tz('GMT').format('MM/DD/YYYY').toString();
    }

    // check for structured prop number values. Detect by the property's declared value type rather
    // than sniffing the string with parseFloat — parseFloat parses a leading numeric chunk and
    // ignores the rest, so values like "550e8400-..." (a UUID) became "Infinity" and "02d22a5f-..."
    // became "2". When the value type is unknown, fall through to render the raw value verbatim.
    if (entity && (entity as StructuredPropertyEntity).definition?.valueType?.urn === NUMBER_TYPE_URN) {
        return parseFloat(value).toString();
    }

    return stripMarkdown(value);
}

/**
 * Converts a FacetFilterInput to a FilterPredicate for easier handling.
 *
 * @param filter - The selected filter  object to be converted.
 * @param availableFilters - An array of available facet filters metadata.
 * @returns The resulting FilterPredicate.
 */
function convertToFilterPredicate(filter: FacetFilterInput, availableFilters: FacetMetadata[]): FilterPredicate {
    // First, check whether this is a well-supported filter field.
    const field = getKnownFilterField(filter.field) || getDynamicFilterField(filter.field, availableFilters);
    // When no explicit condition is set (e.g. an available-but-unapplied filter in the "More" menu),
    // fall back to the field type's natural default: free-form TEXT fields filter by CONTAINS,
    // everything else by EQUALS. Mirrors getDefaultFieldOperatorType, inlined to avoid a circular
    // import between this module and value/utils.
    const operator =
        (filter.condition &&
            convertBackendToFrontendOperatorType({
                operator: filter.condition,
                negated: filter.negated || false,
            })) ||
        (field.type === FieldType.TEXT ? FilterOperatorType.CONTAINS : FilterOperatorType.EQUALS);

    const values = getFilterValues(filter, availableFilters);
    const defaultOptions = getDefaultFilterOptions(filter, availableFilters);

    return {
        field,
        operator,
        values,
        defaultValueOptions: defaultOptions,
    };
}

/**
 * Converts an array of selected facet filters to an array of FilterPredicates based on available filters metadata.
 * Here, we employ strict checking for the field value to differentiate between '_entityType␞typeNames' (recommended filter)
 * and '_entityType' filters. This strict checking ensures complete decoupling of these filters,
 * opting for direct equality comparison over 'includes'.
 *
 * @param selectedFilters - The array of selected facet filters to be converted.
 * @param availableFilters - An array of available facet filters metadata.
 * @returns An array of resulting FilterPredicates.
 */
export const convertToAvailableFilterPredictes = (
    selectedFilters: FacetFilterInput[],
    availableFilters: FacetMetadata[],
): FilterPredicate[] => {
    return availableFilters.map((filter) => {
        const selectedFilterObj = selectedFilters.find((obj) => obj.field === filter.field);
        return convertToFilterPredicate(selectedFilterObj || filter, availableFilters);
    });
};

/**
 * Converts an array of selected facet filters to an array of FilterPredicates based on available filters metadata.
 *
 * @param selectedFilters - The array of selected facet filters to be converted.
 * @param availableFilters - An array of available facet filters metadata.
 * @returns An array of resulting FilterPredicates.
 */

export const convertToSelectedFilterPredictes = (
    selectedFilters: FacetFilterInput[],
    availableFilters: FacetMetadata[],
): FilterPredicate[] => {
    return selectedFilters.map((filter) => {
        return convertToFilterPredicate(filter, availableFilters);
    });
};

interface FilterEntityIconProps {
    field: string;
    entity: Entity | null | undefined;
    icon: React.ReactNode | null;
}

export const FilterEntityIcon: React.FC<FilterEntityIconProps> = ({ field, entity, icon }) => {
    switch (true) {
        case field === PLATFORM_FILTER_NAME && entity !== null:
            return <>{icon}</>;

        case field === DATA_PLATFORM_INSTANCE_FILTER_NAME && entity?.type === EntityType.DataPlatformInstance:
            return <>{icon}</>;

        case field === TAGS_FILTER_NAME && entity?.type === EntityType.Tag:
            return <TagColor color={(entity as Tag).properties?.colorHex || ''} colorHash={entity?.urn} />;

        case field === DOMAINS_FILTER_NAME && entity?.type === EntityType.Domain:
            return <DomainColoredIcon domain={entity as Domain} size={22} fontSize={11} />;

        case field === OWNERS_FILTER_NAME && entity?.type === EntityType.CorpUser:
            return (
                <Avatar
                    name={(entity as CorpUser).editableProperties?.displayName || (entity as CorpUser).username || ''}
                    imageUrl={(entity as CorpUser).editableProperties?.pictureLink}
                    size="sm"
                    type={AvatarType.user}
                />
            );

        case field === OWNERS_FILTER_NAME && entity?.type === EntityType.CorpGroup:
            return (
                <Avatar
                    name={(entity as CorpGroup).properties?.displayName || (entity as CorpGroup).name || ''}
                    size="sm"
                    type={AvatarType.group}
                />
            );

        default:
            return null;
    }
};

/**
 * Custom hook to track dimensions of a DOM element.
 * @param {object} ref - Reference to the DOM element.
 * @returns {object} - Object containing width, height, and whether the element is outside the window.
 */
export function useElementDimensions(ref) {
    const [dimensions, setDimensions] = useState({ width: 0, height: 0, isElementOutsideWindow: false });

    useLayoutEffect(() => {
        const updateDimensions = () => {
            if (ref.current) {
                const { offsetWidth, offsetHeight } = ref.current;
                // Using data-testid to locate the "More Filters" dropdown button accurately, considering z-index and styling complexities of antd.
                const dropdownButton = document.querySelector('[data-testid="more-filters-dropdown"]');

                if (dropdownButton) {
                    const { left } = dropdownButton.getBoundingClientRect();
                    const windowWidth = window.innerWidth;
                    const isElementOutsideWindow = left + offsetWidth * 2 > windowWidth;

                    setDimensions({
                        width: offsetWidth,
                        height: offsetHeight,
                        isElementOutsideWindow,
                    });
                }
            }
        };

        updateDimensions();

        const handleResize = () => {
            updateDimensions();
        };
        window.addEventListener('resize', handleResize);

        return () => {
            window.removeEventListener('resize', handleResize);
        };
    }, [ref]);

    return dimensions;
}

export function useGetFilterDisplayName() {
    const entityRegistry = useEntityRegistry();

    return useCallback(
        (filter: FacetMetadata | FilterField, predicateDisplayName?: string): string => {
            if (filter.entity) {
                return entityRegistry.getDisplayName(filter.entity.type, filter.entity);
            }

            // FIELD_TO_LABEL before filter.displayName: raw FacetMetadata carries the backend's
            // English displayName (or a PDL filterNameOverride), so surfaces that hand us a facet
            // directly (the "More" filter menu) would otherwise never localize.
            return predicateDisplayName || FIELD_TO_LABEL[filter.field] || filter.displayName || filter.field;
        },
        [entityRegistry],
    );
}

export function useFilterDisplayName(filter: FacetMetadata | FilterField, predicateDisplayName?: string) {
    const getFilterDisplayNameFn = useGetFilterDisplayName();
    return getFilterDisplayNameFn(filter, predicateDisplayName);
}

export function getIsDateRangeFilter(field: FilterField | FacetMetadata) {
    if (field.entity && field.entity.type === EntityType.StructuredProperty) {
        return (field.entity as StructuredPropertyEntity).definition?.valueType?.urn === DATE_TYPE_URN;
    }
    return false;
}

export function getIsNumberFilter(field: FilterField | FacetMetadata) {
    if (field.entity && field.entity.type === EntityType.StructuredProperty) {
        return (field.entity as StructuredPropertyEntity).definition?.valueType?.urn === NUMBER_TYPE_URN;
    }
    return false;
}

export function getFilterDisplayName(option: FilterValueOption, field: FilterField) {
    if (option.displayName) {
        return option.displayName;
    }

    return field.field.startsWith(STRUCTURED_PROPERTIES_FILTER_NAME)
        ? // pass the field's structured-property entity so the formatter can detect the value type
          // (NUMBER/DATE) — without it, numeric buckets render as the raw double (e.g. "42000.0").
          getStructuredPropFilterDisplayName(field.field, option.value, field.entity)
        : undefined;
}
