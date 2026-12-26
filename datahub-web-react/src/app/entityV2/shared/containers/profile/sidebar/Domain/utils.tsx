import i18next from 'i18next';
import * as QueryString from 'query-string';
import React from 'react';
import styled from 'styled-components';

import { EntityTabPath } from '@app/entityV2/shared/constants';
import filtersToQueryStringParams from '@app/search/utils/filtersToQueryStringParams';
import { SHARED_COPY_SUBTYPE } from '@app/sharedV2/sharedCopy/sharedCopy.utils';
import { EntityRegistry } from '@src/entityRegistryContext';

import { AggregationMetadata, EntityType, FacetMetadata, SearchResults } from '@types';

const UNIT_SEPARATOR = '␞';

const SummaryText = styled.span`
    color: ${(props) => props.theme.colors.textTertiary};
`;

type ContentTypeSummary = {
    entityType: EntityType;
    type?: string;
    count: number;
};

type ContentsSummary = {
    total: number;
    types: ContentTypeSummary[];
};

const mergeEntityTypeSubTypeAggregations = (
    entityTypeTotals: Map<EntityType, any>,
    subTypeAggregations?: FacetMetadata,
) => {
    const typeToSummary = new Map();
    Array.from(entityTypeTotals.keys()).forEach((key) => {
        typeToSummary.set(key, { count: entityTypeTotals.get(key), entityType: key });
    });

    // Iterate through sub-type aggregations, add them, and subtract the total from the corresponding entity type.
    subTypeAggregations?.aggregations?.forEach((agg) => {
        const { value } = agg;
        const values = value.split(UNIT_SEPARATOR);
        const entityType = values[0];
        const subType = values.length > 1 ? values[1] : undefined;
        // Shared Copy marks a dataset that is already counted under its real type (Table/View),
        // so counting it too would list one dataset twice.
        if (subType && subType !== SHARED_COPY_SUBTYPE) {
            typeToSummary.set(subType, { count: agg.count, entityType, type: subType });
            if (typeToSummary.has(entityType)) {
                const entityTypeValue = typeToSummary.get(entityType);
                const newCount = entityTypeValue.count - agg.count;
                typeToSummary.set(entityType, {
                    ...entityTypeValue,
                    count: newCount,
                });
            }
        }
    });
    return Array.from(typeToSummary.keys())
        .map((key) => ({
            entityType: typeToSummary.get(key).entityType,
            type: typeToSummary.get(key).type,
            count: typeToSummary.get(key).count,
        }))
        .filter((entry) => entry.count > 0)
        .sort((a, b) => b.count - a.count);
};

const getContentCountsByEntityType = (aggregations: AggregationMetadata[]): Map<EntityType, any> => {
    const result = new Map();
    aggregations.forEach((agg) => {
        result.set(agg.value, agg.count);
    });
    return result;
};

const getContentCountsByType = (results: SearchResults) => {
    const entityTypeAggregations = results.facets?.find((facet) => facet.field === '_entityType');
    const entityTypeTotals =
        (entityTypeAggregations && getContentCountsByEntityType(entityTypeAggregations.aggregations)) || new Map();
    const subTypeAggregations = results.facets?.find((facet) => facet.field === '_entityType␞typeNames');
    const result = mergeEntityTypeSubTypeAggregations(entityTypeTotals, subTypeAggregations);
    return {
        types: result,
        total: result.reduce((accumulator, entry) => accumulator + entry.count, 0),
    };
};

export const getContentsSummary = (contents: SearchResults): ContentsSummary => {
    return getContentCountsByType(contents);
};

function getEntityTypeLabel(entityRegistry: EntityRegistry, type: ContentTypeSummary): string | undefined {
    if (type.type) {
        return type.type;
    }
    return type.count === 1
        ? entityRegistry.getEntityName(type.entityType)
        : entityRegistry.getCollectionName(type.entityType);
}

export const getContentsSummaryText = (summary: ContentsSummary, entityRegistry: EntityRegistry): React.ReactNode => {
    return (
        <>
            {summary.types.map((type, idx) => {
                return (
                    <SummaryText key={type.entityType}>
                        {i18next.t('entity.shared.containers:sidebar.entityTypeCount', {
                            count: type.count,
                            type: getEntityTypeLabel(entityRegistry, type)?.toLocaleLowerCase(),
                        })}
                        {/* eslint-disable-next-line i18next/no-literal-string -- list separator punctuation, not translatable UI text */}
                        {idx < summary.types.length - 1 && <>, </>}
                    </SummaryText>
                );
            })}
        </>
    );
};

export const navigateToDomainEntities = (urn, type, history, entityRegistry) => {
    history.push(`${entityRegistry.getEntityUrl(type, urn)}/${EntityTabPath.ASSETS}`);
};

export function getDomainEntitiesFilterUrl(urn, type, entityRegistry, types, subTypes): string {
    const filters = [
        {
            field: '_entityType',
            values: types,
            negated: false,
        },
    ];

    if (subTypes) {
        filters.push({
            field: 'typeNames',
            values: subTypes,
            negated: false,
        });
    }

    const search = QueryString.stringify(filtersToQueryStringParams(filters), { arrayFormat: 'comma' });

    return `${entityRegistry.getEntityUrl(type, urn)}/${EntityTabPath.ASSETS}?${search}`;
}

export const navigateToDomainDataProducts = (urn, type, history, entityRegistry, isAdd = false) => {
    history.push(
        `${entityRegistry.getEntityUrl(type, urn)}/${EntityTabPath.DATA_PRODUCTS}${isAdd ? '?createModal=true' : ''}`,
    );
};
