import merge from 'deepmerge';
import i18next from 'i18next';
import keyBy from 'lodash/keyBy';
import unionBy from 'lodash/unionBy';
import uniqWith from 'lodash/uniqWith';
import values from 'lodash/values';
import * as QueryString from 'query-string';
import { useLocation } from 'react-router-dom';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { downgradeV2FieldPath } from '@app/lineageV3/utils/downgradeV2FieldPath';
import { useIsShowSeparateSiblingsEnabled } from '@app/useAppConfig';

import {
    Dataset,
    Entity,
    Health,
    HealthStatus,
    HealthStatusType,
    InstitutionalMemoryMetadata,
    Maybe,
    Operation,
    ScrollResults,
    SiblingProperties,
} from '@types';

export function stripSiblingsFromEntity(entity: any) {
    return {
        ...entity,
        siblings: null,
        siblingsSearch: null,
        siblingPlatforms: null,
    };
}

export function cleanHelper(obj, visited) {
    if (visited.has(obj)) return obj;
    visited.add(obj);

    const object = obj;
    Object.entries(object).forEach(([k, v]) => {
        if (v && typeof v === 'object') {
            cleanHelper(v, visited);
        }
        if ((v && typeof v === 'object' && !Object.keys(v).length) || v === null || v === undefined) {
            if (Array.isArray(object)) {
                // do nothing
            } else if (Object.getOwnPropertyDescriptor(object, k)?.configurable) {
                // TODO(hsheth2): Not sure why we needed to add the above "configurable" check.
                // However, I was getting errors when it was not present in dev mode (but not in prod mode).
                try {
                    delete object[k];
                } catch (e) {
                    console.warn('error deleting key', k, 'from object', object, e);
                }
            }
        }
    });
    return object;
}

function clean(obj) {
    const visited = new Set();
    return cleanHelper(obj, visited);
}

const combineMerge = (target, source, options) => {
    const destination = target.slice();

    source.forEach((item, index) => {
        if (typeof destination[index] === 'undefined') {
            destination[index] = options.cloneUnlessOtherwiseSpecified(item, options);
        } else if (options.isMergeableObject(item)) {
            destination[index] = merge(target[index], item, options);
        } else if (target.indexOf(item) === -1) {
            destination.push(item);
        }
    });
    return destination;
};

// this function is responsible for normalizing object keys to make sure merging on key matches keys appropriately
function normalizeObjectKeys(object: Record<string, unknown>, isSchemaField = false) {
    return Object.fromEntries(
        Object.entries(object).map(([key, value]) => {
            let normalizedKey = key.toLowerCase();
            if (isSchemaField) {
                normalizedKey = downgradeV2FieldPath(normalizedKey) || normalizedKey;
            }
            return [normalizedKey, value];
        }),
    );
}

// use when you want to merge an array of objects by key in the object as opposed to by index of array
const mergeArrayOfObjectsByKey = (destinationArray: any[], sourceArray: any[], key: string, isSchemaField = false) => {
    const destination = normalizeObjectKeys(keyBy(destinationArray, key), isSchemaField);
    const source = normalizeObjectKeys(keyBy(sourceArray, key), isSchemaField);

    return values(
        merge(destination, source, {
            arrayMerge: combineMerge,
            customMerge,
        }),
    );
};

const mergeTags = (destinationArray, sourceArray, _options) => {
    return unionBy(destinationArray, sourceArray, 'tag.urn');
};

const mergeTerms = (destinationArray, sourceArray, _options) => {
    return unionBy(destinationArray, sourceArray, 'term.urn');
};

const mergeAssertions = (destinationArray, sourceArray, _options) => {
    return unionBy(destinationArray, sourceArray, 'urn');
};

const mergeIncidents = (destinationArray, sourceArray, _options) => {
    return unionBy(destinationArray, sourceArray, 'urn');
};

const mergeProperties = (destinationArray, sourceArray, _options) => {
    return unionBy(destinationArray, sourceArray, 'key');
};

const mergeStructuredProperties = (destinationArray, sourceArray, _options) => {
    return unionBy(sourceArray, destinationArray, 'structuredProperty.urn');
};

const mergeUsageStatsFields = (destinationArray, sourceArray, _options) => {
    const fieldUsageMap = new Map<string, number>();

    // Add destination fields
    destinationArray?.forEach((field) => {
        if (field?.fieldName && field?.count != null) {
            fieldUsageMap.set(field.fieldName, (fieldUsageMap.get(field.fieldName) || 0) + field.count);
        }
    });

    // Add source fields
    sourceArray?.forEach((field) => {
        if (field?.fieldName && field?.count != null) {
            fieldUsageMap.set(field.fieldName, (fieldUsageMap.get(field.fieldName) || 0) + field.count);
        }
    });

    // Convert back to array format
    return Array.from(fieldUsageMap.entries()).map(([fieldName, count]) => ({
        __typename: 'FieldUsageCounts',
        fieldName,
        count,
    }));
};

const mergeUsageStatsUsers = (destinationArray, sourceArray, _options) => {
    const userMap = new Map<string, any>();

    // Add destination users
    destinationArray?.forEach((userUsage) => {
        if (userUsage?.user?.urn) {
            userMap.set(userUsage.user.urn, {
                ...userUsage,
                count: userUsage.count || 0,
            });
        }
    });

    // Add source users, merging counts for same users
    sourceArray?.forEach((userUsage) => {
        if (userUsage?.user?.urn) {
            const existing = userMap.get(userUsage.user.urn);
            if (existing) {
                // Sum the counts for the same user
                userMap.set(userUsage.user.urn, {
                    ...existing,
                    count: (existing.count || 0) + (userUsage.count || 0),
                });
            } else {
                userMap.set(userUsage.user.urn, {
                    ...userUsage,
                    count: userUsage.count || 0,
                });
            }
        }
    });

    return Array.from(userMap.values());
};

const mergeUsageStatsBuckets = (destinationArray, sourceArray, _options) => {
    const bucketMap = new Map<number, any>();

    // Add destination buckets
    destinationArray?.forEach((bucket) => {
        if (bucket?.bucket != null) {
            bucketMap.set(bucket.bucket, {
                __typename: 'UsageAggregation',
                bucket: bucket.bucket,
                metrics: { ...bucket.metrics },
            });
        }
    });

    // Add source buckets, merging metrics for same time windows
    sourceArray?.forEach((bucket) => {
        if (bucket?.bucket != null) {
            const existing = bucketMap.get(bucket.bucket);
            if (existing) {
                // Merge all metrics for same time window by summing numeric values
                const mergedMetrics = { ...existing.metrics };
                if (bucket.metrics) {
                    Object.keys(bucket.metrics).forEach((key) => {
                        const existingValue = mergedMetrics[key] || 0;
                        const newValue = bucket.metrics[key] || 0;
                        // Sum numeric values, for non-numeric values use the new value
                        mergedMetrics[key] =
                            typeof newValue === 'number' && typeof existingValue === 'number'
                                ? existingValue + newValue
                                : newValue;
                    });
                }
                bucketMap.set(bucket.bucket, {
                    __typename: 'UsageAggregation',
                    bucket: bucket.bucket,
                    metrics: mergedMetrics,
                });
            } else {
                bucketMap.set(bucket.bucket, {
                    __typename: 'UsageAggregation',
                    bucket: bucket.bucket,
                    metrics: { ...bucket.metrics },
                });
            }
        }
    });

    // Convert back to array and sort by time window
    return Array.from(bucketMap.values()).sort((a, b) => a.bucket - b.bucket);
};

export const mergeOwners = (destinationArray, sourceArray, _options) => {
    return uniqWith([...destinationArray, ...sourceArray], (ownerA, ownerB) => {
        if (!ownerA.ownershipType?.urn && !ownerB.ownershipType?.urn) {
            return ownerA.owner?.urn === ownerB.owner?.urn && ownerA.type === ownerB.type;
        }
        return ownerA.owner?.urn === ownerB.owner?.urn && ownerA.ownershipType?.urn === ownerB.ownershipType?.urn;
    });
};

const mergeFields = (destinationArray, sourceArray, _options) => {
    return mergeArrayOfObjectsByKey(destinationArray, sourceArray, 'fieldPath', true);
};

const mergeForms = (destinationArray, sourceArray, _options) => {
    return unionBy(sourceArray, destinationArray, 'form.urn');
};

const mergeLastOperations = (
    destinationArray: Pick<Operation, 'lastUpdatedTimestamp'>[],
    sourceArray: Pick<Operation, 'lastUpdatedTimestamp'>[],
    _options,
) => {
    // return whichever operation is more recent
    // const lastUpdated = (operations?.length && operations[0].lastUpdatedTimestamp) || 0;
    const destinationLastUpdated = (destinationArray?.length && destinationArray[0]?.lastUpdatedTimestamp) || 0;
    const sourceLastUpdated = (sourceArray?.length && sourceArray[0]?.lastUpdatedTimestamp) || 0;
    // return whichever operation is more recent
    return destinationLastUpdated > sourceLastUpdated ? destinationArray : sourceArray;
};

const mergeSubtypes = (destinationArray: string[], sourceArray: string[], _options) => {
    const seen = new Set<string>();
    const result: string[] = [];
    [...sourceArray, ...destinationArray].forEach((subtype) => {
        if (!seen.has(subtype)) {
            seen.add(subtype);
            result.push(subtype);
        }
    });
    return result;
};

const mergeHealthStatus = (destStatus?: HealthStatus, sourceStatus?: HealthStatus): HealthStatus => {
    if (destStatus === HealthStatus.Fail || sourceStatus === HealthStatus.Fail) {
        return HealthStatus.Fail;
    }
    if (destStatus === HealthStatus.Warn || sourceStatus === HealthStatus.Warn) {
        return HealthStatus.Warn;
    }
    return HealthStatus.Pass;
};

const mergeHealthMessage = (type: HealthStatusType, mergedStatus: HealthStatus): string => {
    if (mergedStatus === HealthStatus.Fail) {
        switch (type) {
            case HealthStatusType.Assertions:
                return i18next.t('shared.health:failAssertions');
            case HealthStatusType.Incidents:
                return i18next.t('shared.health:failIncidents');
            default:
                return i18next.t('shared.health:failChecks');
        }
    }
    if (mergedStatus === HealthStatus.Warn) {
        switch (type) {
            case HealthStatusType.Assertions:
                return i18next.t('shared.health:warnAssertions');
            default:
                return i18next.t('shared.health:warnChecks');
        }
    }
    if (mergedStatus === HealthStatus.Pass) {
        switch (type) {
            case HealthStatusType.Assertions:
                return i18next.t('shared.health:passAssertions');
            case HealthStatusType.Incidents:
                return i18next.t('shared.health:passIncidents');
            default:
                return i18next.t('shared.health:passChecks');
        }
    }
    return i18next.t('shared.health:passChecks');
};

// Merge entity health across siblings.
const mergeHealth = (
    destinationArray: Maybe<Health[]> | undefined,
    sourceArray: Maybe<Health[]> | undefined,
    _options,
) => {
    const viewedHealthType = new Set();
    return [...(sourceArray || []), ...(destinationArray || [])]
        .map((source) => {
            if (viewedHealthType.has(source.type)) {
                return null;
            }

            viewedHealthType.add(source.type);

            const { type, status } = source;

            const destHealth = destinationArray?.find((dest) => dest.type === type);
            const destStatus = destHealth?.status;

            const finalStatus = mergeHealthStatus(destStatus, status);
            const finalMessage = mergeHealthMessage(type, finalStatus);

            return {
                type,
                status: finalStatus,
                message: finalMessage,
            };
        })
        .filter((health) => health !== null);
};

function getArrayMergeFunction(key) {
    switch (key) {
        case 'tags':
            return mergeTags;
        case 'terms':
            return mergeTerms;
        case 'assertions':
            return mergeAssertions;
        case 'customProperties':
            return mergeProperties;
        case 'owners':
            return mergeOwners;
        case 'incidents':
            return mergeIncidents;
        case 'fields':
            return mergeFields;
        case 'editableSchemaFieldInfo':
            return mergeFields;
        case 'health':
            return mergeHealth;
        case 'typeNames':
            return mergeSubtypes;
        case 'lastOperation':
            return mergeLastOperations;
        case 'completedForms':
        case 'incompleteForms':
        case 'verifications':
            return mergeForms;
        default:
            return undefined;
    }
}

// needs its own merge function because "properties" exists as a key elsewhere
function structuredPropertiesMerge(isPrimary, key) {
    if (key === 'properties') {
        return (secondary, primary) => {
            return merge(secondary, primary, {
                arrayMerge: mergeStructuredProperties,
                customMerge: customMerge.bind({}, isPrimary),
            });
        };
    }
    return (secondary, primary) => {
        return merge(secondary, primary, {
            arrayMerge: combineMerge,
            customMerge: customMerge.bind({}, isPrimary),
        });
    };
}

function mergeInstitutionalMemoryElements(
    destinationArray: Maybe<InstitutionalMemoryMetadata[]> | undefined,
    sourceArray: Maybe<InstitutionalMemoryMetadata[]> | undefined,
    _options,
) {
    if (!sourceArray?.length) return destinationArray || [];

    // links should be unique by url and label
    const filteredDestinationArray =
        destinationArray?.filter(
            (destinationElement) =>
                sourceArray.findIndex(
                    (sourceElement) =>
                        sourceElement.url === destinationElement.url &&
                        sourceElement.label === destinationElement.label,
                ) === -1,
        ) || [];

    return [...sourceArray, ...filteredDestinationArray];
}

function institutionalMemoryMerge(isPrimary, key) {
    if (key === 'elements') {
        return (secondary, primary) => {
            return merge(secondary, primary, {
                arrayMerge: mergeInstitutionalMemoryElements,
                customMerge: customMerge.bind({}, isPrimary),
            });
        };
    }
    return (secondary, primary) => {
        return merge(secondary, primary, {
            arrayMerge: combineMerge,
            customMerge: customMerge.bind({}, isPrimary),
        });
    };
}

function customMerge(isPrimary, key) {
    if (key === 'upstream' || key === 'downstream') {
        return (_secondary, primary) => primary;
    }
    // take the platform & siblings of whichever entity we're merging with, rather than the primary
    if (key === 'platform' || key === 'siblings') {
        return (secondary, primary) => (isPrimary ? primary : secondary);
    }
    if (key === 'testResults') {
        return (_secondary, primary) => primary;
    }
    if (key === 'activeIncidents') {
        return (secondary, primary) => ({ ...primary, total: primary.total + secondary.total });
    }
    if (key === 'lastModified') {
        return (secondary, primary) => (secondary?.time || primary?.time < 0 || 0 ? secondary : primary);
    }
    if (key === 'statsSummary') {
        return (secondary, primary) => {
            if (!primary) {
                return secondary;
            }
            if (!secondary) {
                return primary;
            }
            return {
                ...primary,
                queryCountLast30Days: primary?.queryCountLast30Days || secondary?.queryCountLast30Days,
                queryCountPercentileLast30Days:
                    primary?.queryCountPercentileLast30Days || secondary?.queryCountPercentileLast30Days,
                uniqueUserCountLast30Days: primary?.uniqueUserCountLast30Days || secondary?.uniqueUserCountLast30Days,
                uniqueUserPercentileLast30Days:
                    primary?.uniqueUserPercentileLast30Days || secondary?.uniqueUserPercentileLast30Days,
            };
        };
    }
    if (key === 'usageStats') {
        return (secondary, primary) => {
            if (!primary) {
                return secondary;
            }
            if (!secondary) {
                return primary;
            }
            return {
                ...primary,
                aggregations: {
                    ...primary.aggregations,
                    uniqueUserCount:
                        (primary.aggregations?.uniqueUserCount || 0) + (secondary.aggregations?.uniqueUserCount || 0),
                    totalSqlQueries:
                        (primary.aggregations?.totalSqlQueries || 0) + (secondary.aggregations?.totalSqlQueries || 0),
                    fields: mergeUsageStatsFields(primary.aggregations?.fields, secondary.aggregations?.fields, {}),
                    users: mergeUsageStatsUsers(primary.aggregations?.users, secondary.aggregations?.users, {}),
                },
                buckets: mergeUsageStatsBuckets(primary.buckets, secondary.buckets, {}),
            };
        };
    }
    if (key === 'structuredProperties') {
        return (secondary, primary) => {
            return merge(secondary, primary, {
                arrayMerge: combineMerge,
                customMerge: structuredPropertiesMerge.bind({}, isPrimary),
            });
        };
    }
    if (
        key === 'tags' ||
        key === 'terms' ||
        key === 'assertions' ||
        key === 'customProperties' ||
        key === 'owners' ||
        key === 'incidents' ||
        key === 'fields' ||
        key === 'editableSchemaFieldInfo' ||
        key === 'health' ||
        key === 'typeNames' ||
        key === 'completedForms' ||
        key === 'incompleteForms' ||
        key === 'verifications'
    ) {
        return (secondary, primary) => {
            return merge(secondary, primary, {
                arrayMerge: getArrayMergeFunction(key),
                customMerge: customMerge.bind({}, isPrimary),
            });
        };
    }
    if (key === 'institutionalMemory') {
        return (secondary, primary) => {
            return merge(secondary, primary, {
                arrayMerge: getArrayMergeFunction(key),
                customMerge: institutionalMemoryMerge.bind({}, isPrimary),
            });
        };
    }
    return (secondary, primary) => {
        return merge(secondary, primary, {
            arrayMerge: combineMerge,
            customMerge: customMerge.bind({}, isPrimary),
        });
    };
}

// The only nested records whose null fields are filled from the other sibling. Anything
// else, such as a container, domain, deprecation or lastModified stamp, belongs to one
// sibling as a whole: filling nulls inside it would stitch the two siblings together.
const NULL_FILL_NESTED_KEYS = ['properties', 'editableProperties'];

function isPlainRecord(value: unknown): value is Record<string, any> {
    return !!value && typeof value === 'object' && !Array.isArray(value);
}

function fillTopLevelNulls(merged: Record<string, any>, secondary: Record<string, any>): Record<string, any> {
    const filled = { ...merged };
    Object.keys(secondary).forEach((key) => {
        if (filled[key] == null && secondary[key] != null) {
            filled[key] = secondary[key];
        }
    });
    return filled;
}

// Returns a copy rather than filling in place: customMerge can hand back a sibling's own
// object, which Apollo shares with its cache and freezes in dev.
function fillNullsFromSecondary(merged: any, secondary: any): any {
    if (!isPlainRecord(merged) || !isPlainRecord(secondary)) {
        return merged;
    }
    const filled = fillTopLevelNulls(merged, secondary);
    NULL_FILL_NESTED_KEYS.forEach((key) => {
        if (isPlainRecord(filled[key]) && isPlainRecord(secondary[key])) {
            filled[key] = fillTopLevelNulls(filled[key], secondary[key]);
        }
    });
    return filled;
}

// should the entity's metadata win out against its siblings?
export const shouldEntityBeTreatedAsPrimary = (extractedBaseEntity: {
    siblings?: SiblingProperties | null;
    siblingsSearch?: ScrollResults | null;
}) => {
    const siblingsList = extractedBaseEntity?.siblingsSearch?.searchResults?.map((r) => r.entity) || [];

    // if the entity is marked as primary, take its metadata first
    const isPrimarySibling = !!extractedBaseEntity?.siblings?.isPrimary;

    // if no entity in the cohort is primary, just have the entity whos urn is navigated
    // to be primary
    const hasAnyPrimarySibling = siblingsList.find((sibling) => !!(sibling as any)?.siblings?.isPrimary) !== undefined;

    const isPrimary = isPrimarySibling || !hasAnyPrimarySibling;

    return isPrimary;
};

const combineEntityWithSiblings = (entity: GenericEntityProperties) => {
    const siblings = entity.siblingsSearch?.searchResults?.map((r) => r.entity) || [];

    if (!entity?.siblingsSearch?.count || !siblings.length) {
        return entity;
    }

    const isPrimary = shouldEntityBeTreatedAsPrimary(entity);

    const mergedSiblings: any = siblings.reduce(
        (prev, current) =>
            merge(clean(isPrimary ? current : prev), clean(isPrimary ? prev : current), {
                arrayMerge: combineMerge,
                customMerge: customMerge.bind({}, isPrimary),
            }),
        entity,
    );

    // deepmerge copies a null from the primary over a real value, and it never calls
    // customMerge for nulls. clean() also cannot delete a null when the property is
    // non-configurable, which is how GraphQL results show up. The fallback has to walk
    // nested objects: properties.created, createdActor, description, qualifiedName, and
    // lastModified all live under properties, so a root-only check leaves them null.
    const secondarySibling = isPrimary ? siblings[0] : entity;
    const combinedBaseEntity = fillNullsFromSecondary(mergedSiblings, secondarySibling);

    // Force the urn of the combined entity to the current entity urn.
    combinedBaseEntity.urn = entity.urn;

    combinedBaseEntity.properties = {
        ...combinedBaseEntity.properties,
        externalUrl: entity?.properties?.externalUrl,
    };

    return combinedBaseEntity;
};

export const combineEntityDataWithSiblings = <T>(baseEntity: T): T => {
    if (!baseEntity) {
        return baseEntity;
    }
    const baseEntityKey = Object.keys(baseEntity)[0];
    const extractedBaseEntity = baseEntity[baseEntityKey];

    if (!extractedBaseEntity?.siblingsSearch?.count) {
        return baseEntity;
    }

    const combinedBaseEntity = combineEntityWithSiblings(extractedBaseEntity);

    return { [baseEntityKey]: combinedBaseEntity } as unknown as T;
};

export type CombinedEntity = {
    entity: Entity;
    matchedEntities?: Array<Entity>;
};

type CombinedEntityResult =
    | {
          skipped: true;
      }
    | {
          skipped: false;
          combinedEntity: CombinedEntity;
      };

function combineSiblingsForEntity(entity: Entity, visitedSiblingUrns: Set<string>): CombinedEntityResult {
    if (visitedSiblingUrns.has(entity.urn)) return { skipped: true };

    const combinedEntity: CombinedEntity = { entity: combineEntityWithSiblings({ ...entity }) };
    const siblings =
        (combinedEntity.entity as GenericEntityProperties).siblingsSearch?.searchResults?.map((r) => r.entity) ?? [];
    const isPrimary = (combinedEntity.entity as GenericEntityProperties).siblings?.isPrimary;
    const siblingUrns = siblings.map((sibling) => sibling?.urn);

    if (siblingUrns.length > 0) {
        combinedEntity.matchedEntities = isPrimary
            ? [stripSiblingsFromEntity(combinedEntity.entity), ...siblings]
            : [...siblings, stripSiblingsFromEntity(combinedEntity.entity)];

        combinedEntity.matchedEntities = combinedEntity.matchedEntities.filter(
            (resultToFilter) => (resultToFilter as Dataset).exists,
        );

        siblingUrns.forEach((urn) => urn && visitedSiblingUrns.add(urn));
    }

    return { combinedEntity, skipped: false };
}

export function createSiblingEntityCombiner() {
    const visitedSiblingUrns: Set<string> = new Set();
    return (entity: Entity) => combineSiblingsForEntity(entity, visitedSiblingUrns);
}

// used to determine whether sibling entities should be shown merged or not
export const SEPARATE_SIBLINGS_URL_PARAM = 'separate_siblings';

// used to determine whether sibling entities should be shown merged or not
export function useIsSeparateSiblingsMode() {
    const showSeparateSiblings = useIsShowSeparateSiblingsEnabled();
    const location = useLocation();
    const params = QueryString.parse(location.search, { arrayFormat: 'comma' });

    return showSeparateSiblings || params[SEPARATE_SIBLINGS_URL_PARAM] === 'true';
}

/**
 * `siblingPlatforms` in GenericEntityProperties always puts the primary first.
 * This method allows getting sibling platforms without considering the primary.
 */
export function useGetSiblingPlatforms() {
    const { entityData } = useEntityData();
    const isPrimary = entityData?.siblings?.isPrimary ?? false;
    return {
        entityPlatform: isPrimary ? entityData?.siblingPlatforms?.[0] : entityData?.siblingPlatforms?.[1],
        siblingPlatform: isPrimary ? entityData?.siblingPlatforms?.[1] : entityData?.siblingPlatforms?.[0],
    };
}
