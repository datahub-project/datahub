import { Buildings } from '@phosphor-icons/react/dist/csr/Buildings';
import { CheckCircle } from '@phosphor-icons/react/dist/csr/CheckCircle';
import { Plus } from '@phosphor-icons/react/dist/csr/Plus';
import { PlusCircle } from '@phosphor-icons/react/dist/csr/PlusCircle';
import { Prohibit } from '@phosphor-icons/react/dist/csr/Prohibit';
import i18next from 'i18next';
import React from 'react';

import { STRUCTURED_PROPERTIES_FILTER_NAME } from '@app/search/utils/constants';
import {
    FieldType,
    FilterOperatorInfo,
    FilterOperatorType,
    FilterPredicate,
    FrontendFilterOperator,
} from '@app/searchV2/filters/types';
import { getIsDateRangeFilter, getIsNumberFilter } from '@app/searchV2/filters/utils';
import {
    CONTAINER_FILTER_NAME,
    DOMAINS_FILTER_NAME,
    ENTITY_SUB_TYPE_FILTER_NAME,
    PARENT_DOCUMENT_FILTER_NAME,
    PLATFORM_FILTER_NAME,
} from '@src/app/search/utils/constants';

import { FilterOperator } from '@types';

const HIERARCHICAL_FILTER_FIELDS = new Set([DOMAINS_FILTER_NAME, CONTAINER_FILTER_NAME, PARENT_DOCUMENT_FILTER_NAME]);

/**
 * This is a flat version of the supported search filtering operations that can be applied
 * for a given field. It dictates what options are shown to the user.
 *
 * We map these into the backend model, which is split into 2 fields:
 *
 * - operator: the operator to apply
 * - negated: whether to negate the operator
 *
 */
export const EQUALS_OPERATOR = {
    type: FilterOperatorType.EQUALS,
    get text() {
        return i18next.t('search:operator.equals');
    },
    get pluralText() {
        return i18next.t('search:operator.isAnyOf');
    },
    filter: {
        operator: FilterOperator.Equal,
        negated: false,
    },
    icon: <Plus />,
};

export const ALL_EQUALS_OPERATOR = {
    type: FilterOperatorType.ALL_EQUALS,
    get text() {
        return i18next.t('search:operator.equals');
    },
    get pluralText() {
        return i18next.t('search:operator.isAllOf');
    },
    filter: {
        operator: FrontendFilterOperator.AllEqual,
        negated: false,
    },
    icon: <PlusCircle />,
};

export const EXISTS_OPERATOR = {
    type: FilterOperatorType.EXISTS,
    get text() {
        return i18next.t('search:operator.exists');
    },
    filter: {
        operator: FilterOperator.Exists,
        negated: false,
    },
    icon: <CheckCircle />,
};

export const NOT_EQUALS_OPERATOR = {
    type: FilterOperatorType.NOT_EQUALS,
    get text() {
        return i18next.t('search:operator.doesNotEqual');
    },
    get pluralText() {
        return i18next.t('search:operator.isNotAnyOf');
    },
    filter: {
        operator: FilterOperator.Equal,
        negated: true,
    },
    icon: <Prohibit />,
};

export const NOT_EXISTS_OPERATOR = {
    type: FilterOperatorType.NOT_EXISTS,
    get text() {
        return i18next.t('search:operator.doesNotExist');
    },
    filter: {
        operator: FilterOperator.Exists,
        negated: true,
    },
    icon: <Prohibit />,
};

export const WITHIN_OPERATOR = {
    type: FilterOperatorType.WITHIN,
    get text() {
        return i18next.t('search:operator.within');
    },
    filter: {
        operator: FilterOperator.DescendantsIncl,
        negated: false,
    },
    icon: <Buildings />,
};

const CONTAINS_OPERATOR = {
    type: FilterOperatorType.CONTAINS,
    get text() {
        return i18next.t('search:operator.contains');
    },
    get pluralText() {
        return i18next.t('search:operator.containsAnyOf');
    },
    filter: {
        operator: FilterOperator.Contain,
        negated: false,
    },
};

const NOT_CONTAINS_OPERATOR = {
    type: FilterOperatorType.NOT_CONTAINS,
    get text() {
        return i18next.t('search:operator.doesNotContain');
    },
    get pluralText() {
        return i18next.t('search:operator.doesNotContainAnyOf');
    },
    filter: {
        operator: FilterOperator.Contain,
        negated: true,
    },
};

const GREATER_THAN_OPERATOR = {
    type: FilterOperatorType.GREATER_THAN,
    get text() {
        return i18next.t('search:operator.isGreaterThan');
    },
    filter: {
        operator: FilterOperator.GreaterThan,
        negated: false,
    },
};

const GREATER_THAN_OR_EQUALS_OPERATOR = {
    type: FilterOperatorType.GREATER_THAN_OR_EQUALS,
    get text() {
        return i18next.t('search:operator.isGreaterThanOrEqualTo');
    },
    filter: {
        operator: FilterOperator.GreaterThanOrEqualTo,
        negated: false,
    },
};

const LESS_THAN_OPERATOR = {
    type: FilterOperatorType.LESS_THAN,
    get text() {
        return i18next.t('search:operator.isLessThan');
    },
    filter: {
        operator: FilterOperator.LessThan,
        negated: false,
    },
};

const LESS_THAN_OR_EQUALS_OPERATOR = {
    type: FilterOperatorType.LESS_THAN_OR_EQUALS,
    get text() {
        return i18next.t('search:operator.isLessThanOrEqualTo');
    },
    filter: {
        operator: FilterOperator.LessThanOrEqualTo,
        negated: false,
    },
};

const SUPPORTED_OPERATORS: FilterOperatorInfo[] = [
    EQUALS_OPERATOR,
    ALL_EQUALS_OPERATOR,
    NOT_EQUALS_OPERATOR,
    EXISTS_OPERATOR,
    NOT_EXISTS_OPERATOR,
    WITHIN_OPERATOR,
    CONTAINS_OPERATOR,
    NOT_CONTAINS_OPERATOR,
    GREATER_THAN_OPERATOR,
    GREATER_THAN_OR_EQUALS_OPERATOR,
    LESS_THAN_OPERATOR,
    LESS_THAN_OR_EQUALS_OPERATOR,
];

export const SEARCH_FILTER_CONDITION_TYPE_TO_INFO = new Map<FilterOperatorType, FilterOperatorInfo>(
    SUPPORTED_OPERATORS.map((condition) => [condition.type, condition]),
);

// Fallback used when we don't know the type of the field.
const BASE_CONDITION_TYPES = [
    FilterOperatorType.EQUALS,
    FilterOperatorType.ALL_EQUALS,
    FilterOperatorType.NOT_EQUALS,
    FilterOperatorType.EXISTS,
    FilterOperatorType.NOT_EXISTS,
];

const TEXT_CONDITION_TYPES = [FilterOperatorType.CONTAINS, FilterOperatorType.NOT_CONTAINS, ...BASE_CONDITION_TYPES];

const BUCKETED_TIMESTAMP_CONDITION_TYPES = [FilterOperatorType.GREATER_THAN, FilterOperatorType.LESS_THAN];

const COMPARISON_CONDITION_TYPES = [
    FilterOperatorType.GREATER_THAN,
    FilterOperatorType.GREATER_THAN_OR_EQUALS,
    FilterOperatorType.LESS_THAN,
    FilterOperatorType.LESS_THAN_OR_EQUALS,
];

const NUMBER_CONDITION_TYPES = [...COMPARISON_CONDITION_TYPES, ...BASE_CONDITION_TYPES];

const BROWSE_CONDITION_TYPES = [FilterOperatorType.EQUALS];

const BOOLEAN_CONDITION_TYPES = [FilterOperatorType.EQUALS, FilterOperatorType.NOT_EQUALS];

const PLURAL_ONLY_CONDITION_TYPES = [FilterOperatorType.ALL_EQUALS];

const FIELDS_WITHOUT_ALL_EQUALS_OPERATOR = [PLATFORM_FILTER_NAME, ENTITY_SUB_TYPE_FILTER_NAME];

const applyFiltersToOperatorOptions = (fieldName: string, operatorOptions: FilterOperatorInfo[], isPlural: boolean) => {
    const excludePluralConditions = FIELDS_WITHOUT_ALL_EQUALS_OPERATOR.includes(fieldName);
    return isPlural && !excludePluralConditions
        ? operatorOptions
        : operatorOptions.filter((o) => !PLURAL_ONLY_CONDITION_TYPES.includes(o.type));
};

/**
 * How we determine which condition options to show after a user has selected a specific field to filter on?
 * We do this using the type of the field, which we can determine from the predicate.
 *
 * @param predicate
 * @returns
 */
export const getOperatorOptionsForPredicate = (predicate: FilterPredicate, isPlural: boolean): FilterOperatorInfo[] => {
    const isDateRangeFilter = getIsDateRangeFilter(predicate.field);
    if (isDateRangeFilter) {
        return BUCKETED_TIMESTAMP_CONDITION_TYPES.map((type) => SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type)!);
    }
    // Numeric structured properties are aggregated like enums, but also support range comparisons.
    if (isNumberPredicate(predicate)) {
        // A comparison needs a value: from "exists" (no values) it would send an empty range to the backend.
        const conditionTypes = predicate.values.length ? NUMBER_CONDITION_TYPES : BASE_CONDITION_TYPES;
        const numberOptions = conditionTypes
            .map((type) => SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type))
            .filter((info): info is FilterOperatorInfo => !!info);
        return applyFiltersToOperatorOptions(predicate.field.field, numberOptions, isPlural);
    }
    let operatorOptions: FilterOperatorInfo[] = [];
    switch (predicate.field.type) {
        /* eslint-disable @typescript-eslint/no-non-null-assertion */
        case FieldType.TEXT:
            operatorOptions = TEXT_CONDITION_TYPES.map((type) => SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type)!);
            break;
        case FieldType.BOOLEAN:
            operatorOptions = BOOLEAN_CONDITION_TYPES.map((type) => SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type)!);
            break;
        case FieldType.BROWSE_PATH:
            operatorOptions = BROWSE_CONDITION_TYPES.map((type) => SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type)!);
            break;
        case FieldType.BUCKETED_TIMESTAMP:
            operatorOptions = BUCKETED_TIMESTAMP_CONDITION_TYPES.map(
                (type) => SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type)!,
            );
            break;
        // case FieldType.DATE:
        //     return DATE_CONDITION_TYPES.map((type) => SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type)!);
        default:
            operatorOptions = BASE_CONDITION_TYPES.map((type) => SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type)!);
            break;
        /* eslint-enable @typescript-eslint/no-non-null-assertion */
    }
    if (HIERARCHICAL_FILTER_FIELDS.has(predicate.field.field)) {
        operatorOptions = [WITHIN_OPERATOR, ...operatorOptions];
    }
    return applyFiltersToOperatorOptions(predicate.field.field, operatorOptions, isPlural);
};

export const convertBackendToFrontendOperatorType = ({
    operator,
    negated,
}: {
    operator: FilterOperator;
    negated: boolean;
}): FilterOperatorType | undefined => {
    return SUPPORTED_OPERATORS.find((info) => {
        return info.filter.operator === operator && info.filter.negated === negated;
    })?.type;
};

export const convertFrontendToBackendOperatorType = (
    type: FilterOperatorType,
): { operator: FilterOperator; negated: boolean } => {
    return SEARCH_FILTER_CONDITION_TYPE_TO_INFO.get(type)?.filter as any;
};

// Returns true if the operator accepts values.
export const operatorRequiresValues = (type: FilterOperatorType): boolean => {
    return type !== FilterOperatorType.EXISTS && type !== FilterOperatorType.NOT_EXISTS;
};

// Returns true if the operator compares against a single value (>, >=, <, <=).
export const isComparisonOperator = (type: FilterOperatorType): boolean => COMPARISON_CONDITION_TYPES.includes(type);

// Only numeric ranges use the inclusive comparisons; date ranges are written as strict > and <.
const INCLUSIVE_COMPARISON_TYPES = [FilterOperatorType.GREATER_THAN_OR_EQUALS, FilterOperatorType.LESS_THAN_OR_EQUALS];

/**
 * Whether a predicate is on a numeric structured property. The property's definition comes from the
 * response facets, which can be missing (for example when a range matches nothing). Without it, an
 * inclusive comparison on a structured property is taken as numeric: a date property never has one.
 */
export function isNumberPredicate(predicate: Pick<FilterPredicate, 'field' | 'operator'>): boolean {
    if (getIsNumberFilter(predicate.field)) return true;
    return (
        INCLUSIVE_COMPARISON_TYPES.includes(predicate.operator) &&
        !predicate.field.entity &&
        predicate.field.field.startsWith(STRUCTURED_PROPERTIES_FILTER_NAME)
    );
}
