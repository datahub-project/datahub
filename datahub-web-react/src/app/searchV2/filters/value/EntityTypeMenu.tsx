/* eslint-disable import/no-cycle */
import React, { useState } from 'react';

import OptionsDropdownMenu from '@app/searchV2/filters/OptionsDropdownMenu';
import { mapFilterOption } from '@app/searchV2/filters/mapFilterOption';
import { FilterField, FilterValue, FilterValueOption } from '@app/searchV2/filters/types';
import { getEntityTypeMenuOptions } from '@app/searchV2/filters/value/EntityTypeMenu.utils';
import { OptionList } from '@app/searchV2/filters/value/styledComponents';
import {
    deduplicateOptions,
    useFilterOptionsBySearchQuery,
    useLoadAggregationOptions,
} from '@app/searchV2/filters/value/utils';
import { ENTITY_SUB_TYPE_FILTER_NAME, ENTITY_TYPE_MAX_AGG_VALUES } from '@app/searchV2/utils/constants';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { EntityType } from '@src/types.generated';

interface Props {
    field: FilterField;
    values: FilterValue[];
    defaultOptions: FilterValueOption[];
    onChangeValues: (newValues: FilterValue[]) => void;
    includeSubTypes?: boolean;
    includeCount?: boolean;
    className?: string;
    aggregationsEntityTypes?: Array<EntityType>;
    isRenderedInSubMenu?: boolean;
    showDefaultOptions?: boolean;
}

export default function EntityTypeMenu({
    field,
    values,
    defaultOptions,
    onChangeValues,
    includeSubTypes = true,
    includeCount = false,
    className,
    aggregationsEntityTypes,
    isRenderedInSubMenu,
    showDefaultOptions = true,
}: Props) {
    const entityRegistry = useEntityRegistry();
    const { displayName } = field;

    const [searchQuery, setSearchQuery] = useState<string | undefined>(undefined);

    const { options: aggOptions, loading: aggLoading } = useLoadAggregationOptions({
        field,
        visible: showDefaultOptions,
        includeCounts: includeCount,
        aggregationsEntityTypes,
        maxAggValues: ENTITY_TYPE_MAX_AGG_VALUES,
    });

    const allOptions = [...defaultOptions, ...deduplicateOptions(defaultOptions, aggOptions)];

    const localSearchOptions = useFilterOptionsBySearchQuery(allOptions, searchQuery);

    const filterMenuOptions = getEntityTypeMenuOptions({
        allOptions,
        aggOptions,
        matchingOptions: localSearchOptions,
        searchQuery,
        includeSubTypes,
    }).map(({ option, subTypeOptions }) => {
        const nestedOptions = subTypeOptions?.map((subTypeOption) => ({
            field: ENTITY_SUB_TYPE_FILTER_NAME,
            ...subTypeOption,
        }));
        return mapFilterOption({
            filterOption: {
                field: field.field,
                value: option.value,
                count: option.count,
                entity: option.entity,
                displayName: option.displayName,
            },
            includeCount,
            entityRegistry,
            selectedFilterOptions: values.map((value) => {
                return { field: field.field, value: value.value };
            }),
            setSelectedFilterOptions: (newOptions) =>
                onChangeValues(
                    newOptions.map((op) => {
                        return { field: field.field, value: op.value, entity: null };
                    }),
                ),
            nestedOptions,
        });
    });

    return (
        <OptionsDropdownMenu
            menu={
                <OptionList>
                    {filterMenuOptions.map((opt) => (
                        <React.Fragment key={opt.key}>{opt.label}</React.Fragment>
                    ))}
                </OptionList>
            }
            searchQuery={searchQuery || ''}
            updateSearchQuery={setSearchQuery}
            isLoading={aggLoading}
            searchPlaceholder={displayName}
            className={className}
            isRenderedInSubMenu={isRenderedInSubMenu}
        />
    );
}
