import { Button, Checkbox, Text } from '@components';
import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretUp } from '@phosphor-icons/react/dist/csr/CaretUp';
import React, { useState } from 'react';
import styled from 'styled-components';

import { generateColor } from '@app/entityV2/shared/components/styled/StyledTag';
import ParentEntities from '@app/searchV2/filters/ParentEntities';
import { Label } from '@app/searchV2/filters/styledComponents';
import { FilterOptionType } from '@app/searchV2/filters/types';
import {
    FilterEntityIcon,
    getFilterIconAndLabel,
    getParentEntities,
    isAnyOptionSelected,
    isFilterOptionSelected,
} from '@app/searchV2/filters/utils';
import {
    DOMAINS_FILTER_NAME,
    ENTITY_SUB_TYPE_FILTER_NAME,
    MAX_COUNT_VAL,
    TAGS_FILTER_NAME,
    TYPE_NAMES_FILTER_NAME,
} from '@app/searchV2/utils/constants';
import { formatNumber } from '@app/sharedV2/formatNumber';
import TagPill from '@app/sharedV2/tags/TagPill';
import { capitalizeFirstLetterOnly } from '@app/sharedV2/textUtil';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity, EntityType, Tag } from '@types';

const FilterOptionWrapper = styled.div<{ addPadding?: boolean }>`
    display: flex;
    align-items: center;
    border-radius: 8px;
    margin: 0px 4px;

    ${(props) => props.addPadding && 'padding-left: 16px;'}
    &:hover {
        background-color: ${(props) => props.theme.colors.bgSurface};
    }
`;

const OptionRow = styled.div`
    padding: 12px;
    width: 100%;
    height: 100%;
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 14px;
    cursor: pointer;
`;

const CheckboxContent = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
`;

export const TagColor = styled.span<{ color: string; colorHash?: string | null }>`
    height: 8px;
    width: 8px;
    border-radius: 50%;
    background-color: ${(props) => (props.color ? props.color : generateColor.hex(props.colorHash))};
    margin-right: 3px;
`;

const CountText = styled(Text)`
    margin-left: 6px;
`;

const LabelCountWrapper = styled.div`
    display: flex;
    align-items: baseline;
`;

const ArrowButton = styled(Button)`
    margin-left: 4px;
`;

const ParentWrapper = styled.div`
    max-width: 220px;
    font-size: 12px;
`;

const LabelWrapper = styled.div`
    line-height: normal;
`;

interface Props {
    filterOption: FilterOptionType;
    selectedFilterOptions: FilterOptionType[];
    setSelectedFilterOptions: (filterValues: FilterOptionType[]) => void;
    nestedOptions?: FilterOptionType[];
    addPadding?: boolean;
    includeCount?: boolean;
}

export default function FilterOption({
    filterOption,
    selectedFilterOptions,
    setSelectedFilterOptions,
    nestedOptions,
    addPadding,
    includeCount = true,
}: Props) {
    const [areChildrenVisible, setAreChildrenVisible] = useState(true);
    const { field, value, count, entity } = filterOption;
    const entityRegistry = useEntityRegistry();
    const { icon, label } = getFilterIconAndLabel(
        field,
        value,
        entityRegistry,
        entity || null,
        14,
        filterOption.displayName,
    );
    const showParentEntityPath = field === DOMAINS_FILTER_NAME && entity?.type === EntityType.Domain;
    const isSubTypeFilter = field === TYPE_NAMES_FILTER_NAME;
    const isTagOption = field === TAGS_FILTER_NAME && entity?.type === EntityType.Tag;
    const parentEntities: Entity[] = getParentEntities(entity as Entity) || [];

    const getCountText = () => {
        // only entity type filters return 10,000 max aggs
        return count === MAX_COUNT_VAL && field === ENTITY_SUB_TYPE_FILTER_NAME ? '10k+' : formatNumber(count);
    };

    function updateFilterValues() {
        if (isFilterOptionSelected(selectedFilterOptions, value)) {
            setSelectedFilterOptions(selectedFilterOptions.filter((option) => option.value !== value));
        } else {
            // if selecting parent filter, remove nested filter values
            const filteredSelectedOptions = selectedFilterOptions.filter(
                (o) => !nestedOptions?.some((nestedOption) => nestedOption.value === o.value),
            );
            setSelectedFilterOptions([...filteredSelectedOptions, filterOption]);
        }
    }

    return (
        <>
            <FilterOptionWrapper addPadding={addPadding}>
                <OptionRow onClick={updateFilterValues} data-testid={`filter-option-${label}`}>
                    <Checkbox
                        isChecked={isFilterOptionSelected(selectedFilterOptions, value)}
                        // show indeterminate if a nested option is selected
                        isIntermediate={isAnyOptionSelected(
                            selectedFilterOptions,
                            nestedOptions?.map((o) => o.value),
                        )}
                        onCheckboxChange={updateFilterValues}
                    />
                    <CheckboxContent>
                        {!isTagOption && <FilterEntityIcon field={field} entity={entity} icon={icon} />}
                        <LabelWrapper className="test-label">
                            {!showParentEntityPath && parentEntities.length > 0 && (
                                <ParentWrapper>
                                    <ParentEntities parentEntities={parentEntities} />
                                </ParentWrapper>
                            )}
                            <LabelCountWrapper>
                                {isTagOption ? (
                                    <TagPill
                                        name={String(label)}
                                        color={(entity as Tag).properties?.colorHex}
                                        colorHash={entity?.urn}
                                        size="sm"
                                    />
                                ) : (
                                    <Label tooltip={label} showArrow={false}>
                                        {isSubTypeFilter ? capitalizeFirstLetterOnly(label as string) : label}
                                    </Label>
                                )}
                                {includeCount && (
                                    <CountText type="span" size="sm" color="textSecondary">
                                        {getCountText()}
                                    </CountText>
                                )}
                                {nestedOptions && nestedOptions.length > 0 && (
                                    <ArrowButton
                                        variant="text"
                                        color="gray"
                                        size="xs"
                                        isCircle
                                        icon={{ icon: areChildrenVisible ? CaretDown : CaretUp, size: 'sm' }}
                                        onClick={(e) => {
                                            // The row toggles the filter on click; the arrow only expands children.
                                            e.stopPropagation();
                                            setAreChildrenVisible(!areChildrenVisible);
                                        }}
                                    />
                                )}
                            </LabelCountWrapper>
                        </LabelWrapper>
                    </CheckboxContent>
                </OptionRow>
            </FilterOptionWrapper>
            {areChildrenVisible && (
                <>
                    {nestedOptions?.map((option) => (
                        <FilterOption
                            key={option.value}
                            filterOption={option}
                            selectedFilterOptions={selectedFilterOptions}
                            setSelectedFilterOptions={setSelectedFilterOptions}
                            addPadding
                        />
                    ))}
                </>
            )}
        </>
    );
}
