import isEqual from 'lodash/isEqual';
import React, { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';

import { Dropdown } from '@components/components/Dropdown';
import { Loader } from '@components/components/Loader/Loader';
import { NoResultsFound } from '@components/components/Select/NoResultsFound';
import {
    ActionButtonsContainer,
    Container,
    DescriptionContainer,
    DropdownContainer,
    LabelContainer,
    OptionContainer,
    OptionLabel,
    OptionList,
    SelectBase,
    SelectLabel,
    SelectLabelContainer,
    StyledCheckbox,
    StyledIcon,
} from '@components/components/Select/components';
import DropdownSearchBar from '@components/components/Select/private/DropdownSearchBar';
import DropdownSelectAllOption from '@components/components/Select/private/DropdownSelectAllOption';
import SelectActionButtons from '@components/components/Select/private/SelectActionButtons';
import SelectLabelRenderer from '@components/components/Select/private/SelectLabelRenderer/SelectLabelRenderer';
import useSelectDropdown from '@components/components/Select/private/hooks/useSelectDropdown';
import { SelectOption, SelectProps } from '@components/components/Select/types';
import { Text } from '@components/components/Text';

const selectDefaults: Partial<SelectProps> = {
    label: '',
    size: 'md',
    showSearch: false,
    isDisabled: false,
    isReadOnly: false,
    isRequired: false,
    showClear: true,
    width: 255,
    isMultiSelect: false,
    showSelectAll: false,
    showDescriptions: false,
    filterResultsByQuery: true,
    ignoreMaxHeight: false,
};

export const SimpleSelect = <OptionType extends SelectOption = SelectOption>({
    options = [],
    label = selectDefaults.label,
    values,
    initialValues,
    onUpdate,
    onClear,
    onOpenChange,
    showSearch = selectDefaults.showSearch,
    autoFocusSearch = false,
    isDisabled = selectDefaults.isDisabled,
    isReadOnly = selectDefaults.isReadOnly,
    isRequired = selectDefaults.isRequired,
    showClear = selectDefaults.showClear,
    size = selectDefaults.size,
    icon,
    isMultiSelect = selectDefaults.isMultiSelect,
    placeholder,
    disabledValues = [],
    showSelectAll = selectDefaults.showSelectAll,
    selectAllLabel,
    showDescriptions = selectDefaults.showDescriptions,
    optionListTestId,
    optionDataTestId,
    renderCustomOptionText,
    renderCustomSelectedValue,
    filterResultsByQuery = selectDefaults.filterResultsByQuery,
    onSearchChange,
    combinedSelectedAndSearchOptions,
    optionListStyle,
    optionSwitchable,
    selectLabelProps,
    selectedOptionListStyle,
    position,
    applyHoverWidth,
    ignoreMaxHeight = selectDefaults.ignoreMaxHeight,
    isLoading = false,
    dataTestId,
    visibilityDeps,
    placement = 'bottomLeft',
    defaultOpen = false,
    renderSelectBase,
    renderOptionsFooter,
    sortSelectedFirst = true,
    emptyState,
    ...props
}: SelectProps<OptionType>) => {
    const { t } = useTranslation('alchemy');
    const { t: tc } = useTranslation('common.actions');
    const resolvedSelectAllLabel = selectAllLabel ?? tc('selectAll');
    const [searchQuery, setSearchQuery] = useState('');
    const [selectedValues, setSelectedValues] = useState<string[]>(initialValues || values || []);
    const selectRef = useRef<HTMLDivElement>(null);
    const dropdownRef = useRef<HTMLDivElement>(null);
    const triggerRef = useRef<HTMLDivElement>(null);
    const {
        isOpen,
        isVisible,
        close: closeDropdown,
        toggle: toggleDropdown,
    } = useSelectDropdown(defaultOpen, selectRef, dropdownRef, visibilityDeps);
    const [areAllSelected, setAreAllSelected] = useState(false);
    // The popup would copy the field's on-screen width when it opens, which is too narrow if that
    // happens mid-animation (a modal zooming in, say). Measure the bordered trigger's layout width,
    // unaffected by transforms, once it has mounted: on defaultOpen it mounts in the same render.
    const [triggerWidth, setTriggerWidth] = useState<number>();
    // While open, keep following it: a multi-select's trigger grows as pills are added.
    useLayoutEffect(() => {
        const trigger = triggerRef.current;
        if (!isOpen || !isVisible || !trigger) return undefined;
        setTriggerWidth(trigger.offsetWidth);
        if (typeof ResizeObserver === 'undefined') return undefined;
        const observer = new ResizeObserver(() => setTriggerWidth(trigger.offsetWidth));
        observer.observe(trigger);
        return () => observer.disconnect();
    }, [isOpen, isVisible]);
    const [openSelectedValues, setOpenSelectedValues] = useState<string[]>([]);

    useEffect(() => {
        if (values !== undefined && !isEqual(selectedValues, values)) {
            setSelectedValues(values);
        }
    }, [values, selectedValues]);

    useEffect(() => {
        setAreAllSelected(selectedValues.length === options.length);
    }, [options, selectedValues]);

    useEffect(() => {
        onOpenChange?.(isOpen);
    }, [isOpen, onOpenChange]);

    // The dropdown stays mounted between opens, so the input's own autoFocus only fires once.
    useEffect(() => {
        if (!isOpen || !showSearch || !autoFocusSearch) {
            return undefined;
        }
        const frame = requestAnimationFrame(() => dropdownRef.current?.querySelector('input')?.focus());
        return () => cancelAnimationFrame(frame);
    }, [isOpen, showSearch, autoFocusSearch]);

    useEffect(() => {
        if (isOpen) {
            setOpenSelectedValues(selectedValues);
        }
    }, [isOpen]); // eslint-disable-line react-hooks/exhaustive-deps

    const filteredOptions = useMemo(() => {
        const filtered = filterResultsByQuery
            ? options.filter((option) => option.label.toLowerCase().includes(searchQuery.toLowerCase()))
            : options;

        if (!isMultiSelect || openSelectedValues.length === 0 || !sortSelectedFirst) return filtered;

        const selectedSet = new Set(openSelectedValues);
        return [...filtered].sort((a, b) => {
            const aSelected = selectedSet.has(a.value) ? 0 : 1;
            const bSelected = selectedSet.has(b.value) ? 0 : 1;
            return aSelected - bSelected;
        });
    }, [options, searchQuery, filterResultsByQuery, isMultiSelect, openSelectedValues, sortSelectedFirst]);

    const handleSelectClick = useCallback(() => {
        if (!isDisabled && !isReadOnly) {
            toggleDropdown();
        }
    }, [toggleDropdown, isDisabled, isReadOnly]);

    const handleOptionChange = useCallback(
        (option: SelectOption) => {
            const updatedValues = selectedValues.includes(option.value)
                ? selectedValues.filter((val) => val !== option.value)
                : [...selectedValues, option.value];

            setSelectedValues(isMultiSelect ? updatedValues : [option.value]);
            if (onUpdate) {
                onUpdate(isMultiSelect ? updatedValues : [option.value]);
            }
            if (!isMultiSelect) closeDropdown();
        },
        [closeDropdown, onUpdate, isMultiSelect, selectedValues],
    );

    const handleClearSelection = useCallback(() => {
        setSelectedValues([]);
        setAreAllSelected(false);
        closeDropdown();
        if (onUpdate) {
            onUpdate([]);
        }
        if (onClear) {
            onClear();
        }
    }, [closeDropdown, onUpdate, onClear]);

    const handleSelectAll = () => {
        if (areAllSelected) {
            setSelectedValues([]);
            onUpdate?.([]);
        } else {
            const allValues = options.map((option) => option.value);
            setSelectedValues(allValues);
            onUpdate?.(allValues);
        }
        setAreAllSelected(!areAllSelected);
    };

    const handleSearchChange = (value: string) => {
        onSearchChange?.(value);
        setSearchQuery(value);
    };

    const finalOptions = combinedSelectedAndSearchOptions?.length ? combinedSelectedAndSearchOptions : options;

    return (
        <Container
            ref={selectRef}
            size={size || 'md'}
            width={props.width || 255}
            $minWidth={props.minWidth}
            $selectLabelVariant={selectLabelProps?.variant}
            isSelected={selectedValues.length > 0}
            data-testid={dataTestId}
        >
            {label && <SelectLabel onClick={handleSelectClick}>{label}</SelectLabel>}
            {isVisible && (
                <Dropdown
                    open={isOpen}
                    disabled={isDisabled}
                    placement={placement}
                    dropdownRender={() => (
                        <DropdownContainer
                            ref={dropdownRef}
                            style={{ minWidth: triggerWidth }}
                            ignoreMaxHeight={ignoreMaxHeight}
                            data-testid={dataTestId ? `${dataTestId}-dropdown` : undefined}
                        >
                            {showSearch && (
                                <DropdownSearchBar
                                    placeholder={t('search.placeholder')}
                                    value={searchQuery}
                                    onChange={(value) => handleSearchChange(value)}
                                    size={size}
                                    autoFocus={autoFocusSearch}
                                />
                            )}
                            <OptionList style={optionListStyle} data-testid={optionListTestId}>
                                {showSelectAll && isMultiSelect && (
                                    <DropdownSelectAllOption
                                        label={resolvedSelectAllLabel}
                                        selected={areAllSelected}
                                        disabled={disabledValues.length === options.length}
                                        onClick={() => !(disabledValues.length === options.length) && handleSelectAll()}
                                    />
                                )}
                                {isLoading ? (
                                    <Loader size="sm" />
                                ) : (
                                    !filteredOptions.length && (emptyState ?? <NoResultsFound />)
                                )}
                                {filteredOptions.map((option) => (
                                    <OptionLabel
                                        key={option.value}
                                        data-testid={optionDataTestId?.(option) ?? `option-${option.value}`}
                                        onClick={() => {
                                            const isOptionDisabled = !!disabledValues?.includes(option.value);
                                            if (!isOptionDisabled && !isMultiSelect) {
                                                if (optionSwitchable && selectedValues.includes(option.value)) {
                                                    handleClearSelection();
                                                } else {
                                                    handleOptionChange(option);
                                                }
                                            }
                                        }}
                                        isSelected={selectedValues.includes(option.value)}
                                        isMultiSelect={isMultiSelect}
                                        isDisabled={disabledValues?.includes(option.value)}
                                        applyHoverWidth={applyHoverWidth}
                                    >
                                        {isMultiSelect ? (
                                            <LabelContainer>
                                                {renderCustomOptionText ? (
                                                    renderCustomOptionText(option)
                                                ) : (
                                                    <span>{option.label}</span>
                                                )}
                                                <StyledCheckbox
                                                    onCheckboxChange={() => handleOptionChange(option)}
                                                    isChecked={selectedValues.includes(option.value)}
                                                    isDisabled={disabledValues?.includes(option.value)}
                                                    size="sm"
                                                />
                                            </LabelContainer>
                                        ) : (
                                            <OptionContainer>
                                                {renderCustomOptionText ? (
                                                    renderCustomOptionText(option)
                                                ) : (
                                                    <ActionButtonsContainer>
                                                        {option.icon}
                                                        <Text weight="semiBold" size="md">
                                                            {option.label}
                                                        </Text>
                                                    </ActionButtonsContainer>
                                                )}

                                                {!!option.description && (
                                                    <DescriptionContainer
                                                        style={{ maxWidth: props.descriptionMaxWidth }}
                                                    >
                                                        {option.description}
                                                    </DescriptionContainer>
                                                )}
                                            </OptionContainer>
                                        )}
                                    </OptionLabel>
                                ))}
                                {renderOptionsFooter?.()}
                            </OptionList>
                        </DropdownContainer>
                    )}
                >
                    {renderSelectBase ? (
                        renderSelectBase({
                            isOpened: isOpen,
                            onClick: handleSelectClick,
                        })
                    ) : (
                        <SelectBase
                            ref={triggerRef}
                            isDisabled={isDisabled}
                            isReadOnly={isReadOnly}
                            isRequired={isRequired}
                            isOpen={isOpen}
                            onClick={handleSelectClick}
                            fontSize={size}
                            data-testid={dataTestId ? `${dataTestId}-base` : undefined}
                            {...props}
                            position={position}
                        >
                            <SelectLabelContainer>
                                {icon && <StyledIcon icon={icon} size="lg" />}
                                <SelectLabelRenderer
                                    selectedValues={selectedValues}
                                    options={finalOptions}
                                    placeholder={placeholder || t('select.placeholder')}
                                    isMultiSelect={isMultiSelect}
                                    removeOption={handleOptionChange}
                                    disabledValues={disabledValues}
                                    showDescriptions={showDescriptions}
                                    renderCustomSelectedValue={renderCustomSelectedValue}
                                    selectedOptionListStyle={selectedOptionListStyle}
                                    {...(selectLabelProps || {})}
                                />
                            </SelectLabelContainer>
                            <SelectActionButtons
                                hasSelectedValues={selectedValues.length > 0}
                                isOpen={isOpen}
                                isDisabled={!!isDisabled}
                                isReadOnly={!!isReadOnly}
                                handleClearSelection={handleClearSelection}
                                fontSize={size}
                                showClear={!!showClear}
                            />
                        </SelectBase>
                    )}
                </Dropdown>
            )}
        </Container>
    );
};
