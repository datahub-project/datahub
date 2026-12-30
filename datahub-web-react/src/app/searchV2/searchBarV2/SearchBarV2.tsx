import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useTheme } from 'styled-components';
import styled from 'styled-components/macro';

import ViewSelectContextProvider from '@app/entityV2/view/select/ViewSelectContext';
import ViewsExternalDropdown from '@app/entityV2/view/select/ViewsExternalDropdown';
import { SearchBarProps } from '@app/searchV2/SearchBar';
import useAppliedFilters from '@app/searchV2/filtersV2/context/useAppliedFilters';
import AutocompletePlaceholder from '@app/searchV2/searchBarV2/components/AutocompletePlaceholder';
import SearchBarDropdown from '@app/searchV2/searchBarV2/components/SearchBarDropdown';
import SearchBarInput from '@app/searchV2/searchBarV2/components/SearchBarInput';
import Skeleton from '@app/searchV2/searchBarV2/components/Skeleton';
import {
    AUTOCOMPLETE_DROPDOWN_ALIGN,
    AUTOCOMPLETE_DROPDOWN_ALIGN_WITH_NEW_NAV_BAR,
} from '@app/searchV2/searchBarV2/constants';
import useFiltersMapFromQueryParams from '@app/searchV2/searchBarV2/hooks/useFiltersMapFromQueryParams';
import useFocusElementByCommandK from '@app/searchV2/searchBarV2/hooks/useFocusSearchBarByCommandK';
import useOptions from '@app/searchV2/searchBarV2/hooks/useOptions';
import { useSearchBarData } from '@app/searchV2/searchBarV2/hooks/useSearchBarData';
import useSelectOption from '@app/searchV2/searchBarV2/hooks/useSelectOption';
import useSelectedView from '@app/searchV2/searchBarV2/hooks/useSelectedView';
import useSubpixelDropdownOffset from '@app/searchV2/searchBarV2/hooks/useSubpixelDropdownOffset';
import { MIN_CHARACTER_COUNT_FOR_SEARCH, SEARCH_BAR_CLASS_NAME } from '@app/searchV2/utils/constants';
import filterSearchQuery from '@app/searchV2/utils/filterSearchQuery';
import { useAppConfig, useIsShowSeparateSiblingsEnabled } from '@app/useAppConfig';
import { getCommandKShortcutLabel } from '@app/utils/checkIfMac';
import { radius, spacing } from '@src/alchemy-components';
import { AutoComplete } from '@src/alchemy-components/components/AutoComplete';
import { SearchBarApi } from '@src/types.generated';

const Wrapper = styled.div``;

const StyledAutocomplete = styled(AutoComplete)`
    width: 100%;

    // antd's focus ring on the select sticks out past the search bar's card; the input has its own focus style
    && .ant-select-selector {
        box-shadow: none;
    }
`;

const StyledViewsExternalDropdown = styled(ViewsExternalDropdown)`
    // FYI: compensate wrapper's size of the search bar
    margin: -8px 8px 0 8px;
    padding-right: 16px;
`;

interface SearchBarV2Props extends SearchBarProps {
    width?: string;
    viewsInPopover?: boolean;
}

/**
 * Represents the search bar appearing in the default header view.
 */
export const SearchBarV2 = ({
    id,
    isLoading,
    initialQuery,
    placeholderText,
    onSearch,
    fixAutoComplete,
    showCommandK = false,
    viewsEnabled = false,
    viewsInPopover = true,
    combineSiblings = false,
    hideRecommendations,
    onFocus,
    onBlur,
    showViewAllResults = false,
    isShowNavBarRedesign,
    width,
}: SearchBarV2Props) => {
    const { t } = useTranslation('search');
    const appConfig = useAppConfig();
    const theme = useTheme();
    const showAutoCompleteResults = appConfig?.config?.featureFlags?.showAutoCompleteResults;
    const isShowSeparateSiblingsEnabled = useIsShowSeparateSiblingsEnabled();
    const shouldCombineSiblings = isShowSeparateSiblingsEnabled ? false : combineSiblings;

    const resolvedPlaceholder = showCommandK
        ? t('searchBar.placeholderWithShortcut', {
              message: placeholderText,
              shortcut: getCommandKShortcutLabel(),
          })
        : placeholderText;

    const isComposingRef = useRef(false);

    // State for what the user sees in the input field. Updates on every keystroke.
    const [inputValue, setInputValue] = useState<string>(initialQuery || '');
    // State for what is actually used to fetch search results. Updates only when stable.
    const [searchQuery, setSearchQuery] = useState<string>(initialQuery || '');
    const [isDropdownVisible, setIsDropdownVisible] = useState(false);
    const [isSearchInputFocused, setIsSearchInputFocused] = useState(false);
    const [hasUserTyped, setHasUserTyped] = useState(false);
    const [isViewsDropdownOpened, setIsViewsDropdownOpened] = useState(false);
    const filtersFromQueryParams = useFiltersMapFromQueryParams();
    const { appliedFilters, hasAppliedFilters, flatAppliedFilters, clear, updateFieldFilters } =
        useAppliedFilters(filtersFromQueryParams);
    const { hasSelectedView, clearSelectedView } = useSelectedView();
    const {
        entitiesWithMatchedFields,
        facets,
        loading: isDataLoading,
        searchAPIVariant,
    } = useSearchBarData(searchQuery, appliedFilters, {
        isActive: isSearchInputFocused || isDropdownVisible,
        initialQuery: initialQuery || '',
        hasUserTyped,
    });

    const searchInputRef = useRef(null);
    const wrapperRef = useRef<HTMLDivElement>(null);
    const dropdownTranslate = useSubpixelDropdownOffset(wrapperRef, isDropdownVisible);
    useFocusElementByCommandK(searchInputRef, !showCommandK);

    const isSearching = useMemo(() => {
        const minimalLengthOfQuery = searchAPIVariant === SearchBarApi.SearchAcrossEntities ? 3 : 1;
        const hasSearchQuery = searchQuery.length >= minimalLengthOfQuery;
        const hasAnyAppliedFilters = flatAppliedFilters.length > 0;
        return hasSearchQuery || hasAnyAppliedFilters;
    }, [searchQuery, flatAppliedFilters, searchAPIVariant]);

    const options = useOptions(
        searchQuery,
        showViewAllResults,
        entitiesWithMatchedFields,
        !!isDataLoading,
        shouldCombineSiblings,
        isSearching,
        showAutoCompleteResults,
        hideRecommendations,
    );

    const clearQueryAndFilters = useCallback(() => {
        setInputValue('');
        setSearchQuery('');
        clear();
    }, [clear]);

    const selectOption = useSelectOption(onSearch, flatAppliedFilters);

    // clear filters when this search bar is unmounted (ie. going from search results to home page)
    useEffect(() => () => clearQueryAndFilters(), [clearQueryAndFilters]);

    const onSearchHandler = useCallback(() => {
        const filteredSearchQuery = filterSearchQuery(inputValue || '').normalize(); // Use inputValue for submitting
        let cleanedQuery = filteredSearchQuery.trim();
        if (cleanedQuery.length === 0) {
            cleanedQuery = '*';
        } else if (!cleanedQuery.includes('*') && cleanedQuery.length < MIN_CHARACTER_COUNT_FOR_SEARCH) {
            cleanedQuery = `${cleanedQuery}*`;
        }
        onSearch(filteredSearchQuery, flatAppliedFilters);
        setIsDropdownVisible(false);
    }, [inputValue, flatAppliedFilters, onSearch]);

    const onSelectHandler = useCallback(
        (value, option) => {
            selectOption(value, option);
            setIsDropdownVisible(false);
        },
        [selectOption],
    );

    const onChangeHandler = useCallback(
        (value: string) => {
            const filteredQuery = filterSearchQuery(value);
            // Always update the visible input value immediately
            setInputValue(filteredQuery);

            // If not composing, also update the stable search query
            if (!isComposingRef.current) {
                setSearchQuery(filteredQuery);
                setHasUserTyped(true);
            }
            if (filteredQuery === '') {
                clear();
            }
        },
        [clear],
    );

    const handleCompositionStart = useCallback(() => {
        isComposingRef.current = true;
    }, []);

    const handleCompositionEnd = useCallback((event: React.CompositionEvent<HTMLInputElement>) => {
        isComposingRef.current = false;
        // sync the stable search query with the final composed value.
        const finalValue = event.currentTarget.value;
        const filteredQuery = filterSearchQuery(finalValue);
        setSearchQuery(filteredQuery);
        setHasUserTyped(true);
    }, []);

    const onDropdownVisibilityChangeHandler = useCallback((isOpen) => setIsDropdownVisible(isOpen), []);

    const onFocusHandler = useCallback(() => {
        setIsSearchInputFocused(true);
        onFocus?.();
    }, [onFocus]);

    const onBlurHandler = useCallback(() => {
        setIsSearchInputFocused(false);
        onBlur?.();
    }, [onBlur]);

    const onClearFiltersAndSelectedViewHandler = useCallback(() => {
        clear();
        clearSelectedView();
    }, [clear, clearSelectedView]);

    const onViewsClickHandler = useCallback(() => {
        // automatically close the dropdown by clicking on the views button
        setIsDropdownVisible(false);
    }, []);

    const onClearHandler = useCallback(() => clearQueryAndFilters(), [clearQueryAndFilters]);

    if (isLoading) return <Skeleton />;

    return (
        <ViewSelectContextProvider isOpen={isViewsDropdownOpened} onOpenChange={setIsViewsDropdownOpened}>
            <Wrapper ref={wrapperRef} id={id} className={SEARCH_BAR_CLASS_NAME} data-testid="v2-search-bar-wrapper">
                <StyledViewsExternalDropdown disabled={viewsInPopover}>
                    <StyledAutocomplete
                        dataTestId="search-bar"
                        defaultActiveFirstOption={false}
                        options={options}
                        filterOption={false}
                        dropdownRender={(menu) => (
                            <SearchBarDropdown
                                menu={menu}
                                query={searchQuery}
                                filters={appliedFilters}
                                updateFilters={updateFieldFilters}
                                facets={facets}
                                isSearching={isSearching}
                            />
                        )}
                        notFoundContent={
                            <AutocompletePlaceholder
                                hasAppliedFilters={hasAppliedFilters}
                                hasSelectedView={hasSelectedView}
                                isSearching={isSearching}
                                onClearFilters={onClearFiltersAndSelectedViewHandler}
                            />
                        }
                        dropdownMatchSelectWidth
                        onSelect={onSelectHandler}
                        defaultValue={initialQuery || undefined}
                        value={inputValue}
                        onSearch={onChangeHandler}
                        dropdownAlign={
                            isShowNavBarRedesign
                                ? AUTOCOMPLETE_DROPDOWN_ALIGN_WITH_NEW_NAV_BAR
                                : AUTOCOMPLETE_DROPDOWN_ALIGN
                        }
                        onClear={onClearHandler}
                        dropdownStyle={{
                            maxHeight: 1000,
                            overflowY: 'visible',
                            position: (fixAutoComplete && 'fixed') || 'relative',
                            backgroundColor: theme.colors.bgSurface,
                            boxShadow: theme.colors.shadowXl,
                            translate: dropdownTranslate,
                            ...(isShowNavBarRedesign
                                ? {
                                      padding: spacing.xsm,
                                      borderRadius: `${radius.none} ${radius.none} ${radius.lg} ${radius.lg}`,
                                      // keeps the dropdown's shadow off the search bar card it continues
                                      clipPath: 'inset(0 -100px -100px -100px)',
                                  }
                                : {}),
                        }}
                        onDropdownVisibleChange={onDropdownVisibilityChangeHandler}
                        open={isDropdownVisible}
                        dropdownContentHeight={480}
                        clickOutsideWidth={width === '100%' ? '100%' : undefined}
                        shouldPreventOptionSelectingByMouseMove
                    >
                        <SearchBarInput
                            defaultValue={initialQuery || undefined}
                            placeholder={resolvedPlaceholder}
                            onSearch={onSearchHandler}
                            onFocus={onFocusHandler}
                            onBlur={onBlurHandler}
                            onViewsClick={onViewsClickHandler}
                            onClear={clearQueryAndFilters}
                            ref={searchInputRef}
                            isDropdownOpened={isDropdownVisible}
                            viewsEnabled={viewsEnabled}
                            viewsWithPopover={viewsInPopover}
                            isViewsSelectOpened={isViewsDropdownOpened}
                            setIsViewsSelectOpened={setIsViewsDropdownOpened}
                            width={width}
                            onCompositionStart={handleCompositionStart}
                            onCompositionEnd={handleCompositionEnd}
                        />
                    </StyledAutocomplete>
                </StyledViewsExternalDropdown>
            </Wrapper>
        </ViewSelectContextProvider>
    );
};
