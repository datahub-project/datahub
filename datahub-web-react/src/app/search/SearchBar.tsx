import { MagnifyingGlass } from '@phosphor-icons/react/dist/csr/MagnifyingGlass';
import { XCircle } from '@phosphor-icons/react/dist/csr/XCircle';
import { AutoComplete, Button, Input } from 'antd';
import React, {
    EventHandler,
    MutableRefObject,
    SyntheticEvent,
    useCallback,
    useEffect,
    useMemo,
    useRef,
    useState,
} from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router';
import styled from 'styled-components/macro';

import analytics, { Event, EventType } from '@app/analytics';
import { useUserContext } from '@app/context/useUserContext';
import EntityRegistry from '@app/entityV2/EntityRegistry';
import { getEntityPath } from '@app/entityV2/shared/containers/profile/entityData';
import ViewAllSearchItem from '@app/search/ViewAllSearchItem';
import AutoCompleteItem from '@app/search/autoComplete/AutoCompleteItem';
import RecommendedOption from '@app/search/autoComplete/RecommendedOption';
import QuickFilters from '@app/search/autoComplete/quickFilters/QuickFilters';
import { EXACT_SEARCH_PREFIX } from '@app/search/utils/constants';
import filterSearchQuery from '@app/search/utils/filterSearchQuery';
import { getFiltersWithQuickFilter } from '@app/search/utils/filterUtils';
import { navigateToSearchUrl } from '@app/search/utils/navigateToSearchUrl';
import { ViewSelect } from '@app/search/view/select/ViewSelect';
import SectionHeader, { EntityTypeLabel } from '@app/searchV2/autoComplete/SectionHeader';
import { collectSuggestionUrns } from '@app/searchV2/searchAnalytics.utils';
import { useSearchId } from '@app/searchV2/useSearchId';
import { combineSiblingsInAutoComplete } from '@app/searchV2/utils/combineSiblingsInAutoComplete';
import usePrevious from '@app/sharedV2/usePrevious';
import { useIsShowSeparateSiblingsEnabled } from '@app/useAppConfig';
import { getCommandKShortcutLabel } from '@app/utils/checkIfMac';
import { useQuickFiltersContext } from '@providers/QuickFiltersContext';

import { useListRecommendationsQuery } from '@graphql/recommendations.generated';
import { AutoCompleteResultForEntity, EntityType, FacetFilterInput, ScenarioType } from '@types';

const StyledAutoComplete = styled(AutoComplete)`
    width: 100%;
    max-width: 650px;

    // The input draws its own rounded focus border, so the select's focus ring would show as a second frame.
    &&& .ant-select-selector {
        border: none;
        box-shadow: none;
    }
`;

const AutoCompleteContainer = styled.div`
    width: 100%;
    padding: 0 30px;
`;

const StyledSearchBar = styled(Input)`
    &&& {
        border-radius: 70px;
        height: 40px;
        font-size: 14px;
        color: ${(props) => props.theme.colors.textTertiary};
        background-color: ${(props) => props.theme.colors.bgSurface};
        border: 2px solid transparent;

        &:focus-within {
            border: 2px solid ${(props) => props.theme.colors.borderBrandFocused};
        }

        // antd 5 makes the input inherit the wrapper's color; the wrapper's tertiary color is meant for the prefix icons.
        > .ant-input {
            color: ${(props) => props.theme.colors.text};
        }
    }
    > .ant-input::placeholder {
        color: ${(props) => props.theme.colors.text};
    }
    .ant-input-clear-icon {
        height: 15px;
        width: 15px;
    }
`;

const ClearIcon = styled(XCircle).attrs({ weight: 'fill', size: 15 })``;

const ViewSelectContainer = styled.div`
    &&& {
        border-right: 1px solid ${(props) => props.theme.colors.border};
    }
`;

const SearchIcon = styled(MagnifyingGlass)`
    color: ${(props) => props.theme.colors.textSecondary};
`;

const EXACT_AUTOCOMPLETE_OPTION_TYPE = 'exact_query';
const RELEVANCE_QUERY_OPTION_TYPE = 'recommendation';

const renderRecommendedQuery = (query: string) => {
    return {
        value: query,
        label: <RecommendedOption text={query} />,
        type: RELEVANCE_QUERY_OPTION_TYPE,
    };
};

const handleStopPropagation: EventHandler<SyntheticEvent> = (e) => {
    e.stopPropagation();
};

interface Props {
    initialQuery?: string;
    placeholderText: string;
    suggestions: Array<AutoCompleteResultForEntity>;
    onSearch: (query: string, type?: EntityType, filters?: FacetFilterInput[]) => void;
    onQueryChange: (query: string) => void;
    style?: React.CSSProperties;
    inputStyle?: React.CSSProperties;
    autoCompleteStyle?: React.CSSProperties;
    entityRegistry: EntityRegistry;
    fixAutoComplete?: boolean;
    hideRecommendations?: boolean;
    showQuickFilters?: boolean;
    showCommandK?: boolean;
    viewsEnabled?: boolean;
    combineSiblings?: boolean;
    setIsSearchBarFocused?: (isSearchBarFocused: boolean) => void;
    onFocus?: () => void;
    onBlur?: () => void;
    showViewAllResults?: boolean;
    searchInputRef?: MutableRefObject<any>;
    dataTestId?: string;
}

const defaultProps = {
    style: undefined,
};

/**
 * Represents the search bar appearing in the default header view.
 */
export const SearchBar = ({
    initialQuery,
    placeholderText,
    suggestions,
    onSearch,
    onQueryChange,
    entityRegistry,
    style,
    inputStyle,
    autoCompleteStyle,
    fixAutoComplete,
    hideRecommendations,
    showQuickFilters,
    showCommandK = false,
    viewsEnabled = false,
    combineSiblings = false,
    setIsSearchBarFocused,
    onFocus,
    onBlur,
    showViewAllResults = false,
    dataTestId,
    ...props
}: Props) => {
    const { t } = useTranslation('search');
    const history = useHistory();
    const [searchQuery, setSearchQuery] = useState<string | undefined>(initialQuery);
    const [selected, setSelected] = useState<string>();
    const [isDropdownVisible, setIsDropdownVisible] = useState(false);
    const [isFocused, setIsFocused] = useState(false);
    const isShowSeparateSiblingsEnabled = useIsShowSeparateSiblingsEnabled();
    const finalCombineSiblings = isShowSeparateSiblingsEnabled ? false : combineSiblings;
    const resolvedPlaceholder = showCommandK
        ? t('searchBar.placeholderWithShortcut', {
              message: placeholderText,
              shortcut: getCommandKShortcutLabel(),
          })
        : placeholderText;

    useEffect(() => setSelected(initialQuery), [initialQuery]);

    const searchEntityTypes = entityRegistry.getSearchEntityTypes();
    const userUrn = useUserContext().user?.urn;

    const { data } = useListRecommendationsQuery({
        variables: {
            input: {
                userUrn: userUrn as string,
                requestContext: {
                    scenario: ScenarioType.SearchBar,
                },
                limit: 1,
            },
        },
        skip: hideRecommendations || !userUrn,
    });

    const effectiveQuery = searchQuery !== undefined ? searchQuery : initialQuery || '';

    const onClickExploreAll = useCallback(() => {
        analytics.event({ type: EventType.SearchBarExploreAllClickEvent });
        navigateToSearchUrl({ query: '*', history });
    }, [history]);

    const emptyQueryOptions = useMemo(() => {
        const moduleOptions =
            data?.listRecommendations?.modules?.map((module) => ({
                label: <EntityTypeLabel>{module.title}</EntityTypeLabel>,
                options: [...module.content.map((content) => renderRecommendedQuery(content.value))],
            })) || [];

        const exploreAllOption = {
            value: 'explore-all-unique-key',
            type: '',
            label: (
                <Button type="link" onClick={onClickExploreAll}>
                    {t('searchBar.viewAll')}
                </Button>
            ),
            style: { marginLeft: 'auto', cursor: 'auto' },
            disabled: true,
        };

        const tail = showQuickFilters ? [exploreAllOption] : [];

        return [...moduleOptions, ...tail];
    }, [data?.listRecommendations?.modules, onClickExploreAll, showQuickFilters, t]);

    const { quickFilters, selectedQuickFilter, setSelectedQuickFilter } = useQuickFiltersContext();

    const autoCompleteQueryOptions = useMemo(() => {
        if (effectiveQuery === '' || !showViewAllResults) return [];

        return [
            {
                value: `${EXACT_SEARCH_PREFIX}${effectiveQuery}`,
                label: <ViewAllSearchItem searchTarget={effectiveQuery} />,
                type: EXACT_AUTOCOMPLETE_OPTION_TYPE,
            },
        ];
    }, [effectiveQuery, showViewAllResults]);

    const autoCompleteEntityOptions = useMemo(() => {
        return suggestions.map((suggestion: AutoCompleteResultForEntity) => {
            const combinedSuggestion = combineSiblingsInAutoComplete(suggestion, {
                combineSiblings: finalCombineSiblings,
            });
            return {
                label: <SectionHeader entityType={combinedSuggestion.type} />,
                options: combinedSuggestion.combinedEntities.map((combinedEntity) => ({
                    value: combinedEntity.entity.urn,
                    label: (
                        <AutoCompleteItem
                            query={effectiveQuery}
                            entity={combinedEntity.entity}
                            siblings={finalCombineSiblings ? combinedEntity.matchedEntities : undefined}
                        />
                    ),
                    type: combinedEntity.entity.type,
                    style: { padding: '12px 12px 12px 16px' },
                })),
            };
        });
    }, [finalCombineSiblings, effectiveQuery, suggestions]);

    const previousSelectedQuickFilterValue = usePrevious(selectedQuickFilter?.value);
    useEffect(() => {
        // if we change the selected quick filter, re-issue auto-complete
        if (searchQuery && selectedQuickFilter?.value !== previousSelectedQuickFilterValue) {
            onQueryChange(searchQuery);
        }
    }, [searchQuery, selectedQuickFilter, previousSelectedQuickFilterValue, onQueryChange]);

    // clear quick filters when this search bar is unmounted (ie. going from search results to home page)
    useEffect(() => {
        return () => {
            setSelectedQuickFilter(null);
        };
    }, [setSelectedQuickFilter]);

    const quickFilterOption = useMemo(() => {
        if (!showQuickFilters || !quickFilters || quickFilters.length === 0) return [];
        return [
            {
                label: <EntityTypeLabel>{t('searchBar.filterBy')}</EntityTypeLabel>,
                options: [
                    {
                        value: 'quick-filter-unique-key',
                        type: '',
                        label: <QuickFilters />,
                        style: { padding: '8px', cursor: 'auto' },
                        disabled: true,
                    },
                ],
            },
        ];
    }, [quickFilters, showQuickFilters, t]);

    const options = useMemo(() => {
        // Display recommendations when there is no search query, autocomplete suggestions otherwise.
        const tail = autoCompleteEntityOptions.length ? autoCompleteEntityOptions : emptyQueryOptions;
        return [...quickFilterOption, ...autoCompleteQueryOptions, ...tail];
    }, [emptyQueryOptions, autoCompleteEntityOptions, autoCompleteQueryOptions, quickFilterOption]);

    const suggestionUrns = useMemo(() => collectSuggestionUrns(options), [options]);
    const searchId = useSearchId(`${effectiveQuery}\u0001${suggestionUrns.join('\n')}`);

    const searchBarWrapperRef = useRef<HTMLDivElement>(null);

    function handleSearchBarClick(isSearchBarFocused: boolean) {
        if (
            setIsSearchBarFocused &&
            (!isSearchBarFocused ||
                (searchBarWrapperRef && searchBarWrapperRef.current && searchBarWrapperRef.current.clientWidth < 650))
        ) {
            setIsSearchBarFocused(isSearchBarFocused);
        }
    }

    function handleFocus() {
        if (onFocus) onFocus();
        handleSearchBarClick(true);
        setIsFocused(true);
    }

    function handleBlur() {
        if (onBlur) onBlur();
        handleSearchBarClick(false);
        setIsFocused(false);
    }

    function handleSearch(query: string, type?: EntityType, appliedQuickFilters?: FacetFilterInput[]) {
        onSearch(query, type, appliedQuickFilters);
        if (selectedQuickFilter) {
            setSelectedQuickFilter(null);
        }
    }

    const searchInputFallbackRef: MutableRefObject<any> = useRef(null);
    const searchInputRef: MutableRefObject<any> = props.searchInputRef || searchInputFallbackRef;

    useEffect(() => {
        if (showCommandK) {
            const handleKeyDown = (event) => {
                const isMac = (navigator as any).userAgentData
                    ? (navigator as any).userAgentData.platform.toLowerCase().includes('mac')
                    : navigator.userAgent.toLowerCase().includes('mac');

                // Support command-k to select the search bar on all platforms
                // Support ctrl-k to select the search bar on non-Mac platforms
                // 75 is the keyCode for 'k'
                if ((event.metaKey || (!isMac && event.ctrlKey)) && event.keyCode === 75) {
                    searchInputRef.current?.focus();
                }
            };
            document.addEventListener('keydown', handleKeyDown);
            return () => {
                document.removeEventListener('keydown', handleKeyDown);
            };
        }
        return () => null;
    }, [showCommandK, searchInputRef]);

    return (
        <AutoCompleteContainer style={style} ref={searchBarWrapperRef}>
            <StyledAutoComplete
                data-testid="search-bar"
                defaultActiveFirstOption={false}
                style={autoCompleteStyle}
                options={options}
                filterOption={false}
                onSelect={(value, option) => {
                    // If the autocomplete option type is NOT an entity, then render as a normal search query.
                    if (option.type === EXACT_AUTOCOMPLETE_OPTION_TYPE || option.type === RELEVANCE_QUERY_OPTION_TYPE) {
                        handleSearch(
                            `${filterSearchQuery(value as string)}`,
                            searchEntityTypes.indexOf(option.type) >= 0 ? option.type : undefined,
                            getFiltersWithQuickFilter(selectedQuickFilter),
                        );
                        analytics.event({
                            type: EventType.SelectAutoCompleteOption,
                            optionType: option.type,
                            query: effectiveQuery,
                            searchId,
                            suggestionUrns,
                            showSearchBarAutocompleteRedesign: false,
                        } as Event);
                    } else {
                        // Navigate directly to the entity profile.
                        history.push(getEntityPath(option.type, value as string, entityRegistry, false, false));
                        setSelected('');
                        analytics.event({
                            type: EventType.SelectAutoCompleteOption,
                            optionType: option.type,
                            entityType: option.type,
                            entityUrn: value,
                            query: effectiveQuery,
                            searchId,
                            suggestionUrns,
                            showSearchBarAutocompleteRedesign: false,
                        } as Event);
                    }
                }}
                onSearch={(value: string) => onQueryChange(value)}
                defaultValue={initialQuery || undefined}
                value={selected}
                onChange={(v) => setSelected(filterSearchQuery(v as string))}
                dropdownStyle={{
                    maxHeight: 1000,
                    overflowY: 'visible',
                    position: (fixAutoComplete && 'fixed') || 'relative',
                }}
                onDropdownVisibleChange={(isOpen) => {
                    if (!isOpen) {
                        setIsDropdownVisible(isOpen);
                    } else {
                        // set timeout so that we allow search bar to grow in width and therefore allow autocomplete to grow
                        setTimeout(() => {
                            setIsDropdownVisible(isOpen);
                        }, 0);
                    }
                }}
                open={isDropdownVisible}
                listHeight={480}
            >
                <StyledSearchBar
                    ref={searchInputRef}
                    bordered={false}
                    placeholder={resolvedPlaceholder}
                    onPressEnter={() => {
                        handleSearch(
                            filterSearchQuery(searchQuery || ''),
                            undefined,
                            getFiltersWithQuickFilter(selectedQuickFilter),
                        );
                    }}
                    style={inputStyle}
                    value={searchQuery}
                    onChange={(e) => setSearchQuery(e.target.value)}
                    data-testid={dataTestId || 'search-input'}
                    onFocus={handleFocus}
                    onBlur={handleBlur}
                    allowClear={(isFocused && { clearIcon: <ClearIcon data-testid="button-clear" /> }) || false}
                    prefix={
                        <>
                            {viewsEnabled && (
                                <ViewSelectContainer
                                    onClick={handleStopPropagation}
                                    onFocus={handleStopPropagation}
                                    onMouseDown={handleStopPropagation}
                                    onKeyUp={handleStopPropagation}
                                    onKeyDown={handleStopPropagation}
                                >
                                    <ViewSelect
                                        dropdownStyle={
                                            fixAutoComplete
                                                ? {
                                                      position: 'fixed',
                                                  }
                                                : {}
                                        }
                                    />
                                </ViewSelectContainer>
                            )}
                            <SearchIcon
                                onClick={() => {
                                    handleSearch(
                                        filterSearchQuery(searchQuery || ''),
                                        undefined,
                                        getFiltersWithQuickFilter(selectedQuickFilter),
                                    );
                                }}
                            />
                        </>
                    }
                    suffix={null}
                />
            </StyledAutoComplete>
        </AutoCompleteContainer>
    );
};

SearchBar.defaultProps = defaultProps;
