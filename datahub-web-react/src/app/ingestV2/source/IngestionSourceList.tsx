import { Pagination, SearchBar, SimpleSelect, toast } from '@components';
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory, useLocation } from 'react-router';
import { useDebounce } from 'react-use';
import styled from 'styled-components';

import analytics, { EventType } from '@app/analytics';
import EmptySources, { EmptySourcesReason } from '@app/ingestV2/EmptySources';
import { useIngestionContext } from '@app/ingestV2/IngestionContext';
import { CLI_EXECUTOR_ID, DEFAULT_PAGE_SIZE } from '@app/ingestV2/constants';
import CancelExecutionConfirmation from '@app/ingestV2/executions/components/columns/CancelExecutionConfirmation';
import useCancelExecution from '@app/ingestV2/executions/hooks/useCancelExecution';
import { ExecutionCancelInfo } from '@app/ingestV2/executions/types';
import { isExecutionRequestActive } from '@app/ingestV2/executions/utils';
import RefreshButton from '@app/ingestV2/shared/components/RefreshButton';
import ResultStatusFilter, {
    RESULT_STATUS_ALL_VALUE,
} from '@app/ingestV2/shared/components/filters/ResultStatusFilter';
import SourceTypeFilter from '@app/ingestV2/shared/components/filters/SourceTypeFilter';
import useCommandS from '@app/ingestV2/shared/hooks/useCommandS';
import resetPageWith from '@app/ingestV2/shared/resetPageWith';
import IngestionSourceRefetcher from '@app/ingestV2/source/IngestionSourceRefetcher';
import IngestionSourceTable from '@app/ingestV2/source/IngestionSourceTable';
import RecipeViewerModal from '@app/ingestV2/source/RecipeViewerModal';
import { removeFromListIngestionSourcesCache } from '@app/ingestV2/source/cacheUtils';
import {
    DEFAULT_SOURCE_SORT_CRITERION,
    LAST_RUN_SORT_FIELD,
    getIngestionSourceSystemFilter,
    getLastRunControls,
    getSortInput,
} from '@app/ingestV2/source/utils';
import { TabType } from '@app/ingestV2/types';
import { INGESTION_REFRESH_SOURCES_ID } from '@app/onboarding/config/IngestionOnboardingConfig';
import { Message } from '@app/sharedV2/Message';
import { useFeatureFlag } from '@app/sharedV2/hooks/useFeatureFlag';
import { ConfirmationModal } from '@app/sharedV2/modals/ConfirmationModal';
import useUrlParamsPagination from '@app/sharedV2/pagination/useUrlParamsPagination';
import { scrollToTop } from '@app/sharedV2/searchUtils';
import { useQueryParamSortCriterion } from '@app/sharedV2/sorting/useQueryParamSortCriterion';
import { useAppConfig } from '@app/useAppConfig';
import { PageRoutes } from '@conf/Global';

import {
    useCreateIngestionExecutionRequestMutation,
    useDeleteIngestionSourceMutation,
    useListIngestionSourcesQuery,
} from '@graphql/ingestion.generated';
import { IngestionSource } from '@types';

const SourceContainer = styled.div`
    display: flex;
    flex-direction: column;
    height: 100%;
    overflow: auto;
`;

const HeaderContainer = styled.div`
    flex-shrink: 0;
`;

const StyledTabToolbar = styled.div`
    display: flex;
    justify-content: space-between;
    padding: 1px 0 16px 0; // 1px at the top to prevent Select's border outline from cutting-off
    height: auto;
    z-index: unset;
    box-shadow: none;
    flex-shrink: 0;
`;

const SearchContainer = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
    margin-top: 8px;
`;

const FilterButtonsContainer = styled.div`
    display: flex;
    gap: 8px;
`;

const StyledSearchBar = styled(SearchBar)`
    width: 400px;
`;

const TableContainer = styled.div`
    flex: 1;
    overflow: auto;
`;

const PaginationContainer = styled.div`
    display: flex;
    justify-content: center;
    flex-shrink: 0;
`;

enum IngestionSourceType {
    ALL,
    UI,
    CLI,
}

interface Props {
    shouldPreserveParams: React.MutableRefObject<boolean>;
    hideSystemSources: boolean;
    setHideSystemSources: (show: boolean) => void;
    selectedTab: TabType | undefined | null;
    setSelectedTab: (selectedTab: TabType | null | undefined) => void;
    sourceFilter?: number;
    setSourceFilter: (sourceFilter: number | undefined) => void;
    searchQuery?: string;
    setSearchQuery: (query: string) => void;
    sourceTypes?: string[];
    setSourceTypes: (sourceTypes: string[]) => void;
    lastRunStatus?: string;
    setLastRunStatus: (status: string) => void;
}

export const IngestionSourceList = ({
    shouldPreserveParams,
    hideSystemSources,
    setHideSystemSources,
    selectedTab,
    setSelectedTab,
    sourceFilter: sourceFilterFromUrl,
    setSourceFilter: setSourceFilterFromUrl,
    searchQuery: searchQueryFromUrl,
    setSearchQuery: setSearchQueryFromUrl,
    sourceTypes: sourceTypesFromUrl,
    setSourceTypes: setSourceTypesFromUrl,
    lastRunStatus,
    setLastRunStatus,
}: Props) => {
    const { t } = useTranslation('ingestion');
    const { t: tc } = useTranslation('common.actions');
    const location = useLocation();

    const {
        createdOrUpdatedSource,
        shouldRunCreatedOrUpdatedSource,
        setCreatedOrUpdatedSource,
        setShouldRunCreatedOrUpdatedSource,
    } = useIngestionContext();

    // Query inputs after redirect to restore initial state of query and sorting
    const redirectQueryInputs = useMemo(() => location.state?.sourcesListQueryInputs, [location.state]);

    const [query, setQuery] = useState<undefined | string>(redirectQueryInputs?.query);
    const [searchInput, setSearchInput] = useState(redirectQueryInputs?.query ?? '');
    const searchInputRef = useRef<React.ElementRef<typeof SearchBar>>(null);
    // Last search string we actually queried for. The debounce used to depend on
    // usePrevious(searchInput). That value catches up on the next render, which resets
    // the timer, so the callback that finally ran saw "no change" and skipped the fetch.
    // A lazy route mounts in a burst of renders, which made that skip reliable.
    const appliedSearchRef = useRef(searchInput);

    const history = useHistory();

    const hasCreatedOrUpdatedSource = useMemo(() => !!createdOrUpdatedSource, [createdOrUpdatedSource]);

    const handleSearchInputChange = (value: string) => {
        setSearchInput(value);
    };

    const { page, setPage, start, count: pageSize } = useUrlParamsPagination(DEFAULT_PAGE_SIZE);

    // Initialize search input from URL parameter
    useEffect(() => {
        if (searchQueryFromUrl?.length) {
            setPage(1);
            setQuery(searchQueryFromUrl);
            setSearchInput(searchQueryFromUrl);
            setTimeout(() => {
                searchInputRef.current?.focus?.();
            }, 0);
        }
    }, [searchQueryFromUrl, setPage]);

    const [isViewingRecipe, setIsViewingRecipe] = useState<boolean>(false);
    const [focusSourceUrn, setFocusSourceUrn] = useState<undefined | string>(undefined);
    const [sourcesToRefetch, setSourcesToRefetch] = useState<Set<string>>(new Set());
    const [executedUrns, setExecutedUrns] = useState<Set<string>>(new Set());
    const [finalSources, setFinalSources] = useState<IngestionSource[]>([]);
    const [totalSources, setTotalSources] = useState<number>(0);
    const [executionInfoToCancel, setExecutionInfoToCancel] = useState<ExecutionCancelInfo | undefined>();
    const [sourceUrnToExecute, setSourceUrnToExecute] = useState<string | null>();
    const [sourceUrnToDelete, setSourceUrnToDelete] = useState<string | null>(null);

    // Set of removed urns used to account for eventual consistency
    const [removedUrns, setRemovedUrns] = useState<string[]>([]);

    const { sort: sortFromUrl, setSort } = useQueryParamSortCriterion(redirectQueryInputs?.sort);
    const showLastRunControls = !!useFeatureFlag('showIngestionSourceLastRunControls');
    const { sort, lastRunStatus: activeLastRunStatus } = getLastRunControls(
        showLastRunControls,
        sortFromUrl,
        lastRunStatus,
    );
    const { loaded: appConfigLoaded } = useAppConfig();

    // With the controls off these params are ignored, so drop them rather than leave them in the URL.
    useEffect(() => {
        if (!appConfigLoaded || showLastRunControls) return;
        if (lastRunStatus) setLastRunStatus('');
        if (sortFromUrl?.field === LAST_RUN_SORT_FIELD) setSort(undefined);
    }, [appConfigLoaded, showLastRunControls, lastRunStatus, setLastRunStatus, sortFromUrl, setSort]);

    const sourceFilter = useMemo(() => sourceFilterFromUrl ?? IngestionSourceType.ALL, [sourceFilterFromUrl]);

    const sourceTypes = useMemo(() => sourceTypesFromUrl ?? [], [sourceTypesFromUrl]);

    // Debounce the search query
    useDebounce(
        () => {
            if (appliedSearchRef.current === searchInput) {
                return;
            }
            appliedSearchRef.current = searchInput;
            setPage(1);
            setQuery(searchInput);
            setSearchQueryFromUrl(searchInput);
        },
        300,
        [searchInput],
    );

    const onSourceFilterChange = resetPageWith(setSourceFilterFromUrl, setPage);
    const onSourceTypesChange = resetPageWith(setSourceTypesFromUrl, setPage);
    const onLastRunStatusChange = resetPageWith(setLastRunStatus, setPage);

    /**
     * Show or hide system ingestion sources using a hidden command S command.
     */
    useCommandS(() => setHideSystemSources(!hideSystemSources));

    // Ingestion Source Default Filters
    const filters = useMemo(() => {
        const draftFilters = [getIngestionSourceSystemFilter(hideSystemSources)];
        if (sourceFilter !== IngestionSourceType.ALL) {
            draftFilters.push({
                field: 'sourceExecutorId',
                values: [CLI_EXECUTOR_ID],
                negated: sourceFilter !== IngestionSourceType.CLI,
            });
        }
        if (sourceTypes.length) {
            draftFilters.push({ field: 'type', values: sourceTypes });
        }
        if (activeLastRunStatus) {
            draftFilters.push({ field: 'lastRunStatus', values: [activeLastRunStatus] });
        }
        return draftFilters;
    }, [sourceFilter, hideSystemSources, sourceTypes, activeLastRunStatus]);

    // A status filter is narrower than a search, so it is the more likely reason for no results.
    let emptyReason: EmptySourcesReason | undefined;
    if (activeLastRunStatus) emptyReason = 'lastRunFilter';
    else if (query) emptyReason = 'search';

    const queryInputs = useMemo(
        () => ({
            start,
            count: pageSize,
            query: query?.length ? query : undefined,
            filters: filters.length ? filters : undefined,
            sort: !query && !sort ? DEFAULT_SOURCE_SORT_CRITERION : sort,
        }),
        [start, pageSize, query, filters, sort],
    );

    // Fetch list of Ingestion Sources
    const { loading, error, data, client, refetch } = useListIngestionSourcesQuery({
        variables: {
            input: queryInputs,
        },
        // As a created or updated source via separated page was passed to apollo cache we use cache-first to show it
        fetchPolicy: hasCreatedOrUpdatedSource ? 'cache-first' : 'cache-and-network',
        nextFetchPolicy: 'cache-first',
    });

    useEffect(() => {
        const sources = (data?.listIngestionSources?.ingestionSources || []) as IngestionSource[];
        setFinalSources(sources);
        setTotalSources(data?.listIngestionSources?.total || 0);
    }, [data?.listIngestionSources]);

    // Execution Request queries
    const [createExecutionRequestMutation] = useCreateIngestionExecutionRequestMutation();
    const [removeIngestionSourceMutation] = useDeleteIngestionSourceMutation();

    const focusSource = finalSources.find((s) => s.urn === focusSourceUrn);
    const isLastPage = totalSources <= pageSize * page;

    useEffect(() => {
        setFinalSources((prev) => prev.filter((source) => !removedUrns.includes(source.urn)));
    }, [removedUrns]);

    // Add active sources to polling on initial load and refetch
    useEffect(() => {
        const activeSourceUrns = finalSources
            .filter((source) => source.executions?.executionRequests?.some(isExecutionRequestActive))
            .map((source) => source.urn);

        setSourcesToRefetch((prev) => new Set([...prev, ...activeSourceUrns]));
    }, [finalSources, refetch]);

    // Remove the sources from polling which are not displayed
    useEffect(() => {
        const displayedUrns = finalSources.map((source) => source.urn);
        setExecutedUrns((prev) => new Set([...prev].filter((urn) => displayedUrns.includes(urn))));
        setSourcesToRefetch((prev) => new Set([...prev].filter((urn) => displayedUrns.includes(urn))));
    }, [finalSources, setExecutedUrns, setSourcesToRefetch]);

    const executeIngestionSource = useCallback(
        (urn: string) => {
            setExecutedUrns((prev) => new Set(prev).add(urn));
            createExecutionRequestMutation({
                variables: {
                    input: { ingestionSourceUrn: urn },
                },
                refetchQueries: ['listIngestionExecutionRequests'],
            })
                .then(() => {
                    setSourcesToRefetch((prev) => new Set(prev).add(urn));
                    analytics.event({ type: EventType.ExecuteIngestionSourceEvent, sourceUrn: urn });
                    toast.success(t('source.executeSuccess'), { duration: 3 });
                })
                .catch((e) => {
                    toast.destroy();
                    toast.error(t('source.executeError', { error: e.message || '' }), { duration: 3 });
                    setExecutedUrns((prev) => {
                        const newSet = new Set(prev);
                        newSet.delete(urn);
                        return newSet;
                    });
                });
        },
        [createExecutionRequestMutation, t],
    );

    // Handle executing or refetching of a created or updated source via the separated page
    const [isCreatedOrUpdatedSourceHandled, setIsCreatedOrUpdatedSourceHandled] = useState<boolean>(false);
    useEffect(() => {
        if (createdOrUpdatedSource && !isCreatedOrUpdatedSourceHandled) {
            setIsCreatedOrUpdatedSourceHandled(true);
            if (shouldRunCreatedOrUpdatedSource) {
                executeIngestionSource(createdOrUpdatedSource);
            } else {
                setSourcesToRefetch((prev) => new Set([...prev, createdOrUpdatedSource]));
            }
        }
    }, [
        executeIngestionSource,
        isCreatedOrUpdatedSourceHandled,
        createdOrUpdatedSource,
        shouldRunCreatedOrUpdatedSource,
    ]);

    // Cleanup context values on unmount to prevent stale values when navigating away and back
    useEffect(() => {
        return () => {
            setCreatedOrUpdatedSource(undefined);
            setShouldRunCreatedOrUpdatedSource(false);
        };
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, []);

    const onChangePage = (newPage: number) => {
        scrollToTop();
        setPage(newPage);
    };

    const handleConfirmDelete = useCallback(() => {
        if (!sourceUrnToDelete) return;

        removeFromListIngestionSourcesCache(client, sourceUrnToDelete, page, pageSize, query);
        removeIngestionSourceMutation({
            variables: { urn: sourceUrnToDelete },
        })
            .then(() => {
                analytics.event({
                    type: EventType.DeleteIngestionSourceEvent,
                });
                toast.success(t('source.removeSuccess'), { duration: 2 });
                const newRemovedUrns = [...removedUrns, sourceUrnToDelete];
                setRemovedUrns(newRemovedUrns);
                setTimeout(() => {
                    refetch?.();
                }, 3000);
            })
            .catch((e: unknown) => {
                toast.destroy();
                if (e instanceof Error) {
                    toast.error(t('source.removeError', { error: e.message || '' }), { duration: 3 });
                }
            })
            .finally(() => {
                setSourceUrnToDelete(null);
            });
    }, [client, page, pageSize, query, refetch, removeIngestionSourceMutation, removedUrns, sourceUrnToDelete, t]);

    const onEdit = useCallback(
        (urn: string) => {
            history.push(PageRoutes.INGESTION_UPDATE.replace(':urn', urn), {
                queryInputs,
                backUrl: `${location.pathname}${location.search}`,
            });
        },
        [history, queryInputs, location],
    );

    const onView = useCallback((urn: string) => {
        setIsViewingRecipe(true);
        setFocusSourceUrn(urn);
    }, []);

    const onExecute = useCallback((urn: string) => {
        setSourceUrnToExecute(urn);
    }, []);

    const handleConfirmExecute = useCallback(() => {
        if (sourceUrnToExecute) {
            executeIngestionSource(sourceUrnToExecute);
        }
        setSourceUrnToExecute(null);
    }, [sourceUrnToExecute, executeIngestionSource]);

    const onCancelExecution = useCallback((executionUrn: string | undefined, sourceUrn: string) => {
        if (!executionUrn) {
            console.error(`Can't cancel execution as it's urn is undefined. Source: ${sourceUrn}`);
            return;
        }

        setExecutionInfoToCancel({ executionUrn, sourceUrn });
    }, []);

    const cancelExecution = useCancelExecution();

    const onConfirmCancelExecution = useCallback(() => {
        if (executionInfoToCancel && executionInfoToCancel.executionUrn) {
            cancelExecution(executionInfoToCancel.executionUrn, executionInfoToCancel.sourceUrn);
            setSourcesToRefetch((prev) => new Set(prev).add(executionInfoToCancel.sourceUrn));
        }
        setExecutionInfoToCancel(undefined);
    }, [executionInfoToCancel, cancelExecution]);

    const onDelete = useCallback((urn: string) => {
        setSourceUrnToDelete(urn);
    }, []);

    const onCancel = () => {
        setIsViewingRecipe(false);
        setFocusSourceUrn(undefined);
    };

    const onChangeSort = useCallback(
        (field, order) => {
            setSort(getSortInput(field, order));
        },
        [setSort],
    );

    const handleSetFocusExecutionUrn = useCallback(
        (val) => {
            history.push(PageRoutes.INGESTION_RUN_DETAILS.replace(':urn', val), {
                fromUrl: `${location.pathname}${location.search}`,
            });
        },
        [history, location.pathname, location.search],
    );

    return (
        <>
            {error && <Message type="error" content={t('source.loadError')} />}
            <SourceContainer>
                <HeaderContainer>
                    <StyledTabToolbar>
                        <SearchContainer>
                            <StyledSearchBar
                                placeholder={t('source.searchPlaceholder')}
                                value={searchInput || ''}
                                onChange={(value) => handleSearchInputChange(value)}
                                ref={searchInputRef}
                                data-testid="ingestion-sources-search"
                            />
                            <SimpleSelect
                                options={[
                                    { label: tc('all'), value: '0' },
                                    { label: t('filters.ui'), value: '1' },
                                    { label: t('filters.cli'), value: '2' },
                                ]}
                                values={[sourceFilter.toString()]}
                                onUpdate={(values) => onSourceFilterChange(Number(values[0]))}
                                showClear={false}
                                width="fit-content"
                                size="sm"
                                data-testid="ingestions-type-filter"
                            />
                            <SourceTypeFilter
                                values={sourceTypes}
                                onUpdate={onSourceTypesChange}
                                hideSystemSources={hideSystemSources}
                            />
                            {showLastRunControls && (
                                <ResultStatusFilter
                                    includePending
                                    values={activeLastRunStatus ? [activeLastRunStatus] : undefined}
                                    onUpdate={(values) =>
                                        onLastRunStatusChange(values[0] === RESULT_STATUS_ALL_VALUE ? '' : values[0])
                                    }
                                />
                            )}
                        </SearchContainer>
                        <FilterButtonsContainer>
                            <RefreshButton onClick={() => refetch()} id={INGESTION_REFRESH_SOURCES_ID} />
                        </FilterButtonsContainer>
                    </StyledTabToolbar>
                </HeaderContainer>
                {!loading && data?.listIngestionSources?.total === 0 ? (
                    <EmptySources sourceType={t('source.sourcesNoun')} emptyReason={emptyReason} />
                ) : (
                    <>
                        <TableContainer>
                            <IngestionSourceTable
                                sources={finalSources}
                                setFocusExecutionUrn={handleSetFocusExecutionUrn}
                                onExecute={onExecute}
                                onCancelExecution={onCancelExecution}
                                onEdit={onEdit}
                                onView={onView}
                                onDelete={onDelete}
                                onChangeSort={onChangeSort}
                                showLastRunControls={showLastRunControls}
                                isLoading={
                                    loading && (!data || data?.listIngestionSources?.ingestionSources?.length === 0)
                                }
                                shouldPreserveParams={shouldPreserveParams}
                                isLastPage={isLastPage}
                                sourcesToRefetch={sourcesToRefetch}
                                executedUrns={executedUrns}
                                setSelectedTab={setSelectedTab}
                            />
                        </TableContainer>
                        <PaginationContainer>
                            <Pagination
                                currentPage={page}
                                itemsPerPage={pageSize}
                                total={totalSources}
                                showLessItems
                                onPageChange={onChangePage}
                                showSizeChanger={false}
                                hideOnSinglePage
                            />
                        </PaginationContainer>
                    </>
                )}
            </SourceContainer>
            {isViewingRecipe && <RecipeViewerModal recipe={focusSource?.config?.recipe} onCancel={onCancel} />}
            <CancelExecutionConfirmation
                isOpen={!!executionInfoToCancel}
                onCancel={() => setExecutionInfoToCancel(undefined)}
                onConfirm={onConfirmCancelExecution}
            />
            <ConfirmationModal
                isOpen={!!sourceUrnToExecute}
                handleConfirm={handleConfirmExecute}
                handleClose={() => setSourceUrnToExecute(null)}
                modalTitle={t('source.executeConfirmTitle')}
                modalText={t('source.executeConfirmText')}
                closeButtonText={tc('cancel')}
                confirmButtonText={t('source.execute')}
            />
            <ConfirmationModal
                isOpen={!!sourceUrnToDelete}
                handleConfirm={handleConfirmDelete}
                handleClose={() => setSourceUrnToDelete(null)}
                modalTitle={t('source.removeConfirmTitle')}
                modalText={t('source.removeConfirmText')}
                closeButtonText={tc('cancel')}
                confirmButtonText={tc('yes')}
            />
            {/* For refetching and polling */}
            {selectedTab === TabType.Sources &&
                Array.from(sourcesToRefetch).map((urn) => (
                    <IngestionSourceRefetcher
                        key={urn}
                        urn={urn}
                        setFinalSources={setFinalSources}
                        setSourcesToRefetch={setSourcesToRefetch}
                        setExecutedUrns={setExecutedUrns}
                        queryInputs={queryInputs}
                        isExecutedNow={executedUrns.has(urn)}
                    />
                ))}
        </>
    );
};
