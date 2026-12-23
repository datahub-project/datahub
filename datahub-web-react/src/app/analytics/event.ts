import { FileUploadFailureType } from '@components/components/Editor/types';

import { EmbedLookupNotFoundReason } from '@app/embed/lookup/constants';
import { PersonaType } from '@app/homeV2/shared/types';
import { Direction } from '@app/lineageV3/types';
import { FilterMode } from '@app/search/utils/constants';

import {
    AllowedValueInput,
    DataHubPageModuleType,
    DataHubViewType,
    EntityType,
    LineageDirection,
    PageTemplateSurfaceType,
    PropertyCardinality,
    PropertyValueInput,
    RecommendationRenderType,
    ResourceRefInput,
    ScenarioType,
    SearchBarApi,
    SummaryElementType,
    UploadDownloadScenario,
} from '@types';

/**
 * Valid event types.
 */
export enum EventType {
    PageViewEvent,
    HomePageViewEvent,
    LogInEvent,
    LogOutEvent,
    SearchEvent,
    HomePageSearchEvent,
    SearchResultsViewEvent,
    SearchResultClickEvent,
    SearchFiltersClearAllEvent,
    SearchFiltersShowMoreEvent,
    BrowseResultClickEvent,
    HomePageBrowseResultClickEvent,
    BrowseV2ToggleSidebarEvent,
    BrowseV2ToggleNodeEvent,
    BrowseV2SelectNodeEvent,
    BrowseV2EntityLinkClickEvent,
    EntityViewEvent,
    EntitySectionViewEvent,
    EntityActionEvent,
    BatchEntityActionEvent,
    RecommendationImpressionEvent,
    RecommendationClickEvent,
    HomePageRecommendationClickEvent,
    HomePageExploreAllClickEvent,
    SearchBarExploreAllClickEvent,
    SearchResultsExploreAllClickEvent,
    SearchAcrossLineageEvent,
    VisualLineageViewEvent,
    VisualLineageExpandGraphEvent,
    SearchAcrossLineageResultsViewEvent,
    DownloadAsCsvEvent,
    SignUpEvent,
    ResetCredentialsEvent,
    CreateAccessTokenEvent,
    RevokeAccessTokenEvent,
    CreateGroupEvent,
    CreateInviteLinkEvent,
    CreateResetCredentialsLinkEvent,
    DeleteEntityEvent,
    SelectUserRoleEvent,
    SelectGroupRoleEvent,
    BatchSelectUserRoleEvent,
    CreatePolicyEvent,
    UpdatePolicyEvent,
    DeactivatePolicyEvent,
    ActivatePolicyEvent,
    ShowSimplifiedHomepageEvent,
    ShowStandardHomepageEvent,
    CreateGlossaryEntityEvent,
    CreateDomainEvent,
    MoveDomainEvent,
    MoveDataProductEvent,
    IngestionTestConnectionEvent,
    IngestionExecutionResultViewedEvent,
    IngestionViewAllClickEvent,
    IngestionViewAllClickWarningEvent,
    CreateIngestionSourceEvent,
    UpdateIngestionSourceEvent,
    DeleteIngestionSourceEvent,
    ExecuteIngestionSourceEvent,
    SsoEvent,
    CreateViewEvent,
    UpdateViewEvent,
    SetGlobalDefaultViewEvent,
    SetUserDefaultViewEvent,
    ManuallyCreateLineageEvent,
    ManuallyDeleteLineageEvent,
    LineageGraphTimeRangeSelectionEvent,
    LineageTabTimeRangeSelectionEvent,
    CreateQueryEvent,
    UpdateQueryEvent,
    DeleteQueryEvent,
    SelectAutoCompleteOption,
    SelectQuickFilterEvent,
    DeselectQuickFilterEvent,
    EmbedProfileViewEvent,
    EmbedProfileViewInDataHubEvent,
    EmbedLookupNotFoundEvent,
    CreateBusinessAttributeEvent,
    CreateStructuredPropertyClickEvent,
    CreateStructuredPropertyEvent,
    EditStructuredPropertyEvent,
    DeleteStructuredPropertyEvent,
    ViewStructuredPropertyEvent,
    ApplyStructuredPropertyEvent,
    UpdateStructuredPropertyOnAssetEvent,
    RemoveStructuredPropertyEvent,
    ClickDocRequestCTA,
    IntroduceYourselfViewEvent,
    IntroduceYourselfSubmitEvent,
    IntroduceYourselfSkipEvent,
    ExpandLineageEvent,
    ContractLineageEvent,
    ShowHideLineageColumnsEvent,
    SearchLineageColumnsEvent,
    FilterLineageColumnsEvent,
    DrillDownLineageEvent,
    NavBarExpandCollapse,
    NavBarItemClick,
    LinkAssetVersionEvent,
    UnlinkAssetVersionEvent,
    ShowAllVersionsEvent,
    HomePageClick,
    SearchBarFilter,
    FilterStatsPage,
    FilterStatsChartLookBack,
    ClickUserProfile,
    ClickViewDocumentation,
    ClickProductUpdate,
    HomePageTemplateModuleCreate,
    HomePageTemplateModuleAdd,
    HomePageTemplateModuleUpdate,
    HomePageTemplateModuleDelete,
    HomePageTemplateModuleMove,
    HomePageTemplateModuleModalCreateOpen,
    HomePageTemplateModuleModalEditOpen,
    HomePageTemplateModuleModalCancel,
    HomePageTemplateGlobalTemplateEditingStart,
    HomePageTemplateGlobalTemplateEditingDone,
    HomePageTemplateResetToGlobalTemplate,
    HomePageTemplateModuleAssetClick,
    HomePageTemplateModuleViewAllClick,
    HomePageTemplateModuleExpandClick,
    HomePageTemplateModuleLinkClick,
    HomePageTemplateModuleAnnouncementDismiss,
    SetDeprecation,
    WelcomeToDataHubModalViewEvent,
    WelcomeToDataHubModalInteractEvent,
    WelcomeToDataHubModalExitEvent,
    WelcomeToDataHubModalClickViewDocumentationEvent,
    ProductTourButtonClickEvent,
    AssetPageAddSummaryElement,
    AssetPageRemoveSummaryElement,
    AssetPageReplaceSummaryElement,
    FileUploadAttemptEvent,
    FileUploadFailedEvent,
    FileUploadSucceededEvent,
    FileDownloadViewEvent,
    FileUploadLatencyEvent,
    FileDownloadLatencyEvent,
    CreateDocumentEvent,
    MoveDocumentEvent,
    EditDocumentEvent,
    DeleteDocumentEvent,
    IngestionTestConnectionClickEvent,
    IngestionTestConnectionCloseEvent,
    EnterIngestionFlowEvent,
    IngestionSelectSourceEvent,
    IngestionEnterConfigurationEvent,
    IngestionEnterSyncScheduleEvent,
    IngestionExitConfigurationEvent,
    CloseCreateSourceEducationModalEvent,
    ImportDocumentsEvent,
    GoToLogicalParentEvent,
    GoToPhysicalChildEvent,
    GoToLogicalParentColumnEvent,
    GoToPhysicalChildColumnEvent,
    LanguageChangeEvent,
    // Micro frontend (MFE) host events
    MfePageViewEvent,
    MfeLoadEvent,
    GithubStarClickEvent,
    DarkModeToggleEvent,
}

/**
 * Base Interface for all React analytics events.
 */
interface BaseEvent {
    actorUrn?: string;
    timestamp?: number;
    date?: string;
    userAgent?: string;
    browserId?: string;
    /** whether DataHub 2.0 UI is enabled or not at the time of this event */
    isThemeV2Enabled?: boolean;
    /** the persona urn for this user - groups users based on their titles */
    userPersona?: PersonaType;
    /** the selected title of this user ie. "Data Analyst" */
    userTitle?: string;
    /** the current server version when this event happened */
    serverVersion?: string;
}

/**
 * Viewed a page on the UI.
 */
export interface PageViewEvent extends BaseEvent {
    type: EventType.PageViewEvent;
    originPath: string;
}

/**
 * Viewed the Introduce Yourself page on the UI.
 */
export interface IntroduceYourselfViewEvent extends BaseEvent {
    type: EventType.IntroduceYourselfViewEvent;
}

/**
 * Submitted the "Introduce Yourself" page through the UI.
 */
export interface IntroduceYourselfSubmitEvent extends BaseEvent {
    type: EventType.IntroduceYourselfSubmitEvent;
    role: string;
    platformUrns: Array<string>;
}

/**
 * Skipped the "Introduce Yourself" page through the UI.
 */
export interface IntroduceYourselfSkipEvent extends BaseEvent {
    type: EventType.IntroduceYourselfSkipEvent;
}

/**
 * Viewed the Home Page on the UI.
 */
export interface HomePageViewEvent extends BaseEvent {
    type: EventType.HomePageViewEvent;
}

/**
 * Logged on successful new user sign up.
 */
export interface SignUpEvent extends BaseEvent {
    type: EventType.SignUpEvent;
    title?: string;
}

/**
 * Logged on user successful login.
 */
export interface LogInEvent extends BaseEvent {
    type: EventType.LogInEvent;
}

/**
 * Logged on user successful logout.
 */
export interface LogOutEvent extends BaseEvent {
    type: EventType.LogOutEvent;
}

/**
 * Logged on user resetting their credentials
 */
export interface ResetCredentialsEvent extends BaseEvent {
    type: EventType.ResetCredentialsEvent;
}

/**
 * Logged on user successful search query.
 */
export interface SearchEvent extends BaseEvent {
    type: EventType.SearchEvent;
    query: string;
    entityTypeFilter?: EntityType;
    pageNumber: number;
    originPath: string;
    selectedQuickFilterValues?: string[];
    selectedQuickFilterTypes?: string[];
}

/**
 * Logged on user successful search query from the home page.
 */
export interface HomePageSearchEvent extends BaseEvent {
    type: EventType.HomePageSearchEvent;
    query: string;
    entityTypeFilter?: EntityType;
    pageNumber: number;
    selectedQuickFilterValues?: string[];
    selectedQuickFilterTypes?: string[];
}

/**
 * Logged when a page of search results is shown.
 */
export interface SearchResultsViewEvent extends BaseEvent {
    type: EventType.SearchResultsViewEvent;
    query: string;
    entityTypeFilter?: EntityType;
    page?: number;
    pageSize?: number;
    /** The sort the search applied: `relevance`, or the built-in option the user chose. */
    sort?: string;
    /** One id per impression: a result list as shown on screen. Clicks on it carry the same id. */
    searchId?: string;
    /** URNs of the result cards on this page after sibling folding, in the order they are shown. */
    resultUrns?: string[];
    total: number;
    entityTypes: string[];
    filterFields: string[];
    filterCount: number;
    filterMode: FilterMode;
    searchVersion: string;
}

/**
 * Logged on user search result click.
 */
export interface SearchResultClickEvent extends BaseEvent {
    type: EventType.SearchResultClickEvent;
    query: string;
    entityUrn: string;
    entityType: EntityType;
    entityTypeFilter?: EntityType;
    /** Position of the card on the page, matching its place in the view event's resultUrns. */
    index: number;
    /**
     * Backend offset of the page's first hit plus index. Siblings fold into one card, so a page can
     * show fewer cards than it has hits; on later pages this is an offset in hits, not a count of
     * the cards shown before.
     */
    rank?: number;
    /** Id of the view event for the list that was clicked. */
    searchId?: string;
    /** The sort logged on that list's view event: `relevance`, or the option the search applied. */
    sort?: string;
    total: number;
    pageNumber: number;
}

export interface SearchFiltersClearAllEvent extends BaseEvent {
    type: EventType.SearchFiltersClearAllEvent;
    total: number;
}

export interface SearchFiltersShowMoreEvent extends BaseEvent {
    type: EventType.SearchFiltersShowMoreEvent;
    activeFilterCount: number;
    hiddenFilterCount: number;
}

/**
 * Logged on user browse result click.
 */
export interface BrowseResultClickEvent extends BaseEvent {
    type: EventType.BrowseResultClickEvent;
    browsePath: string;
    entityType: EntityType;
    resultType: 'Entity' | 'Group';
    entityUrn?: string;
    groupName?: string;
}

/**
 * Logged on user browse result click from the home page.
 */
export interface HomePageBrowseResultClickEvent extends BaseEvent {
    type: EventType.HomePageBrowseResultClickEvent;
    entityType: EntityType;
}

/**
 * Logged when a user opens or closes the browse v2 sidebar
 */
export interface BrowseV2ToggleSidebarEvent extends BaseEvent {
    type: EventType.BrowseV2ToggleSidebarEvent;
    action: 'open' | 'close';
}

/**
 * Logged when a user opens or closes a sidebar node
 */
export interface BrowseV2ToggleNodeEvent extends BaseEvent {
    type: EventType.BrowseV2ToggleNodeEvent;
    targetNode: 'entity' | 'environment' | 'platform' | 'browse';
    action: 'open' | 'close';
    entity: string;
    environment?: string;
    platform?: string;
    targetDepth: number;
}

/**
 * Logged when a user selects a browse node in the sidebar
 */
export interface BrowseV2SelectNodeEvent extends BaseEvent {
    type: EventType.BrowseV2SelectNodeEvent;
    targetNode: 'browse' | 'platform';
    action: 'select' | 'deselect';
    entity: string;
    environment?: string;
    platform?: string;
    targetDepth: number;
}

/**
 * Logged when a user clicks a container link in the sidebar
 */
export interface BrowseV2EntityLinkClickEvent extends BaseEvent {
    type: EventType.BrowseV2EntityLinkClickEvent;
    targetNode: 'browse';
    entity: string;
    environment?: string;
    platform?: string;
    targetDepth: number;
}

/**
 * Logged when user views an entity profile.
 */
export interface EntityViewEvent extends BaseEvent {
    type: EventType.EntityViewEvent;
    entityType: EntityType;
    entityUrn: string;
}

/**
 * Logged when user views a particular section of an entity profile.
 */
export interface EntitySectionViewEvent extends BaseEvent {
    type: EventType.EntitySectionViewEvent;
    entityType: EntityType;
    entityUrn: string;
    section: string;
}

/**
 * Logged when a user takes some action on an entity
 */
export const EntityActionType = {
    UpdateTags: 'UpdateTags',
    UpdateTerms: 'UpdateTerms',
    UpdateLinks: 'UpdateLinks',
    AddLink: 'AddLink',
    DeleteLink: 'DeleteLink',
    UpdateOwnership: 'UpdateOwnership',
    UpdateDocumentation: 'UpdateDocumentation',
    UpdateDescription: 'UpdateDescription',
    UpdateProperties: 'UpdateProperties',
    SetDomain: 'SetDomain',
    SetDataProduct: 'SetDataProduct',
    UpdateSchemaDescription: 'UpdateSchemaDescription',
    UpdateSchemaTags: 'UpdateSchemaTags',
    UpdateSchemaTerms: 'UpdateSchemaTerms',
    ClickExternalUrl: 'ClickExternalUrl',
    AddIncident: 'AddIncident',
    ResolvedIncident: 'ResolvedIncident',
};

export enum ExternalLinkType {
    Custom = 'CUSTOM',
    Default = 'DEFAULT_EXTERNAL_URL',
}

export interface EntityActionEvent extends BaseEvent {
    type: EventType.EntityActionEvent;
    actionType: string;
    entityType?: EntityType;
    entityUrn: string;
    externalLinkType?: ExternalLinkType;
}

export interface BatchEntityActionEvent extends BaseEvent {
    type: EventType.BatchEntityActionEvent;
    actionType: string;
    entityUrns: string[];
}

export interface RecommendationImpressionEvent extends BaseEvent {
    type: EventType.RecommendationImpressionEvent;
    moduleId: string;
    renderType: RecommendationRenderType;
    scenarioType: ScenarioType;
    // TODO: Determine whether we need to collect context parameters.
}

export interface RecommendationClickEvent extends BaseEvent {
    type: EventType.RecommendationClickEvent;
    renderId: string; // TODO : Determine whether we need a render id to join with click event.
    moduleId: string;
    renderType: RecommendationRenderType;
    scenarioType: ScenarioType;
    index?: number;
}

export interface HomePageRecommendationClickEvent extends BaseEvent {
    type: EventType.HomePageRecommendationClickEvent;
    renderId: string; // TODO : Determine whether we need a render id to join with click event.
    moduleId: string;
    renderType: RecommendationRenderType;
    scenarioType: ScenarioType;
    index?: number;
}

export interface VisualLineageViewEvent extends BaseEvent {
    type: EventType.VisualLineageViewEvent;
    entityType: EntityType;
    numUpstreams: number;
    numDownstreams: number;
    hasColumnLevelLineage: boolean;
    hasExpandableUpstreamsV2?: boolean;
    hasExpandableDownstreamsV2?: boolean;
    hasExpandableUpstreamsV3?: boolean;
    hasExpandableDownstreamsV3?: boolean;
}

export interface VisualLineageExpandGraphEvent extends BaseEvent {
    type: EventType.VisualLineageExpandGraphEvent;
    targetEntityType?: EntityType;
}

export interface SearchAcrossLineageEvent extends BaseEvent {
    type: EventType.SearchAcrossLineageEvent;
    query: string;
    entityTypeFilter?: EntityType;
    pageNumber: number;
    originPath: string;
    maxDegree?: string;
}
export interface SearchAcrossLineageResultsViewEvent extends BaseEvent {
    type: EventType.SearchAcrossLineageResultsViewEvent;
    query: string;
    entityTypeFilter?: EntityType;
    page?: number;
    total: number;
    maxDegree?: string;
    hasUserAppliedColumnFilter?: boolean;
    /** Whether search is scoped to a specific schema field URN (from navigation) */
    isSchemaFieldContext?: boolean;
}

export interface DownloadAsCsvEvent extends BaseEvent {
    type: EventType.DownloadAsCsvEvent;
    query: string;
    // optional parameter if its coming from inside an entity page
    entityUrn?: string;
    path: string;
}

export interface CreateAccessTokenEvent extends BaseEvent {
    type: EventType.CreateAccessTokenEvent;
    accessTokenType: string;
    duration: string;
}

export interface RevokeAccessTokenEvent extends BaseEvent {
    type: EventType.RevokeAccessTokenEvent;
}

export interface CreateGroupEvent extends BaseEvent {
    type: EventType.CreateGroupEvent;
}
export interface CreateInviteLinkEvent extends BaseEvent {
    type: EventType.CreateInviteLinkEvent;
    roleUrn?: string;
}

export interface CreateResetCredentialsLinkEvent extends BaseEvent {
    type: EventType.CreateResetCredentialsLinkEvent;
    userUrn: string;
}

export interface DeleteEntityEvent extends BaseEvent {
    type: EventType.DeleteEntityEvent;
    entityUrn: string;
    entityType: EntityType;
}

export interface SelectUserRoleEvent extends BaseEvent {
    type: EventType.SelectUserRoleEvent;
    roleUrn: string;
    userUrn: string;
}

export interface SelectGroupRoleEvent extends BaseEvent {
    type: EventType.SelectGroupRoleEvent;
    roleUrn: string;
    groupUrn?: string;
}

export interface BatchSelectUserRoleEvent extends BaseEvent {
    type: EventType.BatchSelectUserRoleEvent;
    roleUrn: string;
    userUrns: string[];
}

// Policy events

export interface CreatePolicyEvent extends BaseEvent {
    type: EventType.CreatePolicyEvent;
}

export interface UpdatePolicyEvent extends BaseEvent {
    type: EventType.UpdatePolicyEvent;
    policyUrn: string;
}

export interface DeactivatePolicyEvent extends BaseEvent {
    type: EventType.DeactivatePolicyEvent;
    policyUrn: string;
}

export interface ActivatePolicyEvent extends BaseEvent {
    type: EventType.ActivatePolicyEvent;
    policyUrn: string;
}

export interface ShowSimplifiedHomepageEvent extends BaseEvent {
    type: EventType.ShowSimplifiedHomepageEvent;
}

export interface ShowStandardHomepageEvent extends BaseEvent {
    type: EventType.ShowStandardHomepageEvent;
}

export interface HomePageExploreAllClickEvent extends BaseEvent {
    type: EventType.HomePageExploreAllClickEvent;
}

export interface SearchBarExploreAllClickEvent extends BaseEvent {
    type: EventType.SearchBarExploreAllClickEvent;
}

export interface SearchResultsExploreAllClickEvent extends BaseEvent {
    type: EventType.SearchResultsExploreAllClickEvent;
}

// Business glossary events

export interface CreateGlossaryEntityEvent extends BaseEvent {
    type: EventType.CreateGlossaryEntityEvent;
    entityType: EntityType;
    parentNodeUrn?: string;
}

export interface CreateDomainEvent extends BaseEvent {
    type: EventType.CreateDomainEvent;
    parentDomainUrn?: string;
}

export interface MoveDomainEvent extends BaseEvent {
    type: EventType.MoveDomainEvent;
    oldParentDomainUrn?: string;
    parentDomainUrn?: string;
}

export interface MoveDataProductEvent extends BaseEvent {
    type: EventType.MoveDataProductEvent;
    oldParentDataProductUrn?: string;
    parentDataProductUrn?: string;
}

// Managed Ingestion Events

export interface IngestionTestConnectionEvent extends BaseEvent {
    type: EventType.IngestionTestConnectionEvent;
    sourceType: string;
    sourceUrn?: string;
    outcome?: string;
}

export interface IngestionTestConnectionClickEvent extends BaseEvent {
    type: EventType.IngestionTestConnectionClickEvent;
    sourceType: string;
    sourceUrn?: string;
}

export interface IngestionTestConnectionCloseEvent extends BaseEvent {
    type: EventType.IngestionTestConnectionCloseEvent;
    sourceType: string;
    sourceUrn?: string;
    hasCompleted?: boolean;
    status?: 'success' | 'failure' | 'partialSuccess' | 'running';
    failedCapabilities?: string[];
    durationMs?: number;
}

export interface IngestionViewAllClickEvent extends BaseEvent {
    type: EventType.IngestionViewAllClickEvent;
    executionUrn?: string;
}

export interface IngestionViewAllClickWarningEvent extends BaseEvent {
    type: EventType.IngestionViewAllClickWarningEvent;
    executionUrn?: string;
}

export interface IngestionExecutionResultViewedEvent extends BaseEvent {
    type: EventType.IngestionExecutionResultViewedEvent;
    executionUrn: string;
    executionStatus: string;
    viewedSection: string;
    sourceType?: string;
}

export interface CreateIngestionSourceEvent extends BaseEvent {
    type: EventType.CreateIngestionSourceEvent;
    sourceType: string;
    sourceUrn?: string;
    interval?: string;
    numOwners?: number;
    outcome?: string;
}

export interface UpdateIngestionSourceEvent extends BaseEvent {
    type: EventType.UpdateIngestionSourceEvent;
    sourceType: string;
    sourceUrn: string;
    interval?: string;
    numOwners?: number;
    outcome?: string;
}

export interface DeleteIngestionSourceEvent extends BaseEvent {
    type: EventType.DeleteIngestionSourceEvent;
}

export interface ExecuteIngestionSourceEvent extends BaseEvent {
    type: EventType.ExecuteIngestionSourceEvent;
    sourceType?: string;
    sourceUrn?: string;
}

// New ingestion flow events

export interface EnterIngestionFlowEvent extends BaseEvent {
    type: EventType.EnterIngestionFlowEvent;
    entryPoint:
        | 'demo_data_banner'
        | 'get_started_checklist'
        | 'sources_page_cta'
        | 'intercept_toast'
        | 'nav_menu'
        | 'direct_url';
}

export interface IngestionSelectSourceEvent extends BaseEvent {
    type: EventType.IngestionSelectSourceEvent;
    sourceType: string;
}

export interface IngestionEnterConfigurationEvent extends BaseEvent {
    type: EventType.IngestionEnterConfigurationEvent;
    sourceType: string;
    sourceUrn?: string;
    configurationType: 'create_new' | 'edit_existing';
}

export interface IngestionEnterSyncScheduleEvent extends BaseEvent {
    type: EventType.IngestionEnterSyncScheduleEvent;
    sourceType: string;
    sourceUrn?: string;
    configurationType: 'create_new' | 'edit_existing';
}

export interface IngestionExitConfigurationEvent extends BaseEvent {
    type: EventType.IngestionExitConfigurationEvent;
    sourceType?: string;
    exitType: 'save_draft' | 'save_and_run' | 'abandon' | 'cancel';
}

export interface CloseCreateSourceEducationModalEvent extends BaseEvent {
    type: EventType.CloseCreateSourceEducationModalEvent;
}

// TODO: Find a way to use this event
export interface SsoEvent extends BaseEvent {
    type: EventType.SsoEvent;
}

export interface ManuallyCreateLineageEvent extends BaseEvent {
    type: EventType.ManuallyCreateLineageEvent;
    direction: Direction;
    sourceEntityType?: EntityType;
    sourceEntityPlatform?: string;
    destinationEntityType?: EntityType;
    destinationEntityPlatform?: string;
}

export interface ManuallyDeleteLineageEvent extends BaseEvent {
    type: EventType.ManuallyDeleteLineageEvent;
    direction: Direction;
    sourceEntityType?: EntityType;
    sourceEntityPlatform?: string;
    destinationEntityType?: EntityType;
    destinationEntityPlatform?: string;
}

/**
 * Emitted when a new View is created.
 */
export interface CreateViewEvent extends BaseEvent {
    type: EventType.CreateViewEvent;
    viewType?: DataHubViewType;
    filterFields: string[];
    entityTypes: string[];
    searchVersion: string;
}

/**
 * Emitted when an existing View is updated.
 */
export interface UpdateViewEvent extends BaseEvent {
    type: EventType.UpdateViewEvent;
    viewType?: DataHubViewType;
    urn: string;
    filterFields: string[];
    entityTypes: string[];
    searchVersion: string;
}

/**
 * Emitted when a user sets or clears their personal default view.
 */
export interface SetUserDefaultViewEvent extends BaseEvent {
    type: EventType.SetUserDefaultViewEvent;
    urn: string | null;
    viewType: DataHubViewType | null;
}

/**
 * Emitted when a user sets or clears the global default view.
 */
export interface SetGlobalDefaultViewEvent extends BaseEvent {
    type: EventType.SetGlobalDefaultViewEvent;
    urn: string | null;
}

export interface LineageGraphTimeRangeSelectionEvent extends BaseEvent {
    type: EventType.LineageGraphTimeRangeSelectionEvent;
    relativeStartDate: string;
    relativeEndDate: string;
}

export interface LineageTabTimeRangeSelectionEvent extends BaseEvent {
    type: EventType.LineageTabTimeRangeSelectionEvent;
    relativeStartDate: string;
    relativeEndDate: string;
}

export interface CreateQueryEvent extends BaseEvent {
    type: EventType.CreateQueryEvent;
}

export interface UpdateQueryEvent extends BaseEvent {
    type: EventType.UpdateQueryEvent;
}

export interface DeleteQueryEvent extends BaseEvent {
    type: EventType.DeleteQueryEvent;
}

export interface SelectAutoCompleteOption extends BaseEvent {
    type: EventType.SelectAutoCompleteOption;
    optionType: string;
    entityType?: EntityType;
    entityUrn?: string;
    /** Text in the search box when the suggestion was picked. */
    query?: string;
    /** Shared by picks from one render of the suggestion dropdown. */
    searchId?: string;
    /**
     * Entity suggestion URNs in the order shown in that dropdown. They can answer slightly older text
     * than the query: the list updates only after a debounce and a request. Empty when the dropdown
     * showed recently viewed entities instead, so a pick of one is not a pick from search.
     */
    suggestionUrns?: string[];
    showSearchBarAutocompleteRedesign?: boolean;
    apiVariant?: SearchBarApi;
}

export interface SelectQuickFilterEvent extends BaseEvent {
    type: EventType.SelectQuickFilterEvent;
    quickFilterType: string;
    quickFilterValue: string;
}

export interface DeselectQuickFilterEvent extends BaseEvent {
    type: EventType.DeselectQuickFilterEvent;
    quickFilterType: string;
    quickFilterValue: string;
}

export interface EmbedProfileViewEvent extends BaseEvent {
    type: EventType.EmbedProfileViewEvent;
    entityType: string;
    entityUrn: string;
}

export interface EmbedProfileViewInDataHubEvent extends BaseEvent {
    type: EventType.EmbedProfileViewInDataHubEvent;
    entityType: string;
    entityUrn: string;
}

export interface EmbedLookupNotFoundEvent extends BaseEvent {
    type: EventType.EmbedLookupNotFoundEvent;
    url: string;
    reason: EmbedLookupNotFoundReason;
}

export interface CreateBusinessAttributeEvent extends BaseEvent {
    type: EventType.CreateBusinessAttributeEvent;
    name: string;
}

export enum DocRequestCTASource {
    AssetPage = 'AssetPage',
}

export interface ClickDocRequestCTA extends BaseEvent {
    type: EventType.ClickDocRequestCTA;
    source: DocRequestCTASource;
}

export interface ExpandLineageEvent extends BaseEvent {
    type: EventType.ExpandLineageEvent;
    direction: LineageDirection;
    levelsExpanded: '1' | 'all';
    entityUrn: string;
    entityType: EntityType;
}

export interface ContractLineageEvent extends BaseEvent {
    type: EventType.ContractLineageEvent;
    direction: LineageDirection;
    entityUrn: string;
    entityType?: EntityType;
}

export interface ShowHideLineageColumnsEvent extends BaseEvent {
    type: EventType.ShowHideLineageColumnsEvent;
    action: 'show' | 'hide';
    entityUrn: string;
    entityType: EntityType;
    entityPlatformUrn?: string;
}

export interface SearchLineageColumnsEvent extends BaseEvent {
    type: EventType.SearchLineageColumnsEvent;
    entityUrn: string;
    entityType: EntityType;
    searchTextLength: number;
}

export interface FilterLineageColumnsEvent extends BaseEvent {
    type: EventType.FilterLineageColumnsEvent;
    action: 'enable' | 'disable';
    entityUrn: string;
    entityType: EntityType;
    shownCount: number;
}

export interface DrillDownLineageEvent extends BaseEvent {
    type: EventType.DrillDownLineageEvent;
    action: 'select' | 'deselect';
    entityUrn: string;
    entityType: EntityType;
    parentUrn: string;
    parentEntityType: EntityType;
    dataType?: string;
}

export interface CreateStructuredPropertyClickEvent extends BaseEvent {
    type: EventType.CreateStructuredPropertyClickEvent;
}

interface StructuredPropertyEvent extends BaseEvent {
    propertyType: string;
    appliesTo: string[];
    qualifiedName?: string;
    allowedAssetTypes?: string[];
    allowedValues?: AllowedValueInput[];
    cardinality?: PropertyCardinality;
    showInFilters?: boolean;
    isHidden: boolean;
    showInSearchFilters: boolean;
    showAsAssetBadge: boolean;
    showInAssetSummary: boolean;
    hideInAssetSummaryWhenEmpty: boolean;
    showInColumnsTable: boolean;
}

export interface CreateStructuredPropertyEvent extends StructuredPropertyEvent {
    type: EventType.CreateStructuredPropertyEvent;
}

export interface EditStructuredPropertyEvent extends StructuredPropertyEvent {
    type: EventType.EditStructuredPropertyEvent;
    propertyUrn: string;
}

export interface DeleteStructuredPropertyEvent extends StructuredPropertyEvent {
    type: EventType.DeleteStructuredPropertyEvent;
    propertyUrn: string;
}

export interface ViewStructuredPropertyEvent extends BaseEvent {
    type: EventType.ViewStructuredPropertyEvent;
    propertyUrn: string;
}

interface StructuredPropertyOnAssetEvent extends BaseEvent {
    propertyUrn: string;
    propertyType: string;
    assetUrn: string;
    assetType: EntityType;
}
export interface ApplyStructuredPropertyEvent extends StructuredPropertyOnAssetEvent {
    type: EventType.ApplyStructuredPropertyEvent;
    values: PropertyValueInput[];
}

export interface UpdateStructuredPropertyOnAssetEvent extends StructuredPropertyOnAssetEvent {
    type: EventType.UpdateStructuredPropertyOnAssetEvent;
    values: PropertyValueInput[];
}

export interface RemoveStructuredPropertyEvent extends StructuredPropertyOnAssetEvent {
    type: EventType.RemoveStructuredPropertyEvent;
}

export interface LinkAssetVersionEvent extends BaseEvent {
    type: EventType.LinkAssetVersionEvent;
    newAssetUrn: string;
    oldAssetUrn?: string;
    versionSetUrn?: string;
    entityType: EntityType;
}

export interface UnlinkAssetVersionEvent extends BaseEvent {
    type: EventType.UnlinkAssetVersionEvent;
    assetUrn: string;
    versionSetUrn?: string;
    entityType: EntityType;
}

export interface ShowAllVersionsEvent extends BaseEvent {
    type: EventType.ShowAllVersionsEvent;
    assetUrn: string;
    versionSetUrn?: string;
    entityType: EntityType;
    numVersions?: number;
    uiLocation: 'preview' | 'more-options';
}

export interface ClickUserProfileEvent extends BaseEvent {
    type: EventType.ClickUserProfile;
    location?: 'statsTabTopUsers'; // add more locations here
}

export interface ClickViewDocumentationEvent extends BaseEvent {
    type: EventType.ClickViewDocumentation;
    link: string;
    location: 'statsTab'; // add more locations here
}

export enum HomePageModule {
    YouRecentlyViewed = 'YouRecentlyViewed',
    Discover = 'Discover',
    Announcements = 'Announcements',
    PersonalSidebar = 'PersonalSidebar',
}

export interface HomePageClickEvent extends BaseEvent {
    type: EventType.HomePageClick;
    module: HomePageModule;
    section?: string;
    subSection?: string;
    value?: string; // what was actually clicked ie. an entity urn to go to a page, or "View all" for a section
}

export interface SearchBarFilterEvent extends BaseEvent {
    type: EventType.SearchBarFilter;
    field: string; // the filter field
    filterValues: string[]; // the values being filtered for
}

export interface NavBarExpandCollapseEvent extends BaseEvent {
    type: EventType.NavBarExpandCollapse;
    isExpanding: boolean; // whether this action is expanding or collapsing the nav bar
}

export interface NavBarItemClickEvent extends BaseEvent {
    type: EventType.NavBarItemClick;
    label: string; // the label of the item that is clicks from the nav sidebar
    subLabel?: string;
}

export interface FilterStatsPageEvent extends BaseEvent {
    type: EventType.FilterStatsPage;
    platform: string | null;
}

export interface FilterStatsChartLookBackEvent extends BaseEvent {
    type: EventType.FilterStatsChartLookBack;
    lookBackValue: string;
    chartName: string;
}

export interface WelcomeToDataHubModalViewEvent extends BaseEvent {
    type: EventType.WelcomeToDataHubModalViewEvent;
}

export interface WelcomeToDataHubModalInteractEvent extends BaseEvent {
    type: EventType.WelcomeToDataHubModalInteractEvent;
    currentSlide: number;
    totalSlides: number;
}

export interface WelcomeToDataHubModalExitEvent extends BaseEvent {
    type: EventType.WelcomeToDataHubModalExitEvent;
    currentSlide: number;
    totalSlides: number;
    exitMethod: 'close_button' | 'get_started_button' | 'outside_click' | 'escape_key';
}

export interface WelcomeToDataHubModalClickViewDocumentationEvent extends BaseEvent {
    type: EventType.WelcomeToDataHubModalClickViewDocumentationEvent;
    url: string;
}

export interface GithubStarClickEvent extends BaseEvent {
    type: EventType.GithubStarClickEvent;
    sourceType: 'welcomeModal' | 'resourcesMenu';
}

export interface ProductTourButtonClickEvent extends BaseEvent {
    type: EventType.ProductTourButtonClickEvent;
    originPage: string; // Page where the button was clicked
}

export interface ClickProductUpdateEvent extends BaseEvent {
    type: EventType.ClickProductUpdate;
    id: string;
    url: string;
}

export interface HomePageTemplateModuleCreateEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleCreate;
    templateUrn: string;
    isPersonal: boolean;
    moduleType: DataHubPageModuleType;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleAddEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleAdd;
    templateUrn: string;
    isPersonal: boolean;
    moduleType: DataHubPageModuleType;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleUpdateEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleUpdate;
    templateUrn: string;
    isPersonal: boolean;
    moduleType: DataHubPageModuleType;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleDeleteEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleDelete;
    templateUrn: string;
    isPersonal: boolean;
    moduleType: DataHubPageModuleType;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleMoveEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleMove;
    templateUrn: string;
    isPersonal: boolean;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleModalCreateOpenEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleModalCreateOpen;
    moduleType: DataHubPageModuleType;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleModalEditOpenEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleModalEditOpen;
    moduleType: DataHubPageModuleType;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleModalCancelEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleModalCancel;
    moduleType: DataHubPageModuleType;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateGlobalTemplateEditingStartEvent extends BaseEvent {
    type: EventType.HomePageTemplateGlobalTemplateEditingStart;
}

export interface HomePageTemplateGlobalTemplateEditingDoneEvent extends BaseEvent {
    type: EventType.HomePageTemplateGlobalTemplateEditingDone;
}

export interface HomePageTemplateResetToGlobalTemplateEvent extends BaseEvent {
    type: EventType.HomePageTemplateResetToGlobalTemplate;
}

export interface HomePageTemplateModuleAssetClickEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleAssetClick;
    moduleType: DataHubPageModuleType;
    assetUrn: string;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleExpandClickEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleExpandClick;
    moduleType: DataHubPageModuleType;
    assetUrn: string;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleViewAllClickEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleViewAllClick;
    moduleType: DataHubPageModuleType;
    location: PageTemplateSurfaceType;
}

export interface HomePageTemplateModuleLinkClickEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleLinkClick;
    link: string;
}

export interface HomePageTemplateModuleAnnouncementDismissEvent extends BaseEvent {
    type: EventType.HomePageTemplateModuleAnnouncementDismiss;
}

export interface SetDeprecationEvent extends BaseEvent {
    type: EventType.SetDeprecation;
    entityUrns: string[];
    deprecated: boolean;
    resources?: ResourceRefInput[];
}

export interface AssetPageAddSummaryElementEvent extends BaseEvent {
    type: EventType.AssetPageAddSummaryElement;
    templateUrn: string;
    elementType: SummaryElementType;
}

export interface AssetPageRemoveSummaryElementEvent extends BaseEvent {
    type: EventType.AssetPageRemoveSummaryElement;
    templateUrn: string;
    elementType: SummaryElementType;
}

export interface AssetPageReplaceSummaryElementEvent extends BaseEvent {
    type: EventType.AssetPageReplaceSummaryElement;
    templateUrn: string;
    currentElementType: SummaryElementType;
    newElementType: SummaryElementType;
}

export interface FileUploadAttemptEvent extends BaseEvent {
    type: EventType.FileUploadAttemptEvent;
    fileType: string;
    fileSize: number;
    scenario: UploadDownloadScenario;
    source: 'drag-and-drop' | 'button';
    assetUrn?: string;
    schemaFieldUrn?: string;
}

export interface FileUploadFailedEvent extends BaseEvent {
    type: EventType.FileUploadFailedEvent;
    fileType: string;
    fileSize: number;
    scenario: UploadDownloadScenario;
    source: 'drag-and-drop' | 'button';
    assetUrn?: string;
    schemaFieldUrn?: string;
    failureType: FileUploadFailureType;
    comment?: string;
}

export interface FileUploadSucceededEvent extends BaseEvent {
    type: EventType.FileUploadSucceededEvent;
    fileType: string;
    fileSize: number;
    scenario: UploadDownloadScenario;
    source: 'drag-and-drop' | 'button';
    assetUrn?: string;
    schemaFieldUrn?: string;
}

export interface FileDownloadViewEvent extends BaseEvent {
    type: EventType.FileDownloadViewEvent;
    // These fields aren't accessible while downloading
    // fileType: string;
    // fileSize: number;
    scenario: UploadDownloadScenario;
    assetUrn?: string;
    schemaFieldUrn?: string;
}

export interface FileUploadLatencyEvent extends BaseEvent {
    type: EventType.FileUploadLatencyEvent;
    url: string;
    duration: number;
}

export interface FileDownloadLatencyEvent extends BaseEvent {
    type: EventType.FileDownloadLatencyEvent;
    url: string;
    duration: number;
}

/**
 * Logged when a user creates a new document.
 */
export interface CreateDocumentEvent extends BaseEvent {
    type: EventType.CreateDocumentEvent;
    documentUrn: string;
    documentType?: string;
    hasParent: boolean;
    parentDocumentUrn?: string;
}

/**
 * Logged when a user moves a document to a different parent.
 */
export interface MoveDocumentEvent extends BaseEvent {
    type: EventType.MoveDocumentEvent;
    documentUrn: string;
    oldParentDocumentUrn?: string;
    newParentDocumentUrn?: string;
}

/**
 * Describes what kind of edit was made to a document.
 */
export enum DocumentEditType {
    Title = 'Title',
    Contents = 'Contents',
    PublishState = 'PublishState',
    Type = 'Type',
}

/**
 * Logged when a user edits a document.
 */
export interface EditDocumentEvent extends BaseEvent {
    type: EventType.EditDocumentEvent;
    documentUrn: string;
    editType: DocumentEditType;
    documentType?: string;
}

/**
 * Logged when a user deletes a document.
 */
export interface DeleteDocumentEvent extends BaseEvent {
    type: EventType.DeleteDocumentEvent;
    documentUrn: string;
    documentType?: string;
}

/**
 * Logged when a user imports documents from a source (file upload, GitHub, GitLab, Notion or Confluence).
 */
export interface ImportDocumentsEvent extends BaseEvent {
    type: EventType.ImportDocumentsEvent;
    source: 'FILE_UPLOAD' | 'GITHUB' | 'GITLAB' | 'NOTION' | 'CONFLUENCE';
    createdCount: number;
    updatedCount: number;
    failedCount: number;
}

interface GoToLogicalParentEvent extends BaseEvent {
    type: EventType.GoToLogicalParentEvent;
    entityUrn: string;
    parentUrn?: string;
}

interface GoToPhysicalChildEvent extends BaseEvent {
    type: EventType.GoToPhysicalChildEvent;
    entityUrn: string;
    childUrn?: string;
}

interface GoToLogicalParentColumnEvent extends BaseEvent {
    type: EventType.GoToLogicalParentColumnEvent;
    entityUrn: string;
    parentUrn?: string;
}

interface GoToPhysicalChildColumnEvent extends BaseEvent {
    type: EventType.GoToPhysicalChildColumnEvent;
    entityUrn: string;
    childUrn?: string;
}

/**
 * A user changed their UI language in Settings. `newLanguage` is null when they cleared their
 * choice; `browserLanguage` is what browser detection would pick, so overrides can be counted.
 */
export interface DarkModeToggleEvent extends BaseEvent {
    type: EventType.DarkModeToggleEvent;
    isDarkMode: boolean;
}

export interface LanguageChangeEvent extends BaseEvent {
    type: EventType.LanguageChangeEvent;
    previousLanguage: string;
    newLanguage: string | null;
    browserLanguage: string | null;
}

/**
 * Viewed a micro frontend (MFE) route under /mfe, whether reached from the nav bar or a direct link.
 */
export interface MfePageViewEvent extends BaseEvent {
    type: EventType.MfePageViewEvent;
    /** the id of the MFE from the MFE config yaml */
    mfeId: string;
    /** the label of the MFE from the MFE config yaml */
    mfeLabel: string;
    /** the path of the MFE from the MFE config yaml, without the /mfe prefix */
    mfePath: string;
}

/**
 * How a micro frontend remote module load ended:
 * - success: the remote's mount function was called
 * - timeout: the remote did not load within the configured load timeout
 * - load_error: fetching or unwrapping the remote module failed
 * - invalid_mount: the remote loaded but exposed no mount function
 * - container_missing: the host container element was not in the DOM
 * - disabled: the MFE is disabled in the config yaml, so it was not mounted
 * - abandoned: the user left the page before the remote finished loading
 */
export type MfeLoadOutcome =
    | 'success'
    | 'timeout'
    | 'load_error'
    | 'invalid_mount'
    | 'container_missing'
    | 'disabled'
    | 'abandoned';

/**
 * A micro frontend (MFE) remote module load settled, successfully or not.
 */
export interface MfeLoadEvent extends BaseEvent {
    type: EventType.MfeLoadEvent;
    /** the id of the MFE from the MFE config yaml */
    mfeId: string;
    /** the label of the MFE from the MFE config yaml */
    mfeLabel: string;
    /** how the load ended */
    outcome: MfeLoadOutcome;
    /** milliseconds from the start of the load until it settled */
    durationMs: number;
    /** the remote-module load timeout that applied to this load, in milliseconds */
    loadTimeoutMs: number;
}

/**
 * Event consisting of a union of specific event types.
 */
export type Event =
    | PageViewEvent
    | HomePageViewEvent
    | IntroduceYourselfViewEvent
    | IntroduceYourselfSubmitEvent
    | IntroduceYourselfSkipEvent
    | SignUpEvent
    | LogInEvent
    | LogOutEvent
    | ResetCredentialsEvent
    | SearchEvent
    | HomePageSearchEvent
    | HomePageExploreAllClickEvent
    | SearchBarExploreAllClickEvent
    | SearchResultsExploreAllClickEvent
    | SearchResultsViewEvent
    | SearchResultClickEvent
    | SearchFiltersClearAllEvent
    | SearchFiltersShowMoreEvent
    | BrowseResultClickEvent
    | HomePageBrowseResultClickEvent
    | BrowseV2ToggleSidebarEvent
    | BrowseV2ToggleNodeEvent
    | BrowseV2SelectNodeEvent
    | BrowseV2EntityLinkClickEvent
    | EntityViewEvent
    | EntitySectionViewEvent
    | EntityActionEvent
    | RecommendationImpressionEvent
    | SearchAcrossLineageEvent
    | SearchAcrossLineageResultsViewEvent
    | VisualLineageViewEvent
    | VisualLineageExpandGraphEvent
    | DownloadAsCsvEvent
    | RecommendationClickEvent
    | HomePageRecommendationClickEvent
    | BatchEntityActionEvent
    | CreateAccessTokenEvent
    | RevokeAccessTokenEvent
    | CreateGroupEvent
    | CreateInviteLinkEvent
    | CreateResetCredentialsLinkEvent
    | DeleteEntityEvent
    | SelectUserRoleEvent
    | SelectGroupRoleEvent
    | BatchSelectUserRoleEvent
    | CreatePolicyEvent
    | UpdatePolicyEvent
    | DeactivatePolicyEvent
    | ActivatePolicyEvent
    | ShowSimplifiedHomepageEvent
    | ShowStandardHomepageEvent
    | CreateGlossaryEntityEvent
    | CreateDomainEvent
    | MoveDomainEvent
    | MoveDataProductEvent
    | CreateIngestionSourceEvent
    | UpdateIngestionSourceEvent
    | DeleteIngestionSourceEvent
    | ExecuteIngestionSourceEvent
    | ShowStandardHomepageEvent
    | SsoEvent
    | CreateViewEvent
    | UpdateViewEvent
    | SetUserDefaultViewEvent
    | SetGlobalDefaultViewEvent
    | ManuallyCreateLineageEvent
    | ManuallyDeleteLineageEvent
    | LineageGraphTimeRangeSelectionEvent
    | LineageTabTimeRangeSelectionEvent
    | CreateQueryEvent
    | UpdateQueryEvent
    | DeleteQueryEvent
    | SelectAutoCompleteOption
    | SelectQuickFilterEvent
    | DeselectQuickFilterEvent
    | EmbedProfileViewEvent
    | EmbedProfileViewInDataHubEvent
    | EmbedLookupNotFoundEvent
    | CreateBusinessAttributeEvent
    | ExpandLineageEvent
    | ContractLineageEvent
    | ShowHideLineageColumnsEvent
    | SearchLineageColumnsEvent
    | FilterLineageColumnsEvent
    | DrillDownLineageEvent
    | CreateStructuredPropertyClickEvent
    | CreateStructuredPropertyEvent
    | EditStructuredPropertyEvent
    | DeleteStructuredPropertyEvent
    | ViewStructuredPropertyEvent
    | ApplyStructuredPropertyEvent
    | UpdateStructuredPropertyOnAssetEvent
    | RemoveStructuredPropertyEvent
    | ClickDocRequestCTA
    | LinkAssetVersionEvent
    | UnlinkAssetVersionEvent
    | ShowAllVersionsEvent
    | NavBarExpandCollapseEvent
    | NavBarItemClickEvent
    | HomePageClickEvent
    | SearchBarFilterEvent
    | FilterStatsPageEvent
    | FilterStatsChartLookBackEvent
    | ClickUserProfileEvent
    | ClickViewDocumentationEvent
    | ClickProductUpdateEvent
    | HomePageTemplateModuleCreateEvent
    | HomePageTemplateModuleAddEvent
    | HomePageTemplateModuleUpdateEvent
    | HomePageTemplateModuleDeleteEvent
    | HomePageTemplateModuleMoveEvent
    | HomePageTemplateModuleModalCreateOpenEvent
    | HomePageTemplateModuleModalEditOpenEvent
    | HomePageTemplateModuleModalCancelEvent
    | HomePageTemplateGlobalTemplateEditingStartEvent
    | HomePageTemplateGlobalTemplateEditingDoneEvent
    | HomePageTemplateResetToGlobalTemplateEvent
    | HomePageTemplateModuleAssetClickEvent
    | HomePageTemplateModuleExpandClickEvent
    | HomePageTemplateModuleViewAllClickEvent
    | HomePageTemplateModuleLinkClickEvent
    | HomePageTemplateModuleAnnouncementDismissEvent
    | SetDeprecationEvent
    | WelcomeToDataHubModalViewEvent
    | WelcomeToDataHubModalInteractEvent
    | WelcomeToDataHubModalExitEvent
    | WelcomeToDataHubModalClickViewDocumentationEvent
    | ProductTourButtonClickEvent
    | GithubStarClickEvent
    | IngestionTestConnectionEvent
    | IngestionExecutionResultViewedEvent
    | IngestionViewAllClickEvent
    | IngestionViewAllClickWarningEvent
    | AssetPageAddSummaryElementEvent
    | AssetPageRemoveSummaryElementEvent
    | AssetPageReplaceSummaryElementEvent
    | FileUploadAttemptEvent
    | FileUploadFailedEvent
    | FileUploadSucceededEvent
    | FileDownloadViewEvent
    | FileUploadLatencyEvent
    | FileDownloadLatencyEvent
    | CreateDocumentEvent
    | MoveDocumentEvent
    | EditDocumentEvent
    | DeleteDocumentEvent
    | IngestionTestConnectionClickEvent
    | IngestionTestConnectionCloseEvent
    | EnterIngestionFlowEvent
    | IngestionSelectSourceEvent
    | IngestionEnterConfigurationEvent
    | IngestionEnterSyncScheduleEvent
    | IngestionExitConfigurationEvent
    | CloseCreateSourceEducationModalEvent
    | ImportDocumentsEvent
    | GoToLogicalParentEvent
    | GoToPhysicalChildEvent
    | GoToLogicalParentColumnEvent
    | GoToPhysicalChildColumnEvent
    | LanguageChangeEvent
    | DarkModeToggleEvent
    | MfePageViewEvent
    | MfeLoadEvent;
