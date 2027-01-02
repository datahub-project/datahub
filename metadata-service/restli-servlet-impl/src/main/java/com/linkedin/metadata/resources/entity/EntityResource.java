package com.linkedin.metadata.resources.entity;

import static com.datahub.authorization.AuthUtil.*;
import static com.linkedin.metadata.authorization.ApiGroup.COUNTS;
import static com.linkedin.metadata.authorization.ApiGroup.LINEAGE;
import static com.linkedin.metadata.authorization.ApiGroup.TIMESERIES;
import static com.linkedin.metadata.authorization.ApiOperation.DELETE;
import static com.linkedin.metadata.authorization.ApiOperation.EXISTS;
import static com.linkedin.metadata.authorization.ApiOperation.READ;
import static com.linkedin.metadata.Constants.QUERY_ENTITY_NAME;
import static com.linkedin.metadata.entity.validation.ValidationApiUtils.validateTrimOrThrow;
import static com.linkedin.metadata.entity.validation.ValidationUtils.*;
import static com.linkedin.metadata.resources.restli.RestliConstants.*;
import static com.linkedin.metadata.search.utils.SearchUtils.*;
import static com.linkedin.metadata.authorization.EntityAuthorizationUtils.isAPIAuthorizedEntityUrns;
import static com.linkedin.metadata.utils.PegasusUtils.*;
import static com.linkedin.metadata.utils.SystemMetadataUtils.generateSystemMetadataIfEmpty;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.codahale.metrics.MetricRegistry;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.EntitySpec;
import com.linkedin.metadata.config.ConfigUtils;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.resources.restli.RestliUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import io.datahubproject.metadata.context.usage.UsageOperation;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.services.RestrictedService;
import com.linkedin.data.template.SetMode;
import io.datahubproject.metadata.context.OperationContext;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.datahub.util.RecordUtils;
import com.linkedin.data.template.LongMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.entity.Entity;
import com.linkedin.entity.FilterExistingUrnsRequest;
import com.linkedin.metadata.authorization.AssertionAuthorizationUtils;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.browse.BrowseResult;
import com.linkedin.metadata.browse.BrowseResultEntity;
import com.linkedin.metadata.browse.BrowseResultEntityArray;
import com.linkedin.metadata.entity.DeleteEntityService;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.NewModelUtils;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.entity.validation.RetiredNameException;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.LineageDirection;
import com.linkedin.metadata.models.EntitySpecUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.AutoCompleteEntity;
import com.linkedin.metadata.query.AutoCompleteEntityArray;
import com.linkedin.metadata.query.AutoCompleteResult;
import com.linkedin.metadata.query.ListResult;
import com.linkedin.metadata.query.ListUrnsResult;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.run.AspectRowSummaryArray;
import com.linkedin.metadata.run.DeleteEntityResponse;
import com.linkedin.metadata.run.DeleteReferencesResponse;
import com.linkedin.metadata.run.RollbackResponse;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.LineageScrollResult;
import com.linkedin.metadata.search.LineageSearchEntity;
import com.linkedin.metadata.search.LineageSearchEntityArray;
import com.linkedin.metadata.search.LineageSearchResult;
import com.linkedin.metadata.search.LineageSearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.parseq.Task;
import com.linkedin.restli.common.HttpStatus;
import com.linkedin.restli.internal.server.methods.AnyRecord;
import com.linkedin.restli.server.RestLiServiceException;
import com.linkedin.restli.server.annotations.Action;
import com.linkedin.restli.server.annotations.ActionParam;
import com.linkedin.restli.server.annotations.Optional;
import com.linkedin.restli.server.annotations.QueryParam;
import com.linkedin.restli.server.annotations.RestLiCollection;
import com.linkedin.restli.server.annotations.RestMethod;
import com.linkedin.restli.server.resources.CollectionResourceTaskTemplate;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.net.URISyntaxException;
import java.time.Clock;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.inject.Named;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.maven.artifact.versioning.ComparableVersion;

/** Single unified resource for fetching, updating, searching, & browsing DataHub entities */
@Slf4j
@RestLiCollection(name = "entities", namespace = "com.linkedin.entity")
public class EntityResource extends CollectionResourceTaskTemplate<String, Entity> {

  private static final String ACTION_SEARCH = "search";
  private static final String ACTION_LIST = "list";
  private static final String ACTION_SEARCH_ACROSS_ENTITIES = "searchAcrossEntities";
  private static final String ACTION_SEARCH_ACROSS_LINEAGE = "searchAcrossLineage";
  private static final String ACTION_SCROLL_ACROSS_ENTITIES = "scrollAcrossEntities";
  private static final String ACTION_SCROLL_ACROSS_LINEAGE = "scrollAcrossLineage";
  private static final String ACTION_BATCH_INGEST = "batchIngest";
  private static final String ACTION_LIST_URNS = "listUrns";
  private static final String ACTION_APPLY_RETENTION = "applyRetention";
  private static final String ACTION_FILTER = "filter";
  private static final String ACTION_DELETE = "delete";
  private static final String ACTION_EXISTS = "exists";
  private static final String ACTION_FILTER_EXISTING_URNS = "filterExistingUrns";
  private static final String PARAM_ENTITY = "entity";
  private static final String PARAM_ENTITIES = "entities";
  private static final String PARAM_COUNT = "count";
  private static final String PARAM_FULLTEXT = "fulltext";
  private static final String PARAM_VALUE = "value";
  private static final String PARAM_ASPECT_NAME = "aspectName";
  private static final String PARAM_START_TIME_MILLIS = "startTimeMillis";
  private static final String PARAM_END_TIME_MILLIS = "endTimeMillis";
  private static final String PARAM_URN = "urn";
  private static final String PARAM_REQUEST = "request";
  private static final String PARAM_INCLUDE_SOFT_DELETE = "includeSoftDelete";
  private static final String SYSTEM_METADATA = "systemMetadata";
  private final Clock _clock = Clock.systemUTC();

  @Inject
  @Named("entityService")
  private EntityService<?> entityService;

  @Inject
  @Named("searchService")
  private SearchService searchService;

  @Inject
  @Named("entitySearchService")
  private EntitySearchService entitySearchService;

  @Inject
  @Named("systemMetadataService")
  private SystemMetadataService systemMetadataService;

  @Inject
  @Named("relationshipSearchService")
  private LineageSearchService lineageSearchService;

  @Inject
  @Named("kafkaEventProducer")
  private EventProducer eventProducer;

  @Inject
  @Named("graphService")
  private GraphService graphService;

  @Inject
  @Named("deleteEntityService")
  private DeleteEntityService deleteEntityService;

  @Inject
  @Named("hardDeleteService")
  private HardDeleteService hardDeleteService;

  @Inject
  @Named("timeseriesAspectService")
  private TimeseriesAspectService timeseriesAspectService;

  @Inject
  @Named("authorizerChain")
  private Authorizer authorizer;

  @Inject
  @Named("systemOperationContext")
  private OperationContext systemOperationContext;

  @Inject
  @Named("restrictedService")
  private RestrictedService restrictedService;

  @Inject
  private ElasticSearchConfiguration searchConfiguration;

  @VisibleForTesting
  void setEntityService(EntityService<?> entityService) {
    this.entityService = entityService;
  }

  @VisibleForTesting
  void setTimeseriesAspectService(TimeseriesAspectService timeseriesAspectService) {
    this.timeseriesAspectService = timeseriesAspectService;
  }

  @VisibleForTesting
  void setAuthorizer(Authorizer authorizer) {
    this.authorizer = authorizer;
  }

  @VisibleForTesting
  void setHardDeleteService(HardDeleteService hardDeleteService) {
    this.hardDeleteService = hardDeleteService;
  }

  @VisibleForTesting
  void setDeleteEntityService(DeleteEntityService deleteEntityService) {
    this.deleteEntityService = deleteEntityService;
  }

  @VisibleForTesting
  void setSystemOperationContext(OperationContext systemOperationContext) {
    this.systemOperationContext = systemOperationContext;
  }

  /** Retrieves the value for an entity that is made up of latest versions of specified aspects. */
  @RestMethod.Get
  @Nonnull
  @WithSpan
  public Task<AnyRecord> get(
      @Nonnull String urnStr, @QueryParam(PARAM_ASPECTS) @Optional @Nullable String[] aspectNames)
      throws URISyntaxException {
    log.debug("GET {}", urnStr);
    final Urn urn = Urn.createFromString(urnStr);

    Authentication auth = AuthenticationContext.getAuthentication();
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "restrictedService", urn.getEntityType()).withUsageOperation(UsageOperation.METADATA_READ), authorizer, auth, true);

    if (!isAPIAuthorizedEntityUrns(
            opContext,
            READ,
            List.of(urn))) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity " + urn);
    }

    return RestliUtils.toTask(opContext,
        () -> {
          // This legacy Snapshot-based API has no per-field mapper the way GraphQL has, so
          // SQL-bearing aspects the actor lacks VIEW_ENTITY_QUERIES for are pruned from the
          // requested set before the fetch, rather than redacted from the returned Snapshot
          // afterward. An explicitly empty aspects=List() must resolve to the full aspect set
          // exactly like an omitted param does: an empty set reaching entityService.getEntity is
          // read as "fetch everything" by the lower layer, so leaving it empty here would bypass
          // pruning entirely instead of pruning nothing.
          final Set<String> requestedAspects =
              aspectNames == null || aspectNames.length == 0
                  ? opContext.getEntityAspectNames(urn)
                  : new HashSet<>(Arrays.asList(aspectNames));
          final Set<String> projectedAspects =
              pruneQuerySqlRestrictedAspects(opContext, urn, requestedAspects);
          final Entity entity = entityService.getEntity(opContext, urn, projectedAspects, true);
          if (entity == null) {
            throw RestliUtils.resourceNotFoundException(String.format("Did not find %s", urnStr));
          }
          return new AnyRecord(entity.data());
        },
        MetricRegistry.name(this.getClass(), "get"));
  }

  @RestMethod.BatchGet
  @Nonnull
  @WithSpan
  public Task<Map<String, AnyRecord>> batchGet(
      @Nonnull Set<String> urnStrs,
      @QueryParam(PARAM_ASPECTS) @Optional @Nullable String[] aspectNames)
      throws URISyntaxException {
    log.debug("BATCH GET {}", urnStrs);
    final Set<Urn> urns = new HashSet<>();
    for (final String urnStr : urnStrs) {
      urns.add(Urn.createFromString(urnStr));
    }

    Authentication auth = AuthenticationContext.getAuthentication();
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "batchGet", urnStrs).withUsageOperation(UsageOperation.METADATA_READ), authorizer, auth, true);

    if (!isAPIAuthorizedEntityUrns(
            opContext,
            READ,
            urns)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entities: " + urnStrs);
    }

    return RestliUtils.toTask(opContext,
        () -> {
          // Same normalization as get() above: an explicitly empty aspects=List() must fall back
          // to each urn's full aspect set exactly like an omitted param does.
          final Set<String> explicitAspects =
              aspectNames == null || aspectNames.length == 0
                  ? null
                  : new HashSet<>(Arrays.asList(aspectNames));

          // Same pruning as get() above, but urns in one batch can span entity types (or differ
          // in which SQL-bearing aspect is restricted for them), so each urn's final projected
          // set is resolved individually; urns that land on the same set (the common case) still
          // share a single getEntities call.
          final Map<Set<String>, Set<Urn>> urnsByProjectedAspects = new HashMap<>();
          for (Urn urn : urns) {
            final Set<String> requestedAspects =
                explicitAspects == null ? opContext.getEntityAspectNames(urn) : explicitAspects;
            final Set<String> projectedAspects =
                pruneQuerySqlRestrictedAspects(opContext, urn, requestedAspects);
            urnsByProjectedAspects
                .computeIfAbsent(projectedAspects, k -> new HashSet<>())
                .add(urn);
          }

          final Map<String, AnyRecord> result = new HashMap<>();
          for (Map.Entry<Set<String>, Set<Urn>> group : urnsByProjectedAspects.entrySet()) {
            entityService
                .getEntities(opContext, group.getValue(), group.getKey(), true)
                .forEach((urn, entity) -> result.put(urn.toString(), new AnyRecord(entity.data())));
          }
          return result;
        },
        MetricRegistry.name(this.getClass(), "batchGet"));
  }

  /**
   * Removes SQL-bearing aspects the actor lacks {@code VIEW_ENTITY_QUERIES} for from {@code
   * requested}. Never returns an empty set when {@code requested} was non-empty: {@code
   * EntityServiceImpl#getLatestAspect} treats an empty aspect-name set as "fetch every registered
   * aspect", so a request for only a restricted aspect would otherwise prune down to empty and
   * have the lower layer silently widen the fetch back to everything — including the very aspect
   * just restricted. Falls back to the entity's own key aspect name in that case, which combined
   * with this class's {@code alwaysIncludeKeyAspect=true} reproduces the existing "always return
   * the key" contract without leaking anything else.
   */
  private static Set<String> pruneQuerySqlRestrictedAspects(
      @Nonnull OperationContext opContext, @Nonnull Urn urn, @Nonnull Set<String> requested) {
    final Set<String> projected = new HashSet<>(requested);
    projected.removeIf(
        aspectName -> EntityAuthorizationUtils.isQuerySqlAspectRestricted(opContext, urn, aspectName));
    if (projected.isEmpty() && !requested.isEmpty()) {
      return Collections.singleton(
          opContext
              .getEntityRegistry()
              .getEntitySpec(urn.getEntityType())
              .getKeyAspectSpec()
              .getName());
    }
    return projected;
  }

  @Action(name = ACTION_INGEST)
  @Nonnull
  @WithSpan
  public Task<Void> ingest(
      @ActionParam(PARAM_ENTITY) @Nonnull Entity entity,
      @ActionParam(SYSTEM_METADATA) @Optional @Nullable SystemMetadata providedSystemMetadata)
      throws URISyntaxException {
    Authentication authentication = AuthenticationContext.getAuthentication();
    String actorUrnStr = authentication.getActor().toUrnStr();
    final Urn urn = com.datahub.util.ModelUtils.getUrnFromSnapshotUnion(entity.getValue());
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(actorUrnStr, getContext(),
                    ACTION_INGEST, urn.getEntityType()).withUsageOperation(UsageOperation.METADATA_INGEST), authorizer, authentication, true);

    rejectIfRetired(opContext, urn);

    if (!EntityAuthorizationUtils.isAPIAuthorizedUpsertUrns(opContext, List.of(urn))) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User " + actorUrnStr + " is unauthorized to edit entity " + urn);
    }

    try {
      validateTrimOrThrow(entity);
    } catch (ValidationException e) {
      throw new RestLiServiceException(HttpStatus.S_422_UNPROCESSABLE_ENTITY, e);
    }
    rejectRetiredAspects(opContext, entity);

    SystemMetadata systemMetadata = generateSystemMetadataIfEmpty(providedSystemMetadata);

    final AuditStamp auditStamp =
        new AuditStamp().setTime(_clock.millis()).setActor(Urn.createFromString(actorUrnStr));

    // variables referenced in lambdas are required to be final
    final SystemMetadata finalSystemMetadata = systemMetadata;
    return RestliUtils.toTask(opContext,
        () -> {
          entityService.ingestEntity(opContext, entity, auditStamp, finalSystemMetadata);
          return null;
        },
        MetricRegistry.name(this.getClass(), "ingest"));
  }

  @Action(name = ACTION_BATCH_INGEST)
  @Nonnull
  @WithSpan
  public Task<Void> batchIngest(
      @ActionParam(PARAM_ENTITIES) @Nonnull Entity[] entities,
      @ActionParam(SYSTEM_METADATA) @Optional @Nullable SystemMetadata[] systemMetadataList)
      throws URISyntaxException {

    Authentication authentication = AuthenticationContext.getAuthentication();
    String actorUrnStr = authentication.getActor().toUrnStr();
    List<Urn> urns = Arrays.stream(entities)
            .map(Entity::getValue)
            .map(com.datahub.util.ModelUtils::getUrnFromSnapshotUnion).collect(Collectors.toList());
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(actorUrnStr,
                    getContext(), ACTION_BATCH_INGEST, urns.stream().map(Urn::getEntityType).collect(Collectors.toList()))
                .withUsageOperation(UsageOperation.METADATA_INGEST)
                .withUsageQuantity(entities.length),
            authorizer, authentication, true);

    urns.forEach(urn -> rejectIfRetired(opContext, urn));

    if (!EntityAuthorizationUtils.isAPIAuthorizedUpsertUrns(opContext, urns)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User " + actorUrnStr +  " is unauthorized to edit entities.");
    }

    for (Entity entity : entities) {
      try {
        validateTrimOrThrow(entity);
      } catch (ValidationException e) {
        throw new RestLiServiceException(HttpStatus.S_422_UNPROCESSABLE_ENTITY, e);
      }
    }
    // Before any snapshot is written: they are written one at a time.
    for (Entity entity : entities) {
      rejectRetiredAspects(opContext, entity);
    }

    final AuditStamp auditStamp =
        new AuditStamp().setTime(_clock.millis()).setActor(Urn.createFromString(actorUrnStr));

    if (systemMetadataList == null) {
      systemMetadataList = new SystemMetadata[entities.length];
    }

    if (entities.length != systemMetadataList.length) {
      throw RestliUtils.invalidArgumentsException("entities and systemMetadata length must match");
    }

    final List<SystemMetadata> finalSystemMetadataList =
        Arrays.stream(systemMetadataList)
            .map(SystemMetadataUtils::generateSystemMetadataIfEmpty)
            .collect(Collectors.toList());

    return RestliUtils.toTask(opContext,
        () -> {
          entityService.ingestEntities(opContext,
              Arrays.asList(entities), auditStamp, finalSystemMetadataList);
          return null;
        },
        MetricRegistry.name(this.getClass(), "batchIngest"));
  }

  /**
   * Rejects a write of a retired entity type, of a urn whose key holds one, or of an aspect retired
   * from it, with a 422 saying it was retired. Snapshot ingest would reject it when the write's
   * items are built; checking here also comes before authorization, which can't evaluate a type the
   * registry no longer holds.
   */
  private static void rejectIfRetired(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    reject(ValidationApiUtils.findRetiredForUrn(opContext.getEntityRegistry(), urn, null));
  }

  private static void reject(@Nonnull java.util.Optional<RetiredNameException> retired) {
    retired.ifPresent(e -> {
      throw new RestLiServiceException(HttpStatus.S_422_UNPROCESSABLE_ENTITY, e.getMessage());
    });
  }

  /** As {@link #rejectIfRetired} for each aspect of a snapshot that passed schema validation. */
  private static void rejectRetiredAspects(@Nonnull OperationContext opContext, @Nonnull Entity entity) {
    final RecordTemplate snapshot = RecordUtils.getSelectedRecordTemplateFromUnion(entity.getValue());
    final String entityType = com.datahub.util.ModelUtils.getUrnFromSnapshot(snapshot).getEntityType();
    NewModelUtils.getAspectsFromSnapshot(snapshot)
        .forEach(
            aspect ->
                reject(
                    ValidationApiUtils.findRetired(
                        opContext.getEntityRegistry(), entityType, aspect.getFirst())));
  }

  @Action(name = ACTION_SEARCH)
  @Nonnull
  @WithSpan
  public Task<SearchResult> search(
      @ActionParam(PARAM_ENTITY) @Nonnull String entityName,
      @ActionParam(PARAM_INPUT) @Nonnull String input,
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_SORT) @Optional @Nullable SortCriterion sortCriterion,
      @ActionParam(PARAM_SORT_CRITERIA) @Optional @Nullable SortCriterion[] sortCriteria,
      @ActionParam(PARAM_START) int start,
      @ActionParam(PARAM_COUNT) @Nullable Integer count,
      @Optional @Deprecated @Nullable @ActionParam(PARAM_FULLTEXT) Boolean fulltext,
      @Optional @Nullable @ActionParam(PARAM_SEARCH_FLAGS) SearchFlags searchFlags) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(systemOperationContext,
                    RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(), ACTION_SEARCH, entityName).withUsageOperation(UsageOperation.SEARCH_QUERY), authorizer, auth, true)
            .withSearchFlags(flags -> searchFlags != null ? searchFlags : new SearchFlags().setFulltext(Boolean.TRUE.equals(fulltext)));


    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(
        opContext, List.of(entityName))) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    List<SortCriterion> sortCriterionList = getSortCriteria(sortCriteria, sortCriterion);

    log.debug("GET SEARCH RESULTS for {} with query {}", entityName, input);
    // TODO - change it to use _searchService once we are confident on it's latency
    return RestliUtils.toTask(opContext,
        () -> {
          final SearchResult result;
          // This API is not used by the frontend for search bars so we default to structured
          result =
              entitySearchService.search(opContext,
                  List.of(entityName), input, filter, sortCriterionList, start, count);

          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(SearchEntity::getEntity)
                      .collect(Collectors.toList()));
          result.setEntities(
              new SearchEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getEntity()))
                      .collect(Collectors.toList())));

          return validateSearchResult(opContext, result, entityService);
        },
        MetricRegistry.name(this.getClass(), "search"));
  }

  @Action(name = ACTION_SEARCH_ACROSS_ENTITIES)
  @Nonnull
  @WithSpan
  public Task<SearchResult> searchAcrossEntities(
      @ActionParam(PARAM_ENTITIES) @Optional @Nullable String[] entities,
      @ActionParam(PARAM_INPUT) @Nonnull String input,
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_SORT) @Optional @Nullable SortCriterion sortCriterion,
      @ActionParam(PARAM_SORT_CRITERIA) @Optional @Nullable SortCriterion[] sortCriteria,
      @ActionParam(PARAM_START) int start,
      @ActionParam(PARAM_COUNT) @Nullable Integer count,
      @ActionParam(PARAM_SEARCH_FLAGS) @Optional SearchFlags searchFlags) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                            ACTION_SEARCH_ACROSS_ENTITIES, entities).withUsageOperation(UsageOperation.SEARCH_QUERY), authorizer, auth, true)
            .withSearchFlags(flags -> searchFlags != null ? searchFlags : new SearchFlags().setFulltext(true));

    List<String> entityList = entitiesToSearch(opContext, entities, count);
    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(opContext, entityList)) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    List<SortCriterion> sortCriterionList = getSortCriteria(sortCriteria, sortCriterion);

    log.debug("GET SEARCH RESULTS ACROSS ENTITIES for {} with query {}", entityList, input);
    if (entityList.isEmpty() && !namesEntityTypes(entities)) {
      // The caller may read none of the default types; an empty list would search every type.
      return RestliUtils.toTask(
          opContext,
          () -> searchService.emptySearchResult(start, count),
          "searchAcrossEntities");
    }
    if (onlyUnknownEntityTypes(opContext.getEntityRegistry(), entities, entityList)) {
      // Every requested type is unknown to the registry (e.g. named by a client built for a newer
      // version, after a rollback). An empty list would otherwise mean "search every type".
      return RestliUtils.toTask(
          opContext,
          () -> searchService.emptySearchResult(start, count),
          "searchAcrossEntities");
    }
    return RestliUtils.toTask(
        () -> {
          SearchResult result = searchService.searchAcrossEntities(opContext, entityList, input, filter, sortCriterionList, start, count);
          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(SearchEntity::getEntity)
                      .collect(Collectors.toList()));
          result.setEntities(
              new SearchEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getEntity()))
                      .collect(Collectors.toList())));

          return validateSearchResult(opContext, result, entityService);
        });
  }

  /**
   * Returns the subset of {@code urns} the actor may view: query urns are filtered individually
   * (subject-dataset scoped, so authorization can vary within one page), while everything else
   * keeps the existing all-or-nothing check — an unauthorized non-query urn still rejects the
   * whole request, matching existing behavior for those entity types.
   *
   * <p>Known limitation, accepted and documented rather than implemented, for every caller of this
   * method: the {@code total}/{@code numEntities} on the {@code SearchResult}/{@code ScrollResult}/
   * {@code LineageSearchResult}/{@code LineageScrollResult} these calls filter is the search
   * backend's raw, unfiltered candidate count, not recomputed against the authorized-only subset
   * returned here. When a page mixes query and non-query entities, a total can include queries the
   * actor can't see, and the returned page can come back with fewer entities than requested
   * without that being reflected in the total. An exact fix would require scrolling to exhaustion
   * and authorizing per batch before slicing and reporting an exact total — the pattern
   * ListQueriesResolver uses for GraphQL — which is out of scope for this Rest.li surface.
   */
  private Set<Urn> authorizedResultUrns(OperationContext opContext, List<Urn> urns) {
    List<Urn> queryUrns =
        urns.stream()
            .filter(urn -> QUERY_ENTITY_NAME.equals(urn.getEntityType()))
            .collect(Collectors.toList());
    List<Urn> otherUrns =
        urns.stream()
            .filter(urn -> !QUERY_ENTITY_NAME.equals(urn.getEntityType()))
            .collect(Collectors.toList());
    if (!otherUrns.isEmpty()
        && !EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, READ, otherUrns)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized get entity.");
    }
    Set<Urn> authorized = new HashSet<>(otherUrns);
    authorized.addAll(EntityAuthorizationUtils.filterAPIAuthorizedQueryUrns(opContext, queryUrns));
    return authorized;
  }

  private List<SortCriterion> getSortCriteria(@Nullable SortCriterion[] sortCriteria, @Nullable SortCriterion sortCriterion) {
    List<SortCriterion> sortCriterionList;
    if (sortCriteria != null) {
      sortCriterionList = Arrays.asList(sortCriteria);
    } else if (sortCriterion != null) {
      sortCriterionList = Collections.singletonList(sortCriterion);
    } else {
      sortCriterionList = Collections.emptyList();
    }
    return sortCriterionList;
  }

  @Action(name = ACTION_SCROLL_ACROSS_ENTITIES)
  @Nonnull
  @WithSpan
  public Task<ScrollResult> scrollAcrossEntities(
      @ActionParam(PARAM_ENTITIES) @Optional @Nullable String[] entities,
      @ActionParam(PARAM_INPUT) @Nonnull String input,
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_SORT) @Optional @Nullable SortCriterion sortCriterion,
      @ActionParam(PARAM_SORT_CRITERIA) @Optional @Nullable SortCriterion[] sortCriteria,
      @ActionParam(PARAM_SCROLL_ID) @Optional @Nullable String scrollId,
      @ActionParam(PARAM_KEEP_ALIVE) String keepAlive,
      @ActionParam(PARAM_COUNT) @Nullable Integer count,
      @ActionParam(PARAM_SEARCH_FLAGS) @Optional SearchFlags searchFlags) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
                    systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                            ACTION_SCROLL_ACROSS_ENTITIES, entities).withUsageOperation(UsageOperation.SEARCH_QUERY), authorizer, auth, true)
            .withSearchFlags(flags -> searchFlags != null ? searchFlags : new SearchFlags().setFulltext(true));

    List<String> entityList = entitiesToSearch(opContext, entities, count);
    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(opContext, entityList)) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    List<SortCriterion> sortCriterionList = getSortCriteria(sortCriteria, sortCriterion);

    log.debug(
        "GET SCROLL RESULTS ACROSS ENTITIES for {} with query {} and scroll ID: {}",
        entityList,
        input,
        scrollId);
    if (entityList.isEmpty() && !namesEntityTypes(entities)) {
      return RestliUtils.toTask(
          opContext,
          () -> searchService.emptyScrollResult(count),
          "scrollAcrossEntities");
    }
    if (onlyUnknownEntityTypes(opContext.getEntityRegistry(), entities, entityList)) {
      // See searchAcrossEntities: never widen a request for unknown types to every type.
      return RestliUtils.toTask(
          opContext,
          () -> searchService.emptyScrollResult(count),
          "scrollAcrossEntities");
    }

    return RestliUtils.toTask(opContext,
        () -> {
          ScrollResult result = searchService.scrollAcrossEntities(
                  opContext,
                  entityList,
                  input,
                  filter,
                  sortCriterionList,
                  scrollId,
                  keepAlive,
                  count);
          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(SearchEntity::getEntity)
                      .collect(Collectors.toList()));
          result.setEntities(
              new SearchEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getEntity()))
                      .collect(Collectors.toList())));

          return validateScrollResult(opContext, result, entityService);
        },
        "scrollAcrossEntities");
  }

  @Action(name = ACTION_SEARCH_ACROSS_LINEAGE)
  @Nonnull
  @WithSpan
  public Task<LineageSearchResult> searchAcrossLineage(
      @ActionParam(PARAM_URN) @Nonnull String urnStr,
      @ActionParam(PARAM_DIRECTION) String direction,
      @ActionParam(PARAM_ENTITIES) @Optional @Nullable String[] entities,
      @ActionParam(PARAM_INPUT) @Optional @Nullable String input,
      @ActionParam(PARAM_MAX_HOPS) @Optional @Nullable Integer maxHops,
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_SORT) @Optional @Nullable SortCriterion sortCriterion,
      @ActionParam(PARAM_SORT_CRITERIA) @Optional @Nullable SortCriterion[] sortCriteria,
      @ActionParam(PARAM_START) int start,
      @ActionParam(PARAM_COUNT) @Nullable Integer count,
      @ActionParam(PARAM_START_TIME_MILLIS) @Optional @Nullable Long startTimeMillis,
      @ActionParam(PARAM_END_TIME_MILLIS) @Optional @Nullable Long endTimeMillis,
      @Optional @Nullable @ActionParam(PARAM_SEARCH_FLAGS) SearchFlags searchFlags)
      throws URISyntaxException {
    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
                    systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                            ACTION_SEARCH_ACROSS_LINEAGE, entities).withUsageOperation(UsageOperation.LINEAGE_QUERY), authorizer, auth, true)
            .withSearchFlags(flags -> (searchFlags != null ? searchFlags : new SearchFlags().setFulltext(true))
                    .setIncludeRestricted(true))
            .withLineageFlags(flags -> flags.setStartTimeMillis(startTimeMillis, SetMode.REMOVE_IF_NULL)
                    .setEndTimeMillis(endTimeMillis, SetMode.REMOVE_IF_NULL));

    if (!isAPIAuthorized(
            opContext,
            LINEAGE, READ)) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    List<SortCriterion> sortCriterionList = getSortCriteria(sortCriteria, sortCriterion);

    Urn urn = Urn.createFromString(urnStr);
    // Entity READ is independent of View Authorization: when REST API auth is enabled, the source
    // and returned lineage URNs must still be authorized.
    if (!isAPIAuthorizedEntityUrns(opContext, READ, List.of(urn))) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity " + urnStr);
    }
    List<String> entityList = entities == null ? Collections.emptyList() : Arrays.asList(entities);
    log.debug(
        "GET SEARCH RESULTS ACROSS RELATIONSHIPS for source urn {}, direction {}, entities {} with query {}",
        urnStr,
        direction,
        entityList,
        input);
    return RestliUtils.toTask(opContext,
        () -> {
          LineageSearchResult result =
              lineageSearchService.searchAcrossLineage(
                  opContext,
                  urn,
                  LineageDirection.valueOf(direction),
                  entityList,
                  input,
                  maxHops,
                  filter,
                  sortCriterionList,
                  start,
                  count);
          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(LineageSearchEntity::getEntity)
                      .collect(Collectors.toList()));
          result.setEntities(
              new LineageSearchEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getEntity()))
                      .collect(Collectors.toList())));
          return validateLineageSearchResult(opContext, result, entityService);
        },
        "searchAcrossRelationships");
  }

  @Action(name = ACTION_SCROLL_ACROSS_LINEAGE)
  @Nonnull
  @WithSpan
  public Task<LineageScrollResult> scrollAcrossLineage(
      @ActionParam(PARAM_URN) @Nonnull String urnStr,
      @ActionParam(PARAM_DIRECTION) String direction,
      @ActionParam(PARAM_ENTITIES) @Optional @Nullable String[] entities,
      @ActionParam(PARAM_INPUT) @Optional @Nullable String input,
      @ActionParam(PARAM_MAX_HOPS) @Optional @Nullable Integer maxHops,
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_SORT) @Optional @Nullable SortCriterion sortCriterion,
      @ActionParam(PARAM_SORT_CRITERIA) @Optional @Nullable SortCriterion[] sortCriteria,
      @ActionParam(PARAM_SCROLL_ID) @Optional @Nullable String scrollId,
      @ActionParam(PARAM_KEEP_ALIVE) String keepAlive,
      @ActionParam(PARAM_COUNT) @Nullable Integer count,
      @ActionParam(PARAM_START_TIME_MILLIS) @Optional @Nullable Long startTimeMillis,
      @ActionParam(PARAM_END_TIME_MILLIS) @Optional @Nullable Long endTimeMillis,
      @ActionParam(PARAM_SEARCH_FLAGS) @Optional @Nullable SearchFlags searchFlags)
      throws URISyntaxException {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
                    systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(), ACTION_SCROLL_ACROSS_LINEAGE, entities).withUsageOperation(UsageOperation.LINEAGE_QUERY),
                    authorizer, auth, true)
            .withSearchFlags(flags -> (searchFlags != null ? searchFlags : new SearchFlags().setSkipCache(true))
                    .setIncludeRestricted(true))
            .withLineageFlags(flags -> flags.setStartTimeMillis(startTimeMillis, SetMode.REMOVE_IF_NULL)
                    .setEndTimeMillis(endTimeMillis, SetMode.REMOVE_IF_NULL));

    if (!isAPIAuthorized(
            opContext,
            LINEAGE, READ)) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    Urn urn = Urn.createFromString(urnStr);
    if (!isAPIAuthorizedEntityUrns(opContext, READ, List.of(urn))) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity " + urnStr);
    }
    List<String> entityList = entities == null ? Collections.emptyList() : Arrays.asList(entities);
    log.debug(
        "GET SCROLL RESULTS ACROSS RELATIONSHIPS for source urn {}, direction {}, entities {} with query {}",
        urnStr,
        direction,
        entityList,
        input);

    List<SortCriterion> sortCriterionList = getSortCriteria(sortCriteria, sortCriterion);

    return RestliUtils.toTask(opContext,
        () -> {
          LineageScrollResult result =
              lineageSearchService.scrollAcrossLineage(
                  opContext,
                  urn,
                  LineageDirection.valueOf(direction),
                  entityList,
                  input,
                  maxHops,
                  filter,
                  sortCriterionList,
                  scrollId,
                  keepAlive,
                  count);
          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(LineageSearchEntity::getEntity)
                      .collect(Collectors.toList()));
          result.setEntities(
              new LineageSearchEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getEntity()))
                      .collect(Collectors.toList())));
          return validateLineageScrollResult(opContext, result, entityService);
        },
        "scrollAcrossLineage");
  }

  @Action(name = ACTION_LIST)
  @Nonnull
  @WithSpan
  public Task<ListResult> list(
      @ActionParam(PARAM_ENTITY) @Nonnull String entityName,
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_SORT) @Optional @Nullable SortCriterion sortCriterion,
      @ActionParam(PARAM_SORT_CRITERIA) @Optional @Nullable SortCriterion[] sortCriteria,
      @ActionParam(PARAM_START) int start,
      @ActionParam(PARAM_COUNT) @Nullable Integer count) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
                    systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                            ACTION_LIST, entityName).withUsageOperation(UsageOperation.METADATA_READ), authorizer, auth, true)
            .withSearchFlags(flags -> new SearchFlags().setFulltext(false));

    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(
        opContext, List.of(entityName))) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    List<SortCriterion> sortCriterionList = getSortCriteria(sortCriteria, sortCriterion);

    final Filter finalFilter = filter;
    log.debug("GET LIST RESULTS for {} with filter {}", entityName, finalFilter);
    return RestliUtils.toTask(opContext,
        () -> {
            SearchResult result = entitySearchService.filter(opContext, entityName, finalFilter, sortCriterionList, start, count);
          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(SearchEntity::getEntity)
                      .collect(Collectors.toList()));
          result.setEntities(
              new SearchEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getEntity()))
                      .collect(Collectors.toList())));
            return validateListResult(opContext,
                toListResult(result), entityService);
          },
        MetricRegistry.name(this.getClass(), "filter"));
  }

  @Action(name = ACTION_AUTOCOMPLETE)
  @Nonnull
  @WithSpan
  public Task<AutoCompleteResult> autocomplete(
      @ActionParam(PARAM_ENTITY) @Nonnull String entityName,
      @ActionParam(PARAM_QUERY) @Nonnull String query,
      @ActionParam(PARAM_FIELD) @Optional @Nullable String field,
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_LIMIT) @Nullable Integer limit,
      @ActionParam(PARAM_SEARCH_FLAGS) @Optional @Nullable SearchFlags searchFlags) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
                    systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                            ACTION_AUTOCOMPLETE, entityName).withUsageOperation(UsageOperation.SEARCH_QUERY), authorizer, auth, true)
            .withSearchFlags(flags -> searchFlags != null ? searchFlags : flags);

    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(
        opContext, List.of(entityName))) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    return RestliUtils.toTask(opContext,
        () -> {
          AutoCompleteResult result = entitySearchService.autoComplete(opContext, entityName, query, field, filter, limit);
          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(AutoCompleteEntity::getUrn)
                      .collect(Collectors.toList()));
          result.setEntities(
              new AutoCompleteEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getUrn()))
                      .collect(Collectors.toList())));
          return result; },
        MetricRegistry.name(this.getClass(), "autocomplete"));
  }

  @Action(name = ACTION_BROWSE)
  @Nonnull
  @WithSpan
  public Task<BrowseResult> browse(
      @ActionParam(PARAM_ENTITY) @Nonnull String entityName,
      @ActionParam(PARAM_PATH) @Nonnull String path,
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_START) int start,
      @ActionParam(PARAM_LIMIT) @Nullable Integer limit,
      @ActionParam(PARAM_SEARCH_FLAGS) @Optional @Nullable SearchFlags searchFlags) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
                    systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                            ACTION_BROWSE, entityName).withUsageOperation(UsageOperation.SEARCH_QUERY), authorizer, auth, true)
            .withSearchFlags(flags -> searchFlags != null ? searchFlags : flags);

    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(
        opContext, List.of(entityName))) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    log.debug("GET BROWSE RESULTS for {} at path {}", entityName, path);
    return RestliUtils.toTask(opContext,
        () -> {
          BrowseResult result = entitySearchService.browse(opContext, entityName, path, filter, start, limit);
          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(BrowseResultEntity::getUrn)
                      .collect(Collectors.toList()));
          result.setEntities(
              new BrowseResultEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getUrn()))
                      .collect(Collectors.toList())));
          // Known limitation, accepted and documented rather than implemented: result.getGroups()
          // (and its numGroups/numElements) is a path-hierarchy aggregation computed by the search
          // backend over the raw, unfiltered candidate set — unlike the entity list filtered above,
          // there's no per-item authorized subset to slice these bucket counts down to without
          // either backend support for authorization-aware aggregation or reimplementing the
          // bucketing logic here in application code. Out of scope; group counts can include
          // entities the actor can't see in the returned entity list.
          return validateBrowseResult(opContext,
                result,
                  entityService);
            },
        MetricRegistry.name(this.getClass(), "browse"));
  }

  @Action(name = ACTION_GET_BROWSE_PATHS)
  @Nonnull
  @WithSpan
  public Task<StringArray> getBrowsePaths(
      @ActionParam(value = PARAM_URN, typeref = com.linkedin.common.Urn.class) @Nonnull Urn urn) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    ACTION_GET_BROWSE_PATHS, urn.getEntityType()).withUsageOperation(UsageOperation.SEARCH_QUERY), authorizer, auth, true);

    if (!isAPIAuthorizedEntityUrns(
            opContext,
             READ,
            List.of(urn))) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity: " + urn);
    }
    log.debug("GET BROWSE PATHS for {}", urn);

    return RestliUtils.toTask(opContext,
        () -> new StringArray(entitySearchService.getBrowsePaths(opContext, urnToEntityName(urn), urn)),
        MetricRegistry.name(this.getClass(), "getBrowsePaths"));
  }

  private String stringifyRowCount(int size) {
    if (size < ConfigUtils.applyLimit(systemMetadataService.getSystemMetadataServiceConfig(), size)) {
      return String.valueOf(size);
    } else {
      return "at least " + size;
    }
  }

  /*
  Used to delete all data related to a filter criteria based on registryId, runId etc.
  */
  @Action(name = "deleteAll")
  @Nonnull
  @WithSpan
  public Task<RollbackResponse> deleteEntities(
      @ActionParam("registryId") @Optional String registryId,
      @ActionParam("dryRun") @Optional Boolean dryRun) {
    String registryName = null;
    ComparableVersion registryVersion = new ComparableVersion("0.0.0-dev");

    if (registryId != null) {
      try {
        registryName = registryId.split(":")[0];
        registryVersion = new ComparableVersion(registryId.split(":")[1]);
      } catch (Exception e) {
        throw new RestLiServiceException(
            HttpStatus.S_500_INTERNAL_SERVER_ERROR,
            "Failed to parse registry id: " + registryId,
            e);
      }
    }
    String finalRegistryName = registryName;
    ComparableVersion finalRegistryVersion = registryVersion;
    String finalRegistryName1 = registryName;
    ComparableVersion finalRegistryVersion1 = registryVersion;
    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "deleteAll", List.of()).withUsageOperation(UsageOperation.ENTITY_DELETE), authorizer, auth, true);
    return RestliUtils.toTask(opContext,
        () -> {

          RollbackResponse response = new RollbackResponse();
          List<AspectRowSummary> aspectRowsToDelete =
              systemMetadataService.findByRegistry(
                  opContext,
                  finalRegistryName,
                  finalRegistryVersion.toString(),
                  false,
                  0,
                   null);
          log.info("found {} rows to delete...", stringifyRowCount(aspectRowsToDelete.size()));
          response.setAspectsAffected(aspectRowsToDelete.size());
          Set<String> urns =
              aspectRowsToDelete.stream()
                  .collect(Collectors.groupingBy(AspectRowSummary::getUrn))
                  .keySet();
          // Second session is intentional: target URNs are only known after findByRegistry resolves,
          // so entity-level authz runs against the resolved URN set. Uses the captured `auth` local.
          OperationContext authContext = RestliUtils.asSession(
                  systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                          "deleteAll", urns).withUsageOperation(UsageOperation.ENTITY_DELETE), authorizer, auth, true);
          if (!isAPIAuthorizedEntityUrns(
                  authContext,
                  DELETE,
                  urns.stream().map(UrnUtils::getUrn).collect(Collectors.toSet()))) {
            throw new RestLiServiceException(
                HttpStatus.S_403_FORBIDDEN, "User is unauthorized to delete entities.");
          }

          response.setEntitiesAffected(urns.size());
          response.setEntitiesDeleted(
              aspectRowsToDelete.stream().filter(AspectRowSummary::isKeyAspect).count());
          response.setAspectRowSummaries(
              new AspectRowSummaryArray(
                  aspectRowsToDelete.subList(0, Math.min(100, aspectRowsToDelete.size()))));
          if ((dryRun == null) || (!dryRun)) {
            Map<String, String> conditions = new HashMap();
            conditions.put("registryName", finalRegistryName1);
            conditions.put("registryVersion", finalRegistryVersion1.toString());
            entityService.rollbackWithConditions(authContext, aspectRowsToDelete, conditions, false, false);
          }
          return response;
        },
        MetricRegistry.name(this.getClass(), "deleteAll"));
  }

  /**
   * Deletes all data related to an individual urn(entity).
   *
   * @param urnStr - the urn of the entity.
   * @param aspectName - the optional aspect name if only want to delete the aspect (applicable only
   *     for timeseries aspects).
   * @param startTimeMills - the optional start time (applicable only for timeseries aspects).
   * @param endTimeMillis - the optional end time (applicable only for the timeseries aspects).
   * @return - a DeleteEntityResponse object.
   * @throws URISyntaxException
   */
  @Action(name = ACTION_DELETE)
  @Nonnull
  @WithSpan
  public Task<DeleteEntityResponse> deleteEntity(
      @ActionParam(PARAM_URN) @Nonnull String urnStr,
      @ActionParam(PARAM_ASPECT_NAME) @Optional String aspectName,
      @ActionParam(PARAM_START_TIME_MILLIS) @Optional Long startTimeMills,
      @ActionParam(PARAM_END_TIME_MILLIS) @Optional Long endTimeMillis)
      throws URISyntaxException {
    Urn urn = Urn.createFromString(urnStr);

    final Authentication auth = AuthenticationContext.getAuthentication();
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    ACTION_DELETE, urn.getEntityType()).withUsageOperation(UsageOperation.ENTITY_DELETE), authorizer, auth, true);

    // A delete of a retired entity type or aspect is rejected: the system-update cleanup deletes
    // that data. Authorization can't evaluate a type the registry no longer holds, so this comes
    // first. It is safe unauthorized: it touches nothing and reveals nothing beyond the retired names.
    ValidationApiUtils.findRetiredForUrn(opContext.getEntityRegistry(), urn, aspectName)
        .ifPresent(retired -> {
          throw new RestLiServiceException(
              HttpStatus.S_422_UNPROCESSABLE_ENTITY, retired.getDeleteMessage());
        });

    if (!isAPIAuthorizedEntityUrns(
            opContext,
            DELETE,
            List.of(urn))) {
      throw new RestLiServiceException(
              HttpStatus.S_403_FORBIDDEN, "User is unauthorized to delete entity: " + urnStr);
    }

    return RestliUtils.toTask(opContext,
        () -> {
          // Find the timeseries aspects to delete. If aspectName is null, delete all.
          List<String> timeseriesAspectNames =
              EntitySpecUtils.getEntityTimeseriesAspectNames(
                  opContext.getEntityRegistry(), urn.getEntityType());
          if (aspectName != null && !timeseriesAspectNames.contains(aspectName)) {
            throw new UnsupportedOperationException(
                String.format("Not supported for non-timeseries aspect %s.", aspectName));
          }
          List<String> timeseriesAspectsToDelete =
              (aspectName == null) ? timeseriesAspectNames : ImmutableList.of(aspectName);

          if (aspectName == null) {
            // An assertion's run history needs the same privilege as deleting the assertion, so
            // refuse before anything is deleted rather than delete the assertion and keep its runs.
            if (!timeseriesAspectsToDelete.isEmpty()
                && !AssertionAuthorizationUtils.isAuthorizedToDeleteRunHistory(
                    timeseriesDeleteContext(urn), List.of(urn))) {
              throw new RestLiServiceException(
                  HttpStatus.S_403_FORBIDDEN, "User is unauthorized to delete entity " + urn);
            }
            // The timeseries values go with the entity only when the actor may delete them;
            // otherwise the entity is deleted and the request refused, as deleteTimeseriesAspects
            // refuses it.
            final boolean timeseriesAuthorized =
                timeseriesAspectsToDelete.isEmpty() || isTimeseriesDeleteAuthorized(urn);
            final DeleteEntityResponse response =
                hardDeleteService.deleteEntityAndTimeseries(
                    opContext,
                    timeseriesDeleteContext(urn),
                    urn,
                    timeseriesAuthorized ? timeseriesAspectsToDelete : List.of(),
                    startTimeMills,
                    endTimeMillis);
            if (!timeseriesAuthorized) {
              throw new RestLiServiceException(
                  HttpStatus.S_403_FORBIDDEN, "User is unauthorized to delete entity " + urn);
            }
            return response.setUrn(urnStr);
          }
          DeleteEntityResponse response = new DeleteEntityResponse();
          Long numTimeseriesDocsDeleted =
              deleteTimeseriesAspects(
                  urn, startTimeMills, endTimeMillis, timeseriesAspectsToDelete);
          log.info("Total number of timeseries aspect docs deleted: {}", numTimeseriesDocsDeleted);

          response.setUrn(urnStr);
          response.setTimeseriesRows(numTimeseriesDocsDeleted);

          return response;
        },
        MetricRegistry.name(this.getClass(), "delete"));
  }

  /**
   * Deletes the set of timeseries aspect values for the specified aspects that are associated with
   * the given entity urn between startTimeMillis and endTimeMillis.
   *
   * @param urn The entity urn whose timeseries aspect values need to be deleted.
   * @param startTimeMillis The start time in milliseconds from when the aspect values need to be
   *     deleted. If this is null, the deletion starts from the oldest value.
   * @param endTimeMillis The end time in milliseconds up to when the aspect values need to be
   *     deleted. If this is null, the deletion will go till the most recent value.
   * @param aspectsToDelete - The list of aspect names whose values need to be deleted.
   * @return The total number of documents deleted.
   */
  private Long deleteTimeseriesAspects(
      @Nonnull Urn urn,
      @Nullable Long startTimeMillis,
      @Nullable Long endTimeMillis,
      @Nonnull List<String> aspectsToDelete) {
    if (aspectsToDelete.isEmpty()) {
      return 0L;
    }

    final OperationContext opContext = timeseriesDeleteContext(urn);

    if (!isTimeseriesDeleteAuthorized(urn)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to delete entity " + urn);
    }

    return hardDeleteService.deleteTimeseriesAspects(
        opContext, urn, aspectsToDelete, startTimeMillis, endTimeMillis);
  }

  /**
   * Whether the actor may delete the timeseries values of {@code urn}. For an assertion this
   * matches the OpenAPI aspect delete: Delete Entity on the assertion or Edit Assertions on the
   * assets it checks, and in either case Edit Assertions on those assets, as deleting the
   * assertion needs.
   */
  private boolean isTimeseriesDeleteAuthorized(@Nonnull Urn urn) {
    final OperationContext opContext = timeseriesDeleteContext(urn);
    final boolean authorized =
        AssertionAuthorizationUtils.isAssertionEntity(urn)
            ? isAPIAuthorizedEntityUrns(opContext, DELETE, List.of(urn))
            : isAPIAuthorizedUrns(opContext, TIMESERIES, DELETE, List.of(urn));
    return authorized
        && AssertionAuthorizationUtils.isAuthorizedToDeleteRunHistory(opContext, List.of(urn));
  }

  private OperationContext timeseriesDeleteContext(@Nonnull Urn urn) {
    final Authentication auth = AuthenticationContext.getAuthentication();
    return RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "deleteTimeseriesAspects", urn.getEntityType()).withUsageOperation(UsageOperation.ASPECT_DELETE), authorizer, auth, true);
  }

  @Action(name = "deleteReferences")
  @Nonnull
  @WithSpan
  public Task<DeleteReferencesResponse> deleteReferencesTo(
      @ActionParam(PARAM_URN) @Nonnull String urnStr, @ActionParam("dryRun") @Optional Boolean dry)
      throws URISyntaxException {
    boolean dryRun = dry != null ? dry : false;

    Urn urn = Urn.createFromString(urnStr);

    final Authentication auth = AuthenticationContext.getAuthentication();
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "deleteReferences", urn.getEntityType()).withUsageOperation(UsageOperation.ENTITY_DELETE), authorizer, auth, true);

    if (!isAPIAuthorizedEntityUrns(
            opContext,
            DELETE,
            List.of(urn))) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to delete entity " + urnStr);
    }

    return RestliUtils.toTask(opContext,
        () ->
            dryRun
                ? deleteEntityService.deleteReferencesTo(opContext, urn, dryRun)
                : hardDeleteService.deleteReferences(opContext, urn),
        MetricRegistry.name(this.getClass(), "deleteReferences"));
  }

  /*
  Used to enable writes in GMS after data migration is complete
   */
  @Action(name = "setWritable")
  @Nonnull
  @WithSpan
  public Task<Void> setWriteable(
      @ActionParam(PARAM_VALUE) @Optional("true") @Nonnull Boolean value) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "setWriteable").withUsageOperation(UsageOperation.OTHER_OPERATIONS), authorizer, auth, true);

    if (!isAPIOperationsAuthorized(
            opContext,
            PoliciesConfig.SET_WRITEABLE_PRIVILEGE)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to enable and disable write mode.");
    }
    log.debug("setting entity resource to be writable");
    return RestliUtils.toTask(
        () -> {
          entityService.setWritable(value);
          return null;
        });
  }

  @Action(name = "getTotalEntityCount")
  @Nonnull
  @WithSpan
  public Task<Long> getTotalEntityCount(@ActionParam(PARAM_ENTITY) @Nonnull String entityName) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "getTotalEntityCount", entityName).withUsageOperation(UsageOperation.METADATA_READ), authorizer, auth, true);

    if (!isAPIAuthorized(
            opContext,
            COUNTS, READ)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity counts.");
    }

    return RestliUtils.toTask(() -> entitySearchService.docCount(opContext, entityName));
  }

  @Action(name = "batchGetTotalEntityCount")
  @Nonnull
  @WithSpan
  public Task<LongMap> batchGetTotalEntityCount(
      @ActionParam(PARAM_ENTITIES) @Nonnull String[] entityNames) {
    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "batchGetTotalEntityCount", entityNames).withUsageOperation(UsageOperation.METADATA_READ), authorizer, auth, true);

    if (!isAPIAuthorized(
            opContext,
            COUNTS, READ)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity counts.");
    }

    return RestliUtils.toTask(
        () -> new LongMap(searchService.docCountPerEntity(opContext, Arrays.asList(entityNames))));
  }

  @Action(name = ACTION_LIST_URNS)
  @Nonnull
  @WithSpan
  public Task<ListUrnsResult> listUrns(
      @ActionParam(PARAM_ENTITY) @Nonnull String entityName,
      @ActionParam(PARAM_START) int start,
      @ActionParam(PARAM_COUNT) @Nullable Integer count)
      throws URISyntaxException {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    ACTION_LIST_URNS, entityName).withUsageOperation(UsageOperation.METADATA_READ), authorizer, auth, true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(
        opContext, List.of(entityName))) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    log.debug("LIST URNS for {} with start {} and count {}", entityName, start, count);
    return RestliUtils.toTask(opContext, () -> {
      ListUrnsResult result = entityService.listUrns(opContext, entityName, start, count);
      if (!isAPIAuthorizedEntityUrns(
              opContext,
              READ, result.getEntities())) {
        throw new RestLiServiceException(
                HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity counts.");
      }
      return result;
      }, "listUrns");
  }

  @Action(name = ACTION_APPLY_RETENTION)
  @Nonnull
  @WithSpan
  public Task<String> applyRetention(
      @ActionParam(PARAM_START) @Optional @Nullable Integer start,
      @ActionParam(PARAM_COUNT) @Optional @Nullable Integer count,
      @ActionParam("attemptWithVersion") @Optional @Nullable Integer attemptWithVersion,
      @ActionParam(PARAM_ASPECT_NAME) @Optional @Nullable String aspectName,
      @ActionParam(PARAM_URN) @Optional @Nullable String urn) {

    EntitySpec resourceSpec = null;
    if (StringUtils.isNotBlank(urn)) {
      Urn resource = UrnUtils.getUrn(urn);
      resourceSpec = new EntitySpec(resource.getEntityType(), resource.toString());
    }

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    ACTION_APPLY_RETENTION, resourceSpec.getType()).withUsageOperation(UsageOperation.OTHER_OPERATIONS), authorizer, auth, true);

    if (!isAPIOperationsAuthorized(
            opContext,
            PoliciesConfig.APPLY_RETENTION_PRIVILEGE,
            resourceSpec)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to apply retention.");
    }

    return RestliUtils.toTask(opContext,
        () -> entityService.batchApplyRetention(opContext, start, count, attemptWithVersion, aspectName, urn),
        ACTION_APPLY_RETENTION);
  }

  @Action(name = ACTION_FILTER)
  @Nonnull
  @WithSpan
  public Task<SearchResult> filter(
      @ActionParam(PARAM_ENTITY) @Nonnull String entityName,
      @ActionParam(PARAM_FILTER) Filter filter,
      @ActionParam(PARAM_SORT) @Optional @Nullable SortCriterion sortCriterion,
      @ActionParam(PARAM_SORT_CRITERIA) @Optional @Nullable SortCriterion[] sortCriteria,
      @ActionParam(PARAM_START) int start,
      @ActionParam(PARAM_COUNT) @Nullable Integer count) {

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    ACTION_FILTER, entityName).withUsageOperation(UsageOperation.SEARCH_QUERY), authorizer, auth, true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(
        opContext, List.of(entityName))) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to search.");
    }

    List<SortCriterion> sortCriterionList = getSortCriteria(sortCriteria, sortCriterion);
    log.debug("FILTER RESULTS for {} with filter {}", entityName, filter);
    return RestliUtils.toTask(opContext,
        () -> {
          SearchResult result = entitySearchService.filter(opContext.withSearchFlags(flags -> flags.setFulltext(true)),
                  entityName, filter, sortCriterionList, start, count);
          Set<Urn> authorizedUrns =
              authorizedResultUrns(
                  opContext,
                  result.getEntities().stream()
                      .map(SearchEntity::getEntity)
                      .collect(Collectors.toList()));
          result.setEntities(
              new SearchEntityArray(
                  result.getEntities().stream()
                      .filter(e -> authorizedUrns.contains(e.getEntity()))
                      .collect(Collectors.toList())));
            return validateSearchResult(opContext,
                result,
                    entityService);},
        MetricRegistry.name(this.getClass(), "search"));
  }

  @Action(name = ACTION_EXISTS)
  @Nonnull
  @WithSpan
  public Task<Boolean> exists(@ActionParam(PARAM_URN) @Nonnull String urnStr, @ActionParam(PARAM_INCLUDE_SOFT_DELETE) @Nullable @Optional Boolean includeSoftDelete)
      throws URISyntaxException {
    Urn urn = UrnUtils.getUrn(urnStr);

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    ACTION_EXISTS, urn.getEntityType()).withUsageOperation(UsageOperation.METADATA_READ), authorizer, auth, true);
    if (!isAPIAuthorizedEntityUrns(
            opContext,
            EXISTS,
            List.of(urn))) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized check entity existence: " + urnStr);
    }

    log.debug("EXISTS for {}", urnStr);
    final boolean includeRemoved = includeSoftDelete == null || includeSoftDelete;
    return RestliUtils.toTask(opContext,
        () -> entityService.exists(opContext, urn, includeRemoved), MetricRegistry.name(this.getClass(), "exists"));
  }

  @Action(name = ACTION_FILTER_EXISTING_URNS)
  @Nonnull
  @WithSpan
  public Task<String[]> filterExistingUrns(
      @ActionParam(PARAM_REQUEST) @Nonnull FilterExistingUrnsRequest request)
      throws URISyntaxException {
    if (!request.hasUrns() || request.getUrns().isEmpty()) {
      return Task.value(new String[0]);
    }

    final String[] urnStrs = request.getUrns().toArray(new String[0]);
    final Set<Urn> urns = new HashSet<>();
    for (final String urnStr : urnStrs) {
      urns.add(Urn.createFromString(urnStr));
    }

    final Authentication auth = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        RestliUtils.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildRestli(
                    auth.getActor().toUrnStr(),
                    getContext(),
                    ACTION_FILTER_EXISTING_URNS,
                    urnStrs).withUsageOperation(UsageOperation.SEARCH_QUERY),
            authorizer,
            auth,
            true);
    if (!isAPIAuthorizedEntityUrns(opContext, EXISTS, urns)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN,
          "User is unauthorized to check entity existence for "
              + urnStrs.length
              + " urn(s)");
    }

    log.debug("FILTER_EXISTING_URNS for {} urns", urnStrs.length);
    final boolean includeRemoved =
        !request.hasIncludeSoftDelete() || Boolean.TRUE.equals(request.isIncludeSoftDelete());
    return RestliUtils.toTask(
        opContext,
        () ->
            entityService.exists(opContext, urns, includeRemoved).stream()
                .map(Urn::toString)
                .toArray(String[]::new),
        MetricRegistry.name(this.getClass(), "filterExistingUrns"));
  }

  /**
   * True when the caller named entity types but none of them is in the registry. Always false when
   * no named type is tolerated (unknown data isn't, and none is retired), which keeps the search
   * across every type.
   */
  private static boolean onlyUnknownEntityTypes(
      @Nonnull final EntityRegistry registry,
      @Nullable final String[] requested,
      @Nonnull final List<String> known) {
    return namesEntityTypes(requested)
        && known.isEmpty()
        && Arrays.stream(requested)
            .anyMatch(entityType -> handling().toleratesUnknown(registry, entityType, null));
  }

  private static boolean namesEntityTypes(@Nullable final String[] requested) {
    return requested != null && requested.length > 0;
  }

  /**
   * The entity types a cross-entity search or scroll runs over. Types the caller names are kept as
   * they are, so the type gate still denies an unreadable one. With none named, the default (every
   * non-empty type) is narrowed to the types the caller may read: one restricted type must not deny
   * the whole request.
   */
  private List<String> entitiesToSearch(
      @Nonnull final OperationContext opContext,
      @Nullable final String[] entities,
      @Nullable final Integer count) {
    List<String> entityList =
        searchService.getEntitiesToSearch(
            opContext, entities == null ? Collections.emptyList() : Arrays.asList(entities), count);
    if (namesEntityTypes(entities)) {
      return entityList;
    }
    return EntityAuthorizationUtils.filterAPIAuthorizedSearchEntityTypes(opContext, entityList);
  }
}
