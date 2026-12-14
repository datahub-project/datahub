package com.linkedin.metadata.client;

import static com.linkedin.metadata.search.utils.QueryUtils.*;
import static com.linkedin.metadata.search.utils.SearchUtils.*;

import com.datahub.plugins.auth.authorization.Authorizer;
import com.datahub.util.RecordUtils;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import com.google.common.collect.Lists;
import com.linkedin.aspect.GetTimeseriesAspectValuesResponse;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.VersionedUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.entity.Entity;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.entity.client.EntityClientConfig;
import com.linkedin.entity.client.WrittenEntityResponses;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.EnvelopedAspect;
import com.linkedin.metadata.aspect.EnvelopedAspectArray;
import com.linkedin.metadata.aspect.VersionedAspect;
import com.linkedin.metadata.browse.BrowseResult;
import com.linkedin.metadata.browse.BrowseResultV2;
import com.linkedin.metadata.entity.DeleteEntityService;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.PersistedAspects;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.validation.UnknownReferenceAddedException;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.validation.ValidationUtils;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.graph.LineageDirection;
import com.linkedin.metadata.query.AutoCompleteResult;
import com.linkedin.metadata.query.ListResult;
import com.linkedin.metadata.query.ListUrnsResult;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.run.DeleteReferencesResponse;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.LineageScrollResult;
import com.linkedin.metadata.search.LineageSearchResult;
import com.linkedin.metadata.search.LineageSearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.client.CachingEntitySearchService;
import com.linkedin.metadata.service.RollbackService;
import com.linkedin.metadata.service.async.delete.PartialHardDeleteException;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.PlatformEvent;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.parseq.retry.backoff.BackoffPolicy;
import com.linkedin.parseq.retry.backoff.ExponentialBackoff;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.net.URISyntaxException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
public class JavaEntityClient implements EntityClient {
  private static final int DEFAULT_RETRY_INTERVAL = 2;
  private static final int DEFAULT_RETRY_COUNT = 3;

  // Failures that repeat on every attempt. A partial hard delete would delete against the same
  // captured versions, and a validator refusal inside the delete stays refused.
  private static final Set<String> NON_RETRYABLE =
      Set.of(
          "com.linkedin.data.template.RequiredFieldNotPresentException",
          PartialHardDeleteException.class.getCanonicalName(),
          ValidationException.class.getCanonicalName());

  private final Clock _clock = Clock.systemUTC();
  private final EntityService<?> entityService;
  private final DeleteEntityService deleteEntityService;
  private final EntitySearchService entitySearchService;
  private final CachingEntitySearchService cachingEntitySearchService;
  private final SearchService searchService;
  private final LineageSearchService lineageSearchService;
  private final TimeseriesAspectService timeseriesAspectService;
  private final RollbackService rollbackService;
  private final EventProducer eventProducer;
  private final EntityClientConfig entityClientConfig;
  private final MetricUtils metricUtils;
  // Null for the system client and where ReliableHardDeleteFactory is not scanned.
  @Nullable private final HardDeleteService hardDeleteService;

  public JavaEntityClient(
      final EntityService<?> entityService,
      final DeleteEntityService deleteEntityService,
      final EntitySearchService entitySearchService,
      final CachingEntitySearchService cachingEntitySearchService,
      final SearchService searchService,
      final LineageSearchService lineageSearchService,
      final TimeseriesAspectService timeseriesAspectService,
      final RollbackService rollbackService,
      final EventProducer eventProducer,
      final EntityClientConfig entityClientConfig,
      final MetricUtils metricUtils) {
    this(
        entityService,
        deleteEntityService,
        entitySearchService,
        cachingEntitySearchService,
        searchService,
        lineageSearchService,
        timeseriesAspectService,
        rollbackService,
        eventProducer,
        entityClientConfig,
        metricUtils,
        null);
  }

  @Override
  @Nullable
  public EntityResponse getV2(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull final Urn urn,
      @Nullable final Set<String> aspectNames,
      @Nullable Boolean alwaysIncludeKeyAspect)
      throws RemoteInvocationException, URISyntaxException {
    final Set<String> projectedAspects =
        aspectNames == null ? opContext.getEntityAspectNames(entityName) : aspectNames;
    return entityService.getEntityV2(
        opContext,
        entityName,
        urn,
        projectedAspects,
        alwaysIncludeKeyAspect == null || alwaysIncludeKeyAspect);
  }

  @Override
  @Nonnull
  @Deprecated
  public Entity get(@Nonnull OperationContext opContext, @Nonnull final Urn urn) {
    return entityService.getEntity(opContext, urn, ImmutableSet.of(), true);
  }

  @Nonnull
  @Override
  public Map<Urn, EntityResponse> batchGetV2(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull Set<Urn> urns,
      @Nullable Set<String> aspectNames,
      @Nullable Boolean alwaysIncludeKeyAspect)
      throws RemoteInvocationException, URISyntaxException {
    final Set<String> projectedAspects =
        aspectNames == null ? opContext.getEntityAspectNames(entityName) : aspectNames;

    Map<Urn, EntityResponse> responseMap = new HashMap<>();

    Iterators.partition(urns.iterator(), Math.max(1, entityClientConfig.getBatchGetV2Size()))
        .forEachRemaining(
            batch -> {
              try {
                responseMap.putAll(
                    entityService.getEntitiesV2(
                        opContext,
                        entityName,
                        new HashSet<>(batch),
                        projectedAspects,
                        alwaysIncludeKeyAspect == null || alwaysIncludeKeyAspect));
              } catch (URISyntaxException e) {
                throw new RuntimeException(e);
              }
            });

    return responseMap;
  }

  @Override
  @Nonnull
  public Map<Urn, EntityResponse> batchGetVersionedV2(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull final Set<VersionedUrn> versionedUrns,
      @Nullable final Set<String> aspectNames) {
    final Set<String> projectedAspects =
        aspectNames == null ? opContext.getEntityAspectNames(entityName) : aspectNames;

    Map<Urn, EntityResponse> responseMap = new HashMap<>();

    Iterators.partition(
            versionedUrns.iterator(), Math.max(1, entityClientConfig.getBatchGetV2Size()))
        .forEachRemaining(
            batch -> {
              try {
                responseMap.putAll(
                    entityService.getEntitiesVersionedV2(
                        opContext, new HashSet<>(batch), projectedAspects));
              } catch (URISyntaxException e) {
                throw new RuntimeException(e);
              }
            });

    return responseMap;
  }

  @Override
  @Nonnull
  @Deprecated
  public Map<Urn, Entity> batchGet(
      @Nonnull OperationContext opContext, @Nonnull final Set<Urn> urns) {
    return entityService.getEntities(opContext, urns, ImmutableSet.of(), true);
  }

  /**
   * Gets autocomplete results
   *
   * @param entityType the type of entity to autocomplete against
   * @param query search query
   * @param field field of the dataset to autocomplete against
   * @param requestFilters autocomplete filters
   * @param limit max number of autocomplete results
   * @throws RemoteInvocationException when unable to execute request
   */
  @Override
  @Nonnull
  public AutoCompleteResult autoComplete(
      @Nonnull OperationContext opContext,
      @Nonnull String entityType,
      @Nonnull String query,
      @Nullable Filter requestFilters,
      @Nullable Integer limit,
      @Nullable String field)
      throws RemoteInvocationException {
    return ValidationUtils.validateAutoCompleteResult(
        opContext,
        cachingEntitySearchService.autoComplete(
            opContext, entityType, query, field, filterOrDefaultEmptyFilter(requestFilters), limit),
        entityService);
  }

  /**
   * Gets autocomplete results
   *
   * @param entityType the type of entity to autocomplete against
   * @param query search query
   * @param requestFilters autocomplete filters
   * @param limit max number of autocomplete results
   * @throws RemoteInvocationException when unable to execute request
   */
  @Override
  @Nonnull
  public AutoCompleteResult autoComplete(
      @Nonnull OperationContext opContext,
      @Nonnull String entityType,
      @Nonnull String query,
      @Nullable Filter requestFilters,
      @Nullable Integer limit)
      throws RemoteInvocationException {
    return ValidationUtils.validateAutoCompleteResult(
        opContext,
        cachingEntitySearchService.autoComplete(
            opContext, entityType, query, "", filterOrDefaultEmptyFilter(requestFilters), limit),
        entityService);
  }

  /**
   * Gets autocomplete results
   *
   * @param entityType entity type being browse
   * @param path path being browsed
   * @param requestFilters browse filters
   * @param start start offset of first dataset
   * @param limit max number of datasets
   * @throws RemoteInvocationException when unable to execute request
   */
  @Override
  public BrowseResult browse(
      @Nonnull OperationContext opContext,
      @Nonnull String entityType,
      @Nonnull String path,
      @Nullable Map<String, String> requestFilters,
      int start,
      @Nullable Integer limit)
      throws RemoteInvocationException {
    return ValidationUtils.validateBrowseResult(
        opContext,
        cachingEntitySearchService.browse(
            opContext, entityType, path, newFilter(requestFilters), start, limit),
        entityService);
  }

  /**
   * Gets browse V2 snapshot of a given path
   *
   * @param entityName entity being browsed
   * @param path path being browsed
   * @param filter browse filter
   * @param input search query
   * @param start start offset of first group
   * @param count max number of results requested
   */
  @Override
  @Nonnull
  public BrowseResultV2 browseV2(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull String path,
      @Nullable Filter filter,
      @Nonnull String input,
      int start,
      @Nullable Integer count) {
    // TODO: cache browseV2 results
    return entitySearchService.browseV2(opContext, entityName, path, filter, input, start, count);
  }

  /**
   * Gets browse V2 snapshot of a given path
   *
   * @param entityNames entities being browsed
   * @param path path being browsed
   * @param filter browse filter
   * @param input search query
   * @param start start offset of first group
   * @param count max number of results requested
   */
  @Override
  @Nonnull
  public BrowseResultV2 browseV2(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nonnull String path,
      @Nullable Filter filter,
      @Nonnull String input,
      int start,
      @Nullable Integer count) {
    // TODO: cache browseV2 results
    return entitySearchService.browseV2(opContext, entityNames, path, filter, input, start, count);
  }

  @Override
  @SneakyThrows
  @Deprecated
  public void update(@Nonnull OperationContext opContext, @Nonnull final Entity entity)
      throws RemoteInvocationException {
    Objects.requireNonNull(opContext.getSessionAuthentication(), "authentication must not be null");
    AuditStamp auditStamp = new AuditStamp();
    auditStamp.setActor(
        Urn.createFromString(opContext.getSessionAuthentication().getActor().toUrnStr()));
    auditStamp.setTime(Clock.systemUTC().millis());
    entityService.ingestEntity(opContext, entity, auditStamp);
  }

  @Override
  @SneakyThrows
  @Deprecated
  public void updateWithSystemMetadata(
      @Nonnull OperationContext opContext,
      @Nonnull final Entity entity,
      @Nullable final SystemMetadata systemMetadata)
      throws RemoteInvocationException {
    if (systemMetadata == null) {
      update(opContext, entity);
      return;
    }

    AuditStamp auditStamp = new AuditStamp();
    auditStamp.setActor(
        Urn.createFromString(opContext.getSessionAuthentication().getActor().toUrnStr()));
    auditStamp.setTime(Clock.systemUTC().millis());

    entityService.ingestEntity(opContext, entity, auditStamp, systemMetadata);
  }

  @SneakyThrows
  @Deprecated
  public void batchUpdate(@Nonnull OperationContext opContext, @Nonnull final Set<Entity> entities)
      throws RemoteInvocationException {
    AuditStamp auditStamp = new AuditStamp();
    auditStamp.setActor(
        Urn.createFromString(opContext.getSessionAuthentication().getActor().toUrnStr()));
    auditStamp.setTime(Clock.systemUTC().millis());
    entityService.ingestEntities(
        opContext, new ArrayList<>(entities), auditStamp, ImmutableList.of());
  }

  /**
   * Searches for entities matching to a given query and filters
   *
   * @param input search query
   * @param requestFilters search filters
   * @param start start offset for search results
   * @param count max number of search results requested
   * @return a set of search results
   * @throws RemoteInvocationException when unable to execute request
   */
  @WithSpan
  @Override
  public SearchResult search(
      @Nonnull OperationContext opContext,
      @Nonnull String entity,
      @Nonnull String input,
      @Nullable Map<String, String> requestFilters,
      int start,
      @Nullable Integer count)
      throws RemoteInvocationException {

    return ValidationUtils.validateSearchResult(
        opContext,
        entitySearchService.search(
            opContext,
            List.of(entity),
            input,
            newFilter(requestFilters),
            Collections.emptyList(),
            start,
            count),
        entityService);
  }

  /**
   * Deprecated! Use 'filter' or 'search' instead.
   *
   * <p>Filters for entities matching to a given query and filters
   *
   * @param requestFilters search filters
   * @param start start offset for search results
   * @param count max number of search results requested
   * @return a set of list results
   * @throws RemoteInvocationException when unable to execute request
   */
  @Override
  @Deprecated
  public ListResult list(
      @Nonnull OperationContext opContext,
      @Nonnull String entity,
      @Nullable Map<String, String> requestFilters,
      int start,
      @Nullable Integer count)
      throws RemoteInvocationException {
    return ValidationUtils.validateListResult(
        opContext,
        toListResult(
            entitySearchService.filter(
                opContext.withSearchFlags(flags -> flags.setFulltext(false)),
                entity,
                newFilter(requestFilters),
                Collections.emptyList(),
                start,
                count)),
        entityService);
  }

  /**
   * Searches for datasets matching to a given query and filters
   *
   * @param input search query
   * @param filter search filters
   * @param sortCriteria sort criteria
   * @param start start offset for search results
   * @param count max number of search results requested
   * @return Snapshot key
   * @throws RemoteInvocationException when unable to execute request
   */
  @Override
  public SearchResult search(
      @Nonnull OperationContext opContext,
      @Nonnull String entity,
      @Nonnull String input,
      @Nullable Filter filter,
      List<SortCriterion> sortCriteria,
      int start,
      @Nullable Integer count)
      throws RemoteInvocationException {
    return ValidationUtils.validateSearchResult(
        opContext,
        entitySearchService.search(
            opContext, List.of(entity), input, filter, sortCriteria, start, count),
        entityService);
  }

  /**
   * Searches for entities matching to a given query and filters across multiple entity types
   *
   * @param entities entity types to search (if empty, searches all entities)
   * @param input search query
   * @param filter search filters
   * @param start start offset for search results
   * @param count max number of search results requested
   * @param facets list of facets we want aggregations for
   * @param sortCriteria sorting criteria
   * @return Snapshot key
   * @throws RemoteInvocationException when unable to execute request
   */
  @Override
  public SearchResult searchAcrossEntities(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entities,
      @Nonnull String input,
      @Nullable Filter filter,
      int start,
      @Nullable Integer count,
      List<SortCriterion> sortCriteria,
      @Nonnull List<String> facets)
      throws RemoteInvocationException {

    return ValidationUtils.validateSearchResult(
        opContext,
        searchService.searchAcrossEntities(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            entities,
            input,
            filter,
            sortCriteria,
            start,
            count,
            facets),
        entityService);
  }

  @Nonnull
  @Override
  public ScrollResult scrollAcrossEntities(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entities,
      @Nonnull String input,
      @Nullable Filter filter,
      @Nullable String scrollId,
      @Nullable String keepAlive,
      List<SortCriterion> sortCriteria,
      @Nullable Integer count,
      @Nullable List<String> facets)
      throws RemoteInvocationException {

    return ValidationUtils.validateScrollResult(
        opContext,
        searchService.scrollAcrossEntities(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            entities,
            input,
            filter,
            sortCriteria,
            scrollId,
            keepAlive,
            count,
            facets),
        entityService);
  }

  @Override
  public LineageSearchResult searchAcrossLineage(
      @Nonnull OperationContext opContext,
      @Nonnull Urn sourceUrn,
      @Nonnull LineageDirection direction,
      @Nonnull List<String> entities,
      @Nullable String input,
      @Nullable Integer maxHops,
      @Nullable Filter filter,
      List<SortCriterion> sortCriteria,
      int start,
      @Nullable Integer count)
      throws RemoteInvocationException {
    return ValidationUtils.validateLineageSearchResult(
        opContext,
        lineageSearchService.searchAcrossLineage(
            opContext,
            sourceUrn,
            direction,
            entities,
            input,
            maxHops,
            filter,
            sortCriteria,
            start,
            count),
        entityService);
  }

  @Nonnull
  @Override
  public LineageScrollResult scrollAcrossLineage(
      @Nonnull OperationContext opContext,
      @Nonnull Urn sourceUrn,
      @Nonnull LineageDirection direction,
      @Nonnull List<String> entities,
      @Nullable String input,
      @Nullable Integer maxHops,
      @Nullable Filter filter,
      List<SortCriterion> sortCriteria,
      @Nullable String scrollId,
      @Nonnull String keepAlive,
      @Nullable Integer count)
      throws RemoteInvocationException {

    return ValidationUtils.validateLineageScrollResult(
        opContext,
        lineageSearchService.scrollAcrossLineage(
            opContext
                .withSearchFlags(flags -> flags.setFulltext(true).setSkipCache(true))
                .withLineageFlags(flags -> flags),
            sourceUrn,
            direction,
            entities,
            input,
            maxHops,
            filter,
            sortCriteria,
            scrollId,
            keepAlive,
            count),
        entityService);
  }

  /**
   * Gets browse path(s) given dataset urn
   *
   * @param urn urn for the entity
   * @return list of paths given urn
   * @throws RemoteInvocationException when unable to execute request
   */
  @Override
  @Nonnull
  public StringArray getBrowsePaths(@Nonnull OperationContext opContext, @Nonnull Urn urn)
      throws RemoteInvocationException {
    return new StringArray(entitySearchService.getBrowsePaths(opContext, urn.getEntityType(), urn));
  }

  @Override
  public void setWritable(@Nonnull OperationContext opContext, boolean canWrite)
      throws RemoteInvocationException {
    entityService.setWritable(canWrite);
  }

  @Override
  @Nonnull
  public Map<String, Long> batchGetTotalEntityCount(
      @Nonnull OperationContext opContext,
      @Nonnull List<String> entityNames,
      @Nullable Filter filter)
      throws RemoteInvocationException {
    return searchService.docCountPerEntity(opContext, entityNames, filter);
  }

  /** List all urns existing for a particular Entity type. */
  @Override
  public ListUrnsResult listUrns(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityName,
      final int start,
      @Nullable Integer count)
      throws RemoteInvocationException {
    return entityService.listUrns(opContext, entityName, start, count);
  }

  /** Hard delete an entity with a particular urn. */
  @Override
  public void deleteEntity(@Nonnull OperationContext opContext, @Nonnull final Urn urn)
      throws RemoteInvocationException {
    if (hardDeleteService != null) {
      hardDeleteService.deleteEntity(opContext, urn);
      return;
    }
    entityService.deleteUrn(opContext, urn);
  }

  @Override
  public void deleteEntityReferences(@Nonnull OperationContext opContext, @Nonnull Urn urn)
      throws RemoteInvocationException {
    withRetry(
        () -> deleteEntityService.deleteReferencesTo(opContext, urn, false),
        "deleteEntityReferences");
  }

  @Override
  @Nonnull
  public ReferencesCleanup deleteReferencesThenEntity(
      @Nonnull OperationContext opContext, @Nonnull Urn urn) throws RemoteInvocationException {
    if (hardDeleteService == null) {
      return EntityClient.super.deleteReferencesThenEntity(opContext, urn);
    }
    final HardDeleteService.ReferenceCleanup references =
        hardDeleteService.deleteReferencesThenEntity(
            opContext, urn, this::referencesCleanupAsToday);
    if (references == HardDeleteService.HANDED_OFF) {
      return ReferencesCleanup.HANDED_OFF;
    }
    return new ReferencesCleanup() {
      @Override
      public void run() {
        references.run();
      }

      @Override
      @Nonnull
      public Choice choice() {
        return switch (references.choice()) {
          case PENDING -> Choice.PENDING;
          case REFERENCES_THEN_ENTITY -> Choice.REFERENCES_THEN_ENTITY;
          case ENTITY_ONLY -> Choice.ENTITY_ONLY;
          case HANDED_OFF -> Choice.HANDED_OFF;
        };
      }
    };
  }

  /** The reference cleanup run as {@link #deleteEntityReferences} runs it without the service. */
  private DeleteReferencesResponse referencesCleanupAsToday(
      @Nonnull final Supplier<DeleteReferencesResponse> cleanup) {
    return withRetry(cleanup, "deleteEntityReferences");
  }

  @Override
  public SearchResult filter(
      @Nonnull OperationContext opContext,
      @Nonnull String entity,
      @Nonnull Filter filter,
      List<SortCriterion> sortCriteria,
      int start,
      @Nullable Integer count)
      throws RemoteInvocationException {
    return ValidationUtils.validateSearchResult(
        opContext,
        entitySearchService.filter(
            opContext.withSearchFlags(flags -> flags.setFulltext(true)),
            entity,
            filter,
            sortCriteria,
            start,
            count),
        entityService);
  }

  @Override
  public boolean exists(@Nonnull OperationContext opContext, @Nonnull Urn urn)
      throws RemoteInvocationException {
    return entityService.exists(opContext, urn, true);
  }

  @Override
  public boolean exists(
      @Nonnull OperationContext opContext, @Nonnull Urn urn, @Nonnull Boolean includeSoftDelete)
      throws RemoteInvocationException {
    return entityService.exists(opContext, urn, includeSoftDelete);
  }

  @Override
  public Set<Urn> filterExistingUrns(
      @Nonnull OperationContext opContext, @Nonnull Collection<Urn> urns)
      throws RemoteInvocationException {
    return entityService.exists(opContext, urns, true);
  }

  @SneakyThrows
  @Override
  @Deprecated
  public VersionedAspect getAspect(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull String aspect,
      @Nonnull Long version)
      throws RemoteInvocationException {
    return entityService.getVersionedAspect(opContext, Urn.createFromString(urn), aspect, version);
  }

  @SneakyThrows
  @Override
  @Deprecated
  public VersionedAspect getAspectOrNull(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull String aspect,
      @Nonnull Long version)
      throws RemoteInvocationException {
    return entityService.getVersionedAspect(opContext, Urn.createFromString(urn), aspect, version);
  }

  @SneakyThrows
  @Override
  public List<EnvelopedAspect> getTimeseriesAspectValues(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull String entity,
      @Nonnull String aspect,
      @Nullable Long startTimeMillis,
      @Nullable Long endTimeMillis,
      @Nullable Integer limit,
      @Nullable Filter filter,
      @Nullable SortCriterion sort)
      throws RemoteInvocationException {
    GetTimeseriesAspectValuesResponse response = new GetTimeseriesAspectValuesResponse();
    response.setEntityName(entity);
    response.setAspectName(aspect);
    if (startTimeMillis != null) {
      response.setStartTimeMillis(startTimeMillis);
    }
    if (endTimeMillis != null) {
      response.setEndTimeMillis(endTimeMillis);
    }
    if (limit != null) {
      response.setLimit(limit);
    }
    if (filter != null) {
      response.setFilter(filter);
    }
    response.setValues(
        new EnvelopedAspectArray(
            timeseriesAspectService.getAspectValues(
                opContext,
                Urn.createFromString(urn),
                entity,
                aspect,
                startTimeMillis,
                endTimeMillis,
                limit,
                filter,
                sort)));
    return response.getValues();
  }

  private static AuditStamp sessionAuditStamp(@Nonnull OperationContext opContext) {
    String actorUrnStr =
        opContext.getSessionAuthentication().getActor() != null
            ? opContext.getSessionAuthentication().getActor().toUrnStr()
            : Constants.UNKNOWN_ACTOR;
    return AuditStampUtils.createAuditStamp(actorUrnStr);
  }

  /**
   * Implements {@code SystemEntityClient#ingestValidProposals}: one write per {@code
   * batchIngestSize} group, as in {@link #batchIngestProposals}, of the proposals in it that pass
   * proposal validation.
   *
   * <p>When a group write is rejected because one of its proposals adds a reference to an entity
   * type this version doesn't know, that proposal is rejected and the rest of the group is written
   * one proposal at a time (see {@link #ingestOneAtATime}).
   */
  @Nonnull
  public List<Pair<MetadataChangeProposal, Exception>> ingestValidProposals(
      @Nonnull OperationContext opContext, @Nonnull List<MetadataChangeProposal> proposals) {
    final AuditStamp auditStamp = sessionAuditStamp(opContext);
    List<Pair<MetadataChangeProposal, Exception>> rejected = new ArrayList<>();
    for (List<MetadataChangeProposal> group :
        Lists.partition(proposals, Math.max(1, entityClientConfig.getBatchIngestSize()))) {
      AspectsBatchImpl aspectsBatch = buildValid(opContext, group, auditStamp, rejected);
      if (aspectsBatch.getItems().isEmpty()) {
        continue;
      }
      try {
        entityService.ingestProposal(opContext, aspectsBatch, false);
      } catch (UnknownReferenceAddedException e) {
        ingestOneAtATime(
            opContext, restAfterRejection(group, aspectsBatch, e, rejected), auditStamp, rejected);
      }
    }
    return rejected;
  }

  /**
   * The batch of the proposals that pass proposal validation; the others go to {@code rejected}.
   */
  @Nonnull
  private static AspectsBatchImpl buildValid(
      @Nonnull OperationContext opContext,
      @Nonnull List<MetadataChangeProposal> proposals,
      @Nonnull AuditStamp auditStamp,
      @Nonnull List<Pair<MetadataChangeProposal, Exception>> rejected) {
    final AspectsBatchImpl aspectsBatch =
        AspectsBatchImpl.builder()
            .mcpsRecordingRejected(
                proposals,
                auditStamp,
                opContext.getRetrieverContext(),
                opContext.getValidationContext().isAlternateValidation(),
                opContext.isSystemAuth())
            .buildSkippingRejected(opContext);
    rejected.addAll(aspectsBatch.getRejectedProposals());
    return aspectsBatch;
  }

  /**
   * Handles a group write that failed because a proposal adds a reference to an entity type this
   * version doesn't know. That is only thrown when unknown entity types are tolerated, and found
   * while the group is written, after proposal validation. The group's versioned aspects are
   * written in one transaction, so none of them was written: the proposal that adds the reference
   * is rejected, and the proposals left to write are returned.
   *
   * <p>Timeseries aspects were written before that transaction, so they are left out rather than
   * written again.
   */
  @Nonnull
  private static List<MetadataChangeProposal> restAfterRejection(
      @Nonnull List<MetadataChangeProposal> group,
      @Nonnull AspectsBatchImpl attempted,
      @Nonnull UnknownReferenceAddedException rejection,
      @Nonnull List<Pair<MetadataChangeProposal, Exception>> rejected) {
    final List<MetadataChangeProposal> rest = new ArrayList<>(group);
    // By identity, as indexOfAddingProposal matches: proposals with the same content are still
    // separate proposals.
    final Set<MetadataChangeProposal> alreadyRejected =
        Collections.newSetFromMap(new IdentityHashMap<>());
    for (Pair<MetadataChangeProposal, Exception> rejectedProposal :
        attempted.getRejectedProposals()) {
      alreadyRejected.add(rejectedProposal.getFirst());
    }
    rest.removeIf(alreadyRejected::contains);
    attempted.getItems().stream()
        .filter(item -> item.getAspectSpec() != null && item.getAspectSpec().isTimeseries())
        .forEach(item -> rest.removeIf(mcp -> writes(mcp, item.getUrn(), item.getAspectName())));
    final int adding = indexOfAddingProposal(rest, rejection);
    rejected.add(Pair.of(rest.remove(adding), rejection));
    return rest;
  }

  /**
   * The position in {@code remaining} of the proposal the rejection names. The rejection carries
   * the proposal its write was built from, matched by identity: a group can hold several proposals
   * for the same urn and aspect, and only one of them added the reference. When it is none of them,
   * the write was derived from the group (a side effect or a write hook added the reference), so
   * the rejection is rethrown and the group fails as a whole, rather than rejecting a proposal that
   * may be valid.
   */
  private static int indexOfAddingProposal(
      @Nonnull List<MetadataChangeProposal> remaining,
      @Nonnull UnknownReferenceAddedException rejection) {
    for (int i = 0; i < remaining.size(); i++) {
      if (remaining.get(i) == rejection.getProposal()) {
        return i;
      }
    }
    throw rejection;
  }

  /**
   * Writes each proposal in its own transaction, in order, after a group write was rejected for one
   * of its proposals. Writing the rest as a group again would repeat the whole group for each
   * further proposal that adds such a reference; one at a time, each proposal is written at most
   * once more. Each write commits on its own, so a failure, in building the write or in writing it,
   * rejects only its proposal: failing the group would also send the proposals already written to
   * the failure topic. That includes an {@link Error} and a checked exception thrown sneakily; only
   * a failure of the JVM itself ({@link VirtualMachineError}) is rethrown.
   */
  private void ingestOneAtATime(
      @Nonnull OperationContext opContext,
      @Nonnull List<MetadataChangeProposal> proposals,
      @Nonnull AuditStamp auditStamp,
      @Nonnull List<Pair<MetadataChangeProposal, Exception>> rejected) {
    for (MetadataChangeProposal proposal : proposals) {
      try {
        final AspectsBatchImpl single =
            buildValid(opContext, List.of(proposal), auditStamp, rejected);
        if (!single.getItems().isEmpty()) {
          entityService.ingestProposal(opContext, single, false);
        }
      } catch (VirtualMachineError e) {
        throw e;
      } catch (Throwable t) {
        rejected.add(Pair.of(proposal, t instanceof Exception e ? e : new RuntimeException(t)));
      }
    }
  }

  private static boolean writes(
      @Nonnull MetadataChangeProposal mcp, @Nonnull Urn urn, @Nonnull String aspectName) {
    return urn.equals(mcp.getEntityUrn()) && aspectName.equals(mcp.getAspectName());
  }

  @Override
  @Nonnull
  public List<String> batchIngestProposals(
      @Nonnull OperationContext opContext,
      @Nonnull Collection<MetadataChangeProposal> metadataChangeProposals,
      boolean async) {
    List<String> updatedUrns = new ArrayList<>();
    ingestInBatches(
        opContext,
        metadataChangeProposals,
        async,
        (aspectsBatch, results) -> {
          Map<Pair<Urn, String>, List<IngestResult>> resultMap =
              results.stream()
                  .collect(
                      Collectors.groupingBy(
                          result ->
                              Pair.of(
                                  result.getRequest().getUrn(),
                                  result.getRequest().getAspectName())));

          // Preserve ordering
          updatedUrns.addAll(
              aspectsBatch.getItems().stream()
                  .map(
                      requestItem -> {
                        // Urns generated
                        List<Urn> urnsForRequest =
                            resultMap
                                .getOrDefault(
                                    Pair.of(requestItem.getUrn(), requestItem.getAspectName()),
                                    List.of())
                                .stream()
                                .map(IngestResult::getUrn)
                                .filter(Objects::nonNull)
                                .distinct()
                                .collect(Collectors.toList());

                        return urnsForRequest.isEmpty() ? null : urnsForRequest.get(0).toString();
                      })
                  .collect(Collectors.toList()));
        });
    return updatedUrns;
  }

  /**
   * Ingests the proposals in groups of {@code batchIngestSize} and hands the results of each
   * accepted group to {@code onIngested}. A group whose proposals were all rejected is not
   * ingested. When no group was accepted, the rejection is thrown: callers (GraphQL mutations, the
   * MCE consumer) would otherwise report a write that did not happen. When only some proposals are
   * rejected, the others are kept, as each rejection is logged by the batch builder.
   */
  private void ingestInBatches(
      @Nonnull OperationContext opContext,
      @Nonnull Collection<MetadataChangeProposal> metadataChangeProposals,
      boolean async,
      @Nonnull BiConsumer<AspectsBatchImpl, List<IngestResult>> onIngested) {
    final AuditStamp auditStamp = sessionAuditStamp(opContext);

    final List<AspectsBatchImpl> rejectedOnly = new ArrayList<>();
    final AtomicBoolean anyAccepted = new AtomicBoolean(false);
    Iterators.partition(
            metadataChangeProposals.iterator(),
            Math.max(1, entityClientConfig.getBatchIngestSize()))
        .forEachRemaining(
            batch -> {
              AspectsBatchImpl aspectsBatch =
                  AspectsBatchImpl.builder()
                      .mcps(
                          batch,
                          auditStamp,
                          opContext.getRetrieverContext(),
                          opContext.getValidationContext().isAlternateValidation(),
                          opContext.isSystemAuth())
                      .build(opContext);
              if (aspectsBatch.getItems().isEmpty()) {
                rejectedOnly.add(aspectsBatch);
                return;
              }
              anyAccepted.set(true);
              onIngested.accept(
                  aspectsBatch, entityService.ingestProposal(opContext, aspectsBatch, async));
            });
    if (!anyAccepted.get()) {
      for (AspectsBatchImpl rejected : rejectedOnly) {
        rejected.throwIfAllRejected();
      }
    }
  }

  /**
   * Writes the proposals as {@link #batchIngestProposals} does, and reports the aspects each
   * synchronous write committed, as stored. A batch whose proposals were all rejected writes
   * nothing and reports nothing. The call throws only when no batch was accepted, the same way
   * {@link #batchIngestProposals} does.
   */
  @Override
  @Nonnull
  public Map<Urn, EntityResponse> batchIngestProposalsReturningWritten(
      @Nonnull OperationContext opContext,
      @Nonnull Collection<MetadataChangeProposal> metadataChangeProposals) {
    final Map<Urn, EntityResponse> written = new LinkedHashMap<>();
    ingestInBatches(
        opContext,
        metadataChangeProposals,
        false,
        (aspectsBatch, results) ->
            WrittenEntityResponses.merge(
                written, PersistedAspects.fromIngestResults(results).values()));
    return written;
  }

  @SneakyThrows
  @Override
  @Deprecated
  public <T extends RecordTemplate> Optional<T> getVersionedAspect(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull String aspect,
      @Nonnull Long version,
      @Nonnull Class<T> aspectClass)
      throws RemoteInvocationException {
    VersionedAspect entity =
        entityService.getVersionedAspect(opContext, Urn.createFromString(urn), aspect, version);
    if (entity != null && entity.hasAspect()) {
      DataMap rawAspect = ((DataMap) entity.data().get("aspect"));
      if (rawAspect.containsKey(aspectClass.getCanonicalName())) {
        DataMap aspectDataMap = rawAspect.getDataMap(aspectClass.getCanonicalName());
        return Optional.of(RecordUtils.toRecordTemplate(aspectClass, aspectDataMap));
      }
    }
    return Optional.empty();
  }

  @SneakyThrows
  @Deprecated
  public DataMap getRawAspect(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull String aspect,
      @Nonnull Long version)
      throws RemoteInvocationException {
    VersionedAspect entity =
        entityService.getVersionedAspect(opContext, Urn.createFromString(urn), aspect, version);
    if (entity == null) {
      return null;
    }

    if (entity.hasAspect()) {
      return ((DataMap) entity.data().get("aspect"));
    }

    return null;
  }

  @Override
  public void producePlatformEvent(
      @Nonnull OperationContext opContext,
      @Nonnull String name,
      @Nullable String key,
      @Nonnull PlatformEvent event)
      throws Exception {
    eventProducer.producePlatformEvent(opContext, name, key, event);
  }

  @Override
  public void rollbackIngestion(
      @Nonnull OperationContext opContext, @Nonnull String runId, @Nonnull Authorizer authorizer)
      throws Exception {
    rollbackService.rollbackIngestion(opContext, runId, false, true, authorizer);
  }

  protected <T> T withRetry(@Nonnull final Supplier<T> block, @Nullable String counterPrefix) {
    final BackoffPolicy backoffPolicy = new ExponentialBackoff(DEFAULT_RETRY_INTERVAL);
    int attemptCount = 0;

    while (attemptCount < DEFAULT_RETRY_COUNT + 1) {
      try {
        return block.get();
      } catch (Throwable ex) {
        if (metricUtils != null)
          metricUtils.increment(this.getClass(), buildMetricName(ex, counterPrefix), 1);

        final boolean skipRetry =
            NON_RETRYABLE.contains(ex.getClass().getCanonicalName())
                || (ex.getCause() != null
                    && NON_RETRYABLE.contains(ex.getCause().getClass().getCanonicalName()));

        if (attemptCount == DEFAULT_RETRY_COUNT || skipRetry) {
          throw ex;
        } else {
          attemptCount = attemptCount + 1;
          try {
            Thread.sleep(backoffPolicy.nextBackoff(attemptCount, ex) * 1000);
          } catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
        }
      }
    }

    // Should never hit this line.
    throw new IllegalStateException("No JavaEntityClient call executed.");
  }

  private String buildMetricName(Throwable throwable, @Nullable String counterPrefix) {
    StringBuilder builder = new StringBuilder();

    // deleteEntityReferences_failures
    if (counterPrefix != null) {
      builder.append(counterPrefix).append(MetricUtils.DELIMITER);
    }

    return builder
        .append("exception")
        .append(MetricUtils.DELIMITER)
        .append(throwable.getClass().getName())
        .toString();
  }
}
