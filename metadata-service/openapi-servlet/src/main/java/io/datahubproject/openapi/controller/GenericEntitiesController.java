package io.datahubproject.openapi.controller;

import static com.linkedin.metadata.Constants.QUERY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.TIMESTAMP_MILLIS;
import static com.linkedin.metadata.authorization.ApiOperation.DELETE;
import static com.linkedin.metadata.authorization.ApiOperation.EXISTS;
import static com.linkedin.metadata.authorization.ApiOperation.READ;
import static com.linkedin.metadata.authorization.ApiOperation.UPDATE;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.datahub.authentication.Actor;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.SetMode;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.authorization.AssertionAuthorizationUtils;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.authorization.SensitiveAspectAuthUtil;
import com.linkedin.metadata.authorization.TimeseriesAuthUtil;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.UpdateAspectResult;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.validation.RetiredNameException;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.SliceOptions;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SearchUtil;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.timeseries.TimeseriesAspectBase;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.usage.UsageOperation;
import io.datahubproject.openapi.exception.InvalidUrnException;
import io.datahubproject.openapi.exception.RetiredNameNotFoundException;
import io.datahubproject.openapi.exception.UnauthorizedException;
import io.datahubproject.openapi.models.GenericAspect;
import io.datahubproject.openapi.models.GenericEntity;
import io.datahubproject.openapi.models.GenericEntityScrollResult;
import io.datahubproject.openapi.util.RequestInputUtil;
import io.datahubproject.openapi.util.SearchTemplateFlags;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URISyntaxException;
import java.util.*;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpStatus;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.CollectionUtils;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;

public abstract class GenericEntitiesController<
    A extends GenericAspect,
    E extends GenericEntity<A>,
    S extends GenericEntityScrollResult<A, E>> {
  public static final String NOT_FOUND_HEADER = "Not-Found-Reason";
  protected static final SearchFlags DEFAULT_SEARCH_FLAGS =
      new SearchFlags().setFulltext(false).setSkipAggregates(true).setSkipHighlighting(true);

  @Autowired protected EntityRegistry entityRegistry;
  @Autowired protected SearchService searchService;
  @Autowired protected EntityService<?> entityService;
  @Autowired protected TimeseriesAspectService timeseriesAspectService;

  // Optional: absent in applications that do not build the hard delete service.
  @Autowired(required = false)
  @Nullable
  protected HardDeleteService hardDeleteService;

  @Autowired protected AuthorizerChain authorizationChain;
  @Autowired protected ObjectMapper objectMapper;

  @Qualifier("systemOperationContext")
  @Autowired
  protected OperationContext systemOperationContext;

  /**
   * Returns scroll result entities
   *
   * @param searchEntities the entities to contain in the result
   * @param aspectNames the aspect names present
   * @param withSystemMetadata whether to include system metadata in the result
   * @param scrollId the pagination token
   * @param expandEmpty whether to expand an empty aspects list to all aspects
   * @return result containing entities/aspects
   * @throws URISyntaxException parsing error
   */
  protected abstract S buildScrollResult(
      @Nonnull OperationContext opContext,
      SearchEntityArray searchEntities,
      SearchResultMetadata searchResultMetadata,
      Set<String> aspectNames,
      boolean withSystemMetadata,
      @Nullable String scrollId,
      boolean expandEmpty,
      int totalCount,
      boolean includeScrollIdPerEntity)
      throws URISyntaxException;

  protected List<E> buildEntityList(
      @Nonnull OperationContext opContext,
      List<Urn> urns,
      @Nullable Set<String> aspectNames,
      boolean withSystemMetadata,
      boolean expandEmpty)
      throws URISyntaxException {

    LinkedHashMap<Urn, Map<AspectSpec, Long>> aspectSpecMap =
        RequestInputUtil.resolveAspectSpecs(
            entityRegistry,
            urns.stream()
                .map(
                    urn ->
                        Map.entry(
                            urn,
                            Optional.ofNullable(aspectNames).orElse(Set.of()).stream()
                                .map(aspectName -> Map.entry(aspectName, 0L))
                                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))))
                .collect(
                    Collectors.toMap(
                        Map.Entry::getKey,
                        Map.Entry::getValue,
                        (a, b) -> {
                          throw new IllegalStateException("Duplicate key");
                        },
                        LinkedHashMap::new)),
            0L,
            expandEmpty);

    return buildEntityVersionedAspectList(
        opContext, urns, aspectSpecMap, withSystemMetadata, expandEmpty);
  }

  /**
   * Build a list of entities for an API response
   *
   * @param opContext the operation context
   * @param requestedUrns list of urns requested
   * @param fetchUrnAspectVersions the map of urn to aspect name and version to fetch
   * @param withSystemMetadata whether to include system metadata in the response entity
   * @param expandEmpty whether to expand an empty aspects list to all aspects
   * @return entity responses
   * @throws URISyntaxException urn parsing error
   */
  protected abstract List<E> buildEntityVersionedAspectList(
      @Nonnull OperationContext opContext,
      Collection<Urn> requestedUrns,
      LinkedHashMap<Urn, Map<AspectSpec, Long>> fetchUrnAspectVersions,
      boolean withSystemMetadata,
      boolean expandEmpty)
      throws URISyntaxException;

  protected abstract List<E> buildEntityList(
      OperationContext opContext,
      Collection<IngestResult> ingestResults,
      boolean withSystemMetadata);

  protected abstract E buildGenericEntity(
      @Nonnull String aspectName,
      @Nonnull UpdateAspectResult updateAspectResult,
      boolean withSystemMetadata);

  protected abstract E buildGenericEntity(
      @Nonnull String aspectName, @Nonnull IngestResult ingestResult, boolean withSystemMetadata);

  protected abstract AspectsBatch toMCPBatch(
      @Nonnull OperationContext opContext, String entityArrayList, Actor actor)
      throws JsonProcessingException, InvalidUrnException;

  @Tag(name = "Generic Entities", description = "API for interacting with generic entities.")
  @GetMapping(value = "/{entityName}", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Scroll entities")
  public ResponseEntity<S> getEntities(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @RequestParam(value = "aspectNames", defaultValue = "") Set<String> aspects1,
      @RequestParam(value = "aspects", defaultValue = "") Set<String> aspects2,
      @RequestParam(value = "count", defaultValue = "10") Integer count,
      @RequestParam(value = "query", defaultValue = "*") String query,
      @RequestParam(value = "scrollId", required = false) String scrollId,
      @RequestParam(value = "sort", required = false, defaultValue = "urn") @Deprecated
          String sortField,
      @RequestParam(value = "sortCriteria", required = false) List<String> sortFields,
      @RequestParam(value = "sortOrder", required = false, defaultValue = "ASCENDING")
          String sortOrder,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata,
      @RequestParam(value = "skipCache", required = false, defaultValue = "false")
          Boolean skipCache,
      @RequestParam(value = "includeSoftDelete", required = false, defaultValue = "false")
          Boolean includeSoftDelete,
      @RequestParam(value = "sliceId", required = false) Integer sliceId,
      @RequestParam(value = "sliceMax", required = false) Integer sliceMax,
      @Parameter(
              schema = @Schema(nullable = true),
              description =
                  "Point In Time keep alive, accepts a time based string like \"5m\" for five minutes.")
          @RequestParam(value = "pitKeepAlive", required = false, defaultValue = "5m")
          String pitKeepAlive,
      @Parameter(
              schema = @Schema(nullable = true),
              description = "Caller-selected search template URN (urn:li:searchTemplate:<id>).")
          @RequestParam(value = "searchTemplate", required = false)
          String searchTemplate,
      @Parameter(
              schema = @Schema(nullable = true),
              description =
                  "When true, the response includes the templates visited while choosing the result.")
          @RequestParam(value = "includeExplain", required = false)
          Boolean includeExplain)
      throws URISyntaxException {

    notFoundIfRetired(entityName, null, null);
    EntitySpec entitySpec = entityRegistry.getEntitySpec(entityName);
    Authentication authentication = AuthenticationContext.getAuthentication();

    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "getEntities", entityName)
                .withUsageOperation(UsageOperation.SEARCH_QUERY),
            authorizationChain,
            authentication,
            true);

    // Document access can be inherited from each bridge source, which cannot be evaluated at the
    // entity-type level. The result-level check below authorizes every returned document.
    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(
        opContext, List.of(entityName))) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + "  entities.");
    }

    SortOrder finalSortOrder =
        SortOrder.valueOf(Optional.ofNullable(sortOrder).orElse("ASCENDING"));

    List<SortCriterion> sortCriteria;
    if (!CollectionUtils.isEmpty(sortFields)
        && sortFields.stream().anyMatch(StringUtils::isNotBlank)) {
      sortCriteria = new ArrayList<>();
      sortFields.stream()
          .filter(StringUtils::isNotBlank)
          .forEach(field -> sortCriteria.add(SearchUtil.sortBy(field, finalSortOrder)));
    } else if (StringUtils.isNotBlank(sortField)) {
      sortCriteria = Collections.singletonList(SearchUtil.sortBy(sortField, finalSortOrder));
    } else {
      sortCriteria = Collections.singletonList(SearchUtil.sortBy("urn", finalSortOrder));
    }

    ScrollResult result =
        searchService.scrollAcrossEntities(
            opContext
                .withSearchFlags(flags -> DEFAULT_SEARCH_FLAGS)
                .withSearchFlags(
                    flags ->
                        SearchTemplateFlags.apply(
                            flags
                                .setSkipCache(skipCache)
                                .setIncludeSoftDeleted(includeSoftDelete)
                                .setSliceOptions(
                                    sliceId != null && sliceMax != null
                                        ? new SliceOptions().setId(sliceId).setMax(sliceMax)
                                        : null,
                                    SetMode.IGNORE_NULL),
                            searchTemplate,
                            includeExplain)),
            List.of(entitySpec.getName()),
            query,
            null,
            sortCriteria,
            scrollId,
            pitKeepAlive != null && pitKeepAlive.isEmpty() ? null : pitKeepAlive,
            count);

    SearchEntityArray authorizedEntities;
    if (QUERY_ENTITY_NAME.equals(entityName)) {
      // Query visibility varies per entity (subject-dataset scoped), unlike the uniform,
      // type-level checks other entity types get below — so a mixed page must keep the queries
      // the actor IS authorized to see rather than rejecting the whole page over the ones they
      // aren't.
      Set<Urn> queryUrns =
          result.getEntities().stream().map(SearchEntity::getEntity).collect(Collectors.toSet());
      Set<Urn> viewableQueryUrns =
          EntityAuthorizationUtils.filterAPIAuthorizedQueryUrns(opContext, queryUrns);
      authorizedEntities =
          new SearchEntityArray(
              result.getEntities().stream()
                  .filter(e -> viewableQueryUrns.contains(e.getEntity()))
                  .collect(Collectors.toList()));
    } else {
      if (!EntityAuthorizationUtils.isAPIAuthorizedResult(opContext, result)) {
        throw new UnauthorizedException(
            authentication.getActor().toUrnStr() + " is unauthorized to " + READ + " entities.");
      }
      authorizedEntities = result.getEntities();
    }

    Set<String> mergedAspects =
        ImmutableSet.<String>builder().addAll(aspects1).addAll(aspects2).build();

    // Known limitation: totalCount is result.getNumEntities(), the search backend's raw,
    // unfiltered candidate count. For QUERY_ENTITY_NAME, authorizedEntities can be a strict subset
    // of result.getEntities() (denied queries dropped from this page), so a mixed page is
    // reported with a total that includes queries the actor can't see, and the page itself can
    // come back with fewer than `count` entities without that being reflected in the total.
    // Recomputing an exact, authorized-only total would require scrolling to exhaustion (the
    // pattern ListQueriesResolver uses for GraphQL) rather than a single page fetch; out of scope
    // here — accepted and documented rather than implemented.
    return ResponseEntity.ok(
        buildScrollResult(
            opContext,
            authorizedEntities,
            routeChainOnly(result),
            mergedAspects,
            withSystemMetadata,
            result.getScrollId(),
            true,
            result.getNumEntities(),
            false));
  }

  /**
   * The per-entity scroll has never returned facets, so only the route chain travels with the
   * result. Aggregations stay on the cross-entity scroll, which takes a {@code skipAggregates}
   * parameter.
   */
  @Nullable
  private static SearchResultMetadata routeChainOnly(@Nonnull ScrollResult result) {
    if (!result.hasMetadata() || result.getMetadata() == null) {
      return null;
    }
    SearchResultMetadata metadata = result.getMetadata();
    if (!metadata.hasRouteChain() || metadata.getRouteChain() == null) {
      return null;
    }
    return new SearchResultMetadata().setRouteChain(metadata.getRouteChain());
  }

  @Tag(name = "Generic Entities")
  @GetMapping(
      value = "/{entityName}/{entityUrn:urn:li:.+}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  public ResponseEntity<E> getEntity(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @PathVariable("entityUrn") String entityUrn,
      @RequestParam(value = "aspectNames", defaultValue = "") Set<String> aspects1,
      @RequestParam(value = "aspects", defaultValue = "") Set<String> aspects2,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata)
      throws URISyntaxException {

    Urn urn = validatedUrn(entityUrn);
    notFoundIfRetired(entityName, urn, null);
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "getEntity", entityName)
                .withUsageOperation(UsageOperation.METADATA_READ),
            authorizationChain,
            authentication,
            true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, READ, List.of(urn))) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + " entities.");
    }

    return buildEntityList(
            opContext,
            List.of(urn),
            ImmutableSet.<String>builder().addAll(aspects1).addAll(aspects2).build(),
            withSystemMetadata,
            true)
        .stream()
        .findFirst()
        .map(ResponseEntity::ok)
        .orElse(ResponseEntity.notFound().header(NOT_FOUND_HEADER, "ENTITY").build());
  }

  @Tag(name = "Generic Entities")
  @RequestMapping(
      value = "/{entityName}/{entityUrn:urn:li:.+}",
      method = {RequestMethod.HEAD})
  @Operation(summary = "Entity exists")
  public ResponseEntity<Object> headEntity(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @PathVariable("entityUrn") String entityUrn,
      @PathVariable(value = "includeSoftDelete", required = false) Boolean includeSoftDelete)
      throws InvalidUrnException {

    Urn urn = validatedUrn(entityUrn);
    notFoundIfRetired(entityName, urn, null);
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "headEntity", entityName)
                .withUsageOperation(UsageOperation.METADATA_READ),
            authorizationChain,
            authentication,
            true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, EXISTS, List.of(urn))) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + EXISTS + " entities.");
    }

    return exists(opContext, urn, null, includeSoftDelete)
        ? ResponseEntity.noContent().build()
        : ResponseEntity.notFound().build();
  }

  @Tag(name = "Generic Aspects", description = "API for generic aspects.")
  @GetMapping(
      value = "/{entityName}/{entityUrn:urn:li:.+}/{aspectName}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Get an entity's generic aspect.")
  public ResponseEntity<A> getAspect(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @PathVariable("entityUrn") String entityUrn,
      @PathVariable("aspectName") String aspectName,
      @RequestParam(value = "version", required = false, defaultValue = "0") Long version,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata)
      throws URISyntaxException {

    Urn urn = validatedUrn(entityUrn);
    notFoundIfRetired(entityName, urn, aspectName);
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "getAspect", entityName)
                .withUsageOperation(UsageOperation.METADATA_READ),
            authorizationChain,
            authentication,
            true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, READ, List.of(urn))) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + " entities.");
    }
    denyUnauthorizedTimeseriesAspect(opContext, authentication, urn, entityName, aspectName);
    denyUnauthorizedSensitiveAspect(opContext, authentication, urn, aspectName);

    final List<E> resultList;
    if (version == 0) {
      resultList =
          buildEntityList(opContext, List.of(urn), Set.of(aspectName), withSystemMetadata, true);
    } else {
      resultList =
          buildEntityVersionedAspectList(
              opContext,
              List.of(urn),
              RequestInputUtil.resolveAspectSpecs(
                  entityRegistry,
                  new LinkedHashMap<>(Map.of(urn, Map.of(aspectName, version))),
                  0L,
                  true),
              withSystemMetadata,
              true);
    }

    return resultList.stream()
        .findFirst()
        .flatMap(
            e ->
                e.getAspects().entrySet().stream()
                    .filter(entry -> entry.getKey().equalsIgnoreCase(aspectName))
                    .map(Map.Entry::getValue)
                    .findFirst())
        .map(ResponseEntity::ok)
        .orElse(ResponseEntity.notFound().header(NOT_FOUND_HEADER, "ENTITY").build());
  }

  @Tag(name = "Generic Aspects")
  @RequestMapping(
      value = "/{entityName}/{entityUrn:urn:li:.+}/{aspectName}",
      method = {RequestMethod.HEAD})
  @Operation(summary = "Whether an entity aspect exists.")
  public ResponseEntity<Object> headAspect(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @PathVariable("entityUrn") String entityUrn,
      @PathVariable("aspectName") String aspectName,
      @PathVariable(value = "includeSoftDelete", required = false) Boolean includeSoftDelete)
      throws InvalidUrnException {

    Urn urn = validatedUrn(entityUrn);
    notFoundIfRetired(entityName, urn, aspectName);
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "headAspect", entityName)
                .withUsageOperation(UsageOperation.METADATA_READ),
            authorizationChain,
            authentication,
            true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, EXISTS, List.of(urn))) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + EXISTS + " entities.");
    }
    denyUnauthorizedTimeseriesAspect(opContext, authentication, urn, entityName, aspectName);
    denyUnauthorizedSensitiveAspect(opContext, authentication, urn, aspectName);

    return lookupAspectSpec(urn, aspectName)
        .filter(aspectSpec -> exists(opContext, urn, aspectSpec.getName(), includeSoftDelete))
        .map(aspectSpec -> ResponseEntity.noContent().build())
        .orElse(ResponseEntity.notFound().build());
  }

  @Tag(name = "Generic Entities")
  @DeleteMapping(value = "/{entityName}/{entityUrn:urn:li:.+}")
  @Operation(summary = "Delete an entity")
  public void deleteEntity(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @PathVariable("entityUrn") String entityUrn,
      @RequestParam(value = "aspects", required = false, defaultValue = "") Set<String> aspects,
      @RequestParam(value = "clear", required = false, defaultValue = "false") boolean clear)
      throws InvalidUrnException {

    Urn urn = validatedUrn(entityUrn);
    rejectRetiredDelete(entityName, urn, null);
    // Clear deletes every registered aspect below, whatever the request names.
    if (!clear && aspects != null) {
      aspects.forEach(aspectName -> rejectRetiredDelete(entityName, urn, aspectName));
    }
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "deleteEntity", entityName)
                .withUsageOperation(UsageOperation.ENTITY_DELETE),
            authorizationChain,
            authentication,
            true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, DELETE, List.of(urn))) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + DELETE + " entities.");
    }

    EntitySpec entitySpec = entityRegistry.getEntitySpec(urn.getEntityType());

    if (clear) {
      // remove all aspects, preserve entity by retaining key aspect
      aspects =
          entitySpec.getAspectSpecs().stream()
              .map(AspectSpec::getName)
              .filter(name -> !name.equals(entitySpec.getKeyAspectName()))
              .collect(Collectors.toSet());
    }

    if (aspects == null || aspects.isEmpty() || aspects.contains(entitySpec.getKeyAspectName())) {
      if (hardDeleteService != null) {
        hardDeleteService.deleteEntity(opContext, urn);
      } else {
        entityService.deleteUrn(opContext, urn);
      }
    } else if (handling().toleratesUnknownEntityAspect()) {
      // Resolve every name first, so a request naming an unknown aspect deletes nothing.
      final List<String> aspectNames =
          aspects.stream()
              .map(
                  aspectName ->
                      RequestInputUtil.requireAspectSpec(entitySpec, aspectName).getName())
              .collect(Collectors.toList());
      aspectNames.forEach(
          aspectName ->
              entityService.deleteAspect(opContext, entityUrn, aspectName, Map.of(), true));
    } else {
      aspects.stream()
          .map(aspectName -> lookupAspectSpec(urn, aspectName).get().getName())
          .forEach(
              aspectName ->
                  entityService.deleteAspect(opContext, entityUrn, aspectName, Map.of(), true));
    }
  }

  @Tag(name = "Generic Entities")
  @PostMapping(value = "/{entityName}", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Create a batch of entities.")
  public ResponseEntity<List<E>> createEntity(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @RequestParam(value = "async", required = false, defaultValue = "true") Boolean async,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata,
      @RequestBody @Nonnull String jsonEntityList)
      throws InvalidUrnException, JsonProcessingException {

    rejectIfRetired(entityName, null, null);
    Authentication authentication = AuthenticationContext.getAuthentication();
    long usageQuantity = RequestContext.resolveIngestUsageQuantity(jsonEntityList, objectMapper);
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "createEntity", entityName)
                .withUsageOperation(UsageOperation.METADATA_INGEST)
                .withUsageQuantity(usageQuantity)
                .withMaterializedInputUtf8Bytes(jsonEntityList),
            authorizationChain,
            authentication,
            true);

    // Per-URN auth after toMCPBatch (existence-aware + proposed domains). Do not gate on
    // type-level CREATE: EntitySpec(type, "") has no DOMAIN field, so domain-scoped create
    // policies cannot match a type-only check.
    AspectsBatch batch = toMCPBatch(opContext, jsonEntityList, authentication.getActor());
    assertBatchItemsAuthorized(opContext, authentication, batch.getItems());
    List<IngestResult> results = entityService.ingestProposal(opContext, batch, async);

    if (!async) {
      return ResponseEntity.ok(buildEntityList(opContext, results, withSystemMetadata));
    } else {
      return ResponseEntity.accepted()
          .body(buildEntityList(opContext, results, withSystemMetadata));
    }
  }

  @Tag(name = "Generic Aspects")
  @DeleteMapping(value = "/{entityName}/{entityUrn:urn:li:.+}/{aspectName}")
  @Operation(summary = "Delete an entity aspect.")
  public void deleteAspect(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @PathVariable("entityUrn") String entityUrn,
      @PathVariable("aspectName") String aspectName)
      throws InvalidUrnException {

    Urn urn = validatedUrn(entityUrn);
    rejectRetiredDelete(entityName, urn, aspectName);
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "deleteAspect", entityName)
                .withUsageOperation(UsageOperation.ASPECT_DELETE),
            authorizationChain,
            authentication,
            true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, DELETE, List.of(urn))) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + DELETE + " entities.");
    }

    final AspectSpec aspectSpec;
    if (handling().toleratesUnknown(entityRegistry, urn.getEntityType(), aspectName)) {
      // An unknown aspect (e.g. one written by a newer version before a rollback) fails loudly:
      // silently returning 200 would leave the row in place while telling the caller it is gone.
      aspectSpec =
          RequestInputUtil.requireAspectSpec(
              entityRegistry.getEntitySpec(urn.getEntityType()), aspectName);
    } else {
      final Optional<AspectSpec> maybeAspectSpec = lookupAspectSpec(urn, aspectName);
      if (maybeAspectSpec.isEmpty()) {
        return;
      }
      aspectSpec = maybeAspectSpec.get();
    }
    if (aspectSpec.isTimeseries()) {
      // Run history is deleted without an aspect write the assertion validator sees.
      if (!AssertionAuthorizationUtils.isAuthorizedToDeleteRunHistory(opContext, List.of(urn))) {
        throw new UnauthorizedException(
            authentication.getActor().toUrnStr()
                + " is unauthorized to delete the run history of "
                + urn);
      }
      Map<Urn, Map<String, com.linkedin.metadata.aspect.EnvelopedAspect>> latestMap =
          timeseriesAspectService.getLatestTimeseriesAspectValues(
              opContext, Set.of(urn), Set.of(aspectSpec.getName()), null);
      com.linkedin.metadata.aspect.EnvelopedAspect latestAspect =
          latestMap.getOrDefault(urn, Map.of()).get(aspectSpec.getName());
      if (latestAspect != null) {
        Long latestTs =
            new TimeseriesAspectBase(toRecordTemplate(aspectSpec, latestAspect).data())
                .getTimestampMillis();
        timeseriesAspectService.deleteAspectValues(
            opContext,
            urn.getEntityType(),
            aspectSpec.getName(),
            QueryUtils.newFilter(
                CriterionUtils.buildCriterion(
                    TIMESTAMP_MILLIS, Condition.EQUAL, String.valueOf(latestTs))));
      }
    } else {
      entityService.deleteAspect(opContext, entityUrn, aspectSpec.getName(), Map.of(), true);
    }
  }

  @Tag(name = "Generic Aspects")
  @PostMapping(
      value = "/{entityName}/{entityUrn:urn:li:.+}/{aspectName}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Create an entity aspect.")
  public ResponseEntity<E> createAspect(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @PathVariable("entityUrn") String entityUrn,
      @PathVariable("aspectName") String aspectName,
      @RequestParam(value = "async", required = false, defaultValue = "false") Boolean async,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata,
      @RequestParam(value = "createIfEntityNotExists", required = false, defaultValue = "false")
          Boolean createIfEntityNotExists,
      @RequestParam(value = "createIfNotExists", required = false, defaultValue = "true")
          Boolean createIfNotExists,
      @RequestBody @Nonnull String jsonAspect)
      throws URISyntaxException, JsonProcessingException {

    Urn urn = validatedUrn(entityUrn);
    rejectIfRetired(entityName, urn, aspectName);
    EntitySpec entitySpec = entityRegistry.getEntitySpec(entityName);
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "createAspect", entityName)
                .withUsageOperation(UsageOperation.METADATA_INGEST)
                .withMaterializedInputUtf8Bytes(jsonAspect),
            authorizationChain,
            authentication,
            true);

    AspectSpec aspectSpec =
        handling().toleratesUnknown(entityRegistry, urn.getEntityType(), aspectName)
            ? RequestInputUtil.requireAspectSpec(entitySpec, aspectName)
            : RequestInputUtil.lookupAspectSpec(entitySpec, aspectName).get();
    ChangeMCP upsert =
        toUpsertItem(
            opContext.getRetrieverContext().getAspectRetriever(),
            urn,
            aspectSpec,
            createIfEntityNotExists,
            createIfNotExists,
            jsonAspect,
            authentication.getActor());

    assertBatchItemsAuthorized(opContext, authentication, List.of(upsert));

    List<IngestResult> results =
        entityService.ingestProposal(
            opContext,
            AspectsBatchImpl.builder()
                .retrieverContext(opContext.getRetrieverContext())
                .items(List.of(upsert))
                .build(opContext),
            async);

    if (!async) {
      return results.stream()
          .filter(item -> aspectSpec.getName().equals(item.getRequest().getAspectName()))
          .findFirst()
          .map(
              result ->
                  ResponseEntity.ok(
                      buildGenericEntity(
                          aspectSpec.getName(), result.getResult(), withSystemMetadata)))
          .orElseGet(() -> ResponseEntity.noContent().build());
    } else {
      return results.stream()
          .filter(item -> aspectSpec.getName().equals(item.getRequest().getAspectName()))
          .map(
              result ->
                  ResponseEntity.accepted()
                      .body(buildGenericEntity(aspectSpec.getName(), result, withSystemMetadata)))
          .findFirst()
          .orElse(ResponseEntity.accepted().build());
    }
  }

  @Tag(name = "Generic Aspects")
  @PatchMapping(
      value = "/{entityName}/{entityUrn:urn:li:.+}/{aspectName}",
      consumes = {"application/json-patch+json", MediaType.APPLICATION_JSON_VALUE},
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Patch an entity aspect. (Experimental)")
  public ResponseEntity<E> patchAspect(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @PathVariable("entityUrn") String entityUrn,
      @PathVariable("aspectName") String aspectName,
      @RequestParam(value = "async", required = false, defaultValue = "false") Boolean async,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata,
      @RequestBody @Nonnull GenericJsonPatch patch)
      throws InvalidUrnException {

    Urn urn = validatedUrn(entityUrn);
    rejectIfRetired(entityName, urn, aspectName);
    EntitySpec entitySpec = entityRegistry.getEntitySpec(entityName);
    Authentication authentication = AuthenticationContext.getAuthentication();
    Actor actor = authentication.getActor();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(actor.toUrnStr(), request, "patchAspect", entityName)
                .withUsageOperation(UsageOperation.METADATA_INGEST),
            authorizationChain,
            authentication,
            true);

    AspectSpec aspectSpec =
        handling().toleratesUnknown(entityRegistry, urn.getEntityType(), aspectName)
            ? RequestInputUtil.requireAspectSpec(entitySpec, aspectName)
            : RequestInputUtil.lookupAspectSpec(entitySpec, aspectName).get();

    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityUrn(urn)
            .setEntityType(urn.getEntityType())
            .setAspectName(aspectSpec.getName())
            .setChangeType(ChangeType.PATCH)
            .setAspect(GenericRecordUtils.serializePatch(patch, objectMapper));

    List<Pair<MetadataChangeProposal, Integer>> denied =
        EntityAuthorizationUtils.isAPIAuthorizedIngest(opContext, entityRegistry, List.of(mcp))
            .stream()
            .filter(p -> p.getSecond() != HttpStatus.SC_OK)
            .collect(Collectors.toList());
    if (!denied.isEmpty()) {
      throw new UnauthorizedException(
          actor.toUrnStr() + " is unauthorized to " + UPDATE + " entities.");
    }

    IngestResult result =
        entityService.ingestProposal(
            opContext, mcp, AuditStampUtils.createAuditStamp(actor.toUrnStr()), async);

    if (result != null) {
      return ResponseEntity.ok(
          buildGenericEntity(aspectSpec.getName(), result, withSystemMetadata));
    } else {
      return ResponseEntity.notFound().header(NOT_FOUND_HEADER, "ENTITY").build();
    }
  }

  protected Boolean exists(
      @Nonnull OperationContext opContext,
      Urn urn,
      @Nullable String aspect,
      @Nullable Boolean includeSoftDelete) {
    return aspect == null
        ? entityService.exists(
            opContext, urn, includeSoftDelete != null ? includeSoftDelete : false)
        : entityService.exists(
            opContext, urn, aspect, includeSoftDelete != null ? includeSoftDelete : false);
  }

  protected static <T> LinkedHashMap<Urn, Map<String, T>> aspectSpecsToAspectNames(
      LinkedHashMap<Urn, Map<AspectSpec, T>> urnAspectSpecsMap, boolean timeseries) {
    return urnAspectSpecsMap.entrySet().stream()
        .map(
            e ->
                Map.entry(
                    e.getKey(),
                    e.getValue().entrySet().stream()
                        .filter(a -> timeseries == a.getKey().isTimeseries())
                        .map(a -> Map.entry(a.getKey().getName(), a.getValue()))
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))))
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                Map.Entry::getValue,
                (a, b) -> {
                  throw new IllegalStateException("Duplicate key");
                },
                LinkedHashMap::new));
  }

  protected Map<String, Pair<RecordTemplate, SystemMetadata>> toAspectMap(
      Urn urn, List<EnvelopedAspect> aspects, boolean withSystemMetadata) {
    return aspects.stream()
        .map(
            a ->
                Map.entry(
                    a.getName(),
                    Pair.of(
                        toRecordTemplate(lookupAspectSpec(urn, a.getName()).get(), a),
                        withSystemMetadata ? a.getSystemMetadata() : null)))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  /**
   * The retired name a request names, if any: the path's entity type, or the urn's, or an aspect
   * retired from either, or a retired entity type the urn's key holds. Checked before
   * authorization, which can't evaluate a type the registry no longer holds.
   */
  @Nonnull
  protected Optional<RetiredNameException> findRetired(
      @Nonnull final String entityName,
      @Nullable final Urn urn,
      @Nullable final String aspectName) {
    return ValidationApiUtils.findRetired(entityRegistry, entityName, aspectName)
        .or(
            () ->
                urn == null
                    ? Optional.empty()
                    : ValidationApiUtils.findRetiredForUrn(entityRegistry, urn, aspectName));
  }

  /** A read of a retired entity type or aspect is answered 404, saying it was retired. */
  protected void notFoundIfRetired(
      @Nonnull final String entityName,
      @Nullable final Urn urn,
      @Nullable final String aspectName) {
    final Optional<RetiredNameException> retired = findRetired(entityName, urn, aspectName);
    if (retired.isPresent()) {
      throw new RetiredNameNotFoundException(retired.get().getMessage());
    }
  }

  /** A write of a retired entity type or aspect is rejected with a 400, saying it was retired. */
  protected void rejectIfRetired(
      @Nonnull final String entityName,
      @Nullable final Urn urn,
      @Nullable final String aspectName) {
    final Optional<RetiredNameException> retired = findRetired(entityName, urn, aspectName);
    if (retired.isPresent()) {
      throw retired.get();
    }
  }

  /**
   * A delete of a retired entity type or aspect is rejected with a 400: the system-update cleanup
   * deletes that data, and the message names the setting that deletes it sooner. It comes before
   * authorization, which can't evaluate a type the registry no longer holds; it touches nothing and
   * reveals nothing beyond the registry's own retired names.
   */
  protected void rejectRetiredDelete(
      @Nonnull final String entityName, @Nonnull final Urn urn, @Nullable final String aspectName) {
    final Optional<RetiredNameException> retired = findRetired(entityName, urn, aspectName);
    if (retired.isPresent()) {
      throw new ValidationException(retired.get().getDeleteMessage());
    }
  }

  protected Optional<AspectSpec> lookupAspectSpec(Urn urn, String aspectName) {
    return RequestInputUtil.lookupAspectSpec(
        entityRegistry.getEntitySpec(urn.getEntityType()), aspectName);
  }

  protected boolean isTimeseriesAspect(@Nonnull Urn urn, @Nonnull String aspectName) {
    return lookupAspectSpec(urn, aspectName).map(AspectSpec::isTimeseries).orElse(false);
  }

  protected void denyUnauthorizedTimeseriesAspect(
      @Nonnull OperationContext opContext,
      @Nonnull Authentication authentication,
      @Nonnull Urn urn,
      @Nonnull String entityName,
      @Nonnull String aspectName) {
    if (isTimeseriesAspect(urn, aspectName)
        && !TimeseriesAuthUtil.canViewAspect(opContext, urn, entityName, aspectName)) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr()
              + " is unauthorized to "
              + READ
              + " timeseries aspect "
              + aspectName);
    }
  }

  protected void denyUnauthorizedSensitiveAspect(
      @Nonnull OperationContext opContext,
      @Nonnull Authentication authentication,
      @Nonnull Urn urn,
      @Nonnull String aspectName) {
    String canonicalName =
        lookupAspectSpec(urn, aspectName).map(AspectSpec::getName).orElse(aspectName);
    if (!SensitiveAspectAuthUtil.canReadAspect(opContext, urn, canonicalName)) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr()
              + " is unauthorized to "
              + READ
              + " aspect "
              + canonicalName);
    }
  }

  protected RecordTemplate toRecordTemplate(
      AspectSpec aspectSpec, EnvelopedAspect envelopedAspect) {
    return RecordUtils.toRecordTemplate(
        aspectSpec.getDataTemplateClass(), envelopedAspect.getValue().data());
  }

  protected RecordTemplate toRecordTemplate(
      AspectSpec aspectSpec, com.linkedin.metadata.aspect.EnvelopedAspect envelopedAspect) {
    return GenericRecordUtils.deserializeAspect(
        envelopedAspect.getAspect().getValue(),
        envelopedAspect.getAspect().getContentType(),
        aspectSpec);
  }

  protected abstract ChangeMCP toUpsertItem(
      @Nonnull AspectRetriever aspectRetriever,
      Urn entityUrn,
      AspectSpec aspectSpec,
      Boolean createIfEntityNotExists,
      Boolean createIfNotExists,
      String jsonAspect,
      Actor actor)
      throws URISyntaxException, JsonProcessingException;

  protected static Urn validatedUrn(String urn) throws InvalidUrnException {
    try {
      return Urn.createFromString(urn);
    } catch (URISyntaxException e) {
      throw new InvalidUrnException(urn, "Invalid urn!");
    }
  }

  protected static void assertBatchItemsAuthorized(
      @Nonnull OperationContext opContext,
      @Nonnull Authentication authentication,
      @Nonnull Collection<? extends BatchItem> items) {
    List<Pair<BatchItem, Integer>> denied =
        EntityAuthorizationUtils.isAPIAuthorizedBatchItems(opContext, items).stream()
            .filter(p -> p.getSecond() != HttpStatus.SC_OK)
            .collect(Collectors.toList());
    if (!denied.isEmpty()) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr()
              + " is unauthorized to write entities. "
              + denied.stream()
                  .map(
                      d ->
                          String.format(
                              "HttpStatus: %s Urn: %s", d.getSecond(), d.getFirst().getUrn()))
                  .collect(Collectors.toList()));
    }
  }
}
