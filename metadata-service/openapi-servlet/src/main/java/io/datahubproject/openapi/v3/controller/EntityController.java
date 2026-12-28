package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATASET_USAGE_STATISTICS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.QUERY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_ENTITY_NAME;
import static com.linkedin.metadata.aspect.patch.GenericJsonPatch.PATCH_FIELD;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.authorization.ApiOperation.DELETE;
import static com.linkedin.metadata.authorization.ApiOperation.READ;
import static com.linkedin.metadata.authorization.ApiOperation.UPDATE;

import com.datahub.authentication.Actor;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.SetMode;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.authorization.SensitiveAspectAuthUtil;
import com.linkedin.metadata.authorization.TimeseriesAuthUtil;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.RollbackResult;
import com.linkedin.metadata.entity.UpdateAspectResult;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.ebean.batch.ProposedItem;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import com.linkedin.metadata.entity.versioning.VersionPropertiesInput;
import com.linkedin.metadata.entity.versioning.VersionSetDeleteResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRequest;
import com.linkedin.metadata.entity.versioning.VersionSnapshotResult;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotApiSupport;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotVisibility;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.query.SliceOptions;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.AggregationMetadata;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SearchUtil;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.usage.UsageOperation;
import io.datahubproject.openapi.controller.GenericEntitiesController;
import io.datahubproject.openapi.exception.InvalidUrnException;
import io.datahubproject.openapi.exception.UnauthorizedException;
import io.datahubproject.openapi.util.RequestInputUtil;
import io.datahubproject.openapi.util.SearchTemplateFlags;
import io.datahubproject.openapi.v3.models.AspectItem;
import io.datahubproject.openapi.v3.models.FacetMetadata;
import io.datahubproject.openapi.v3.models.Filter;
import io.datahubproject.openapi.v3.models.GenericAspectV3;
import io.datahubproject.openapi.v3.models.GenericEntityAspectsBodyV3;
import io.datahubproject.openapi.v3.models.GenericEntityScrollResultV3;
import io.datahubproject.openapi.v3.models.GenericEntityV3;
import io.swagger.v3.oas.annotations.Hidden;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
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
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController("EntityControllerV3")
@RequiredArgsConstructor
@RequestMapping("/openapi/v3/entity")
@Slf4j
@Hidden
public class EntityController
    extends GenericEntitiesController<
        GenericAspectV3, GenericEntityV3, GenericEntityScrollResultV3> {

  @Autowired private final EntityVersioningService entityVersioningService;
  @Autowired private final ConfigurationProvider configurationProvider;

  @Tag(name = "Generic Entities")
  @PostMapping(value = "/{entityName}/batchGet", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Get a batch of entities")
  public ResponseEntity<List<GenericEntityV3>> getEntityBatch(
      HttpServletRequest httpServletRequest,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata,
      @RequestBody @Nonnull String jsonEntityList)
      throws URISyntaxException, JsonProcessingException {

    LinkedHashMap<Urn, Map<AspectSpec, Long>> requestMap = toEntityVersionRequest(jsonEntityList);

    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    httpServletRequest,
                    "getEntityBatch",
                    requestMap.keySet().stream()
                        .map(Urn::getEntityType)
                        .collect(Collectors.toSet()))
                .withUsageOperation(UsageOperation.METADATA_READ),
            authorizationChain,
            authentication,
            true);

    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, READ, requestMap.keySet())) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + "  entities.");
    }

    return ResponseEntity.of(
        Optional.of(
            buildEntityVersionedAspectList(
                opContext, requestMap.keySet(), requestMap, withSystemMetadata, true)));
  }

  @Tag(name = "Generic Entities", description = "API for interacting with generic entities.")
  @PostMapping(value = "/scroll", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Scroll entities")
  public ResponseEntity<GenericEntityScrollResultV3> scrollEntities(
      HttpServletRequest request,
      @RequestParam(value = "count", defaultValue = "10") Integer count,
      @RequestParam(value = "query", defaultValue = "*") String query,
      @RequestParam(value = "scrollId", required = false) String scrollId,
      @RequestParam(value = "sort", required = false, defaultValue = "urn") String sortField,
      @Parameter(
              schema = @Schema(nullable = true),
              description = "Deprecated. Please use the SortCriteria in request body.",
              deprecated = true)
          @Deprecated
          @RequestParam(value = "sortCriteria", required = false)
          List<String> sortFields,
      @Parameter(
              schema = @Schema(nullable = true),
              description = "Deprecated. Please use the SortCriteria in request body.",
              deprecated = true)
          @Deprecated
          @RequestParam(value = "sortOrder", required = false, defaultValue = "ASCENDING")
          String sortOrder,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata,
      @RequestParam(value = "skipCache", required = false, defaultValue = "false")
          Boolean skipCache,
      @RequestParam(value = "skipAggregation", required = false, defaultValue = "true")
          Boolean skipAggregation,
      @RequestParam(value = "includeSoftDelete", required = false, defaultValue = "false")
          Boolean includeSoftDelete,
      @RequestParam(value = "scrollIdPerEntity", required = false, defaultValue = "false")
          Boolean scrollIdPerEntity,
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
          Boolean includeExplain,
      @RequestBody @Nonnull GenericEntityAspectsBodyV3 entityAspectsBody)
      throws URISyntaxException {

    final boolean namesEntityTypes = !CollectionUtils.isEmpty(entityAspectsBody.getEntities());
    final Collection<String> requestedEntityNames =
        RequestInputUtil.resolveEntityNames(
            entityRegistry, namesEntityTypes ? entityAspectsBody.getEntities() : null);
    Authentication authentication = AuthenticationContext.getAuthentication();

    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "scrollEntities",
                    requestedEntityNames)
                .withUsageOperation(UsageOperation.SEARCH_QUERY),
            authorizationChain,
            authentication,
            true);

    // With no types named, scroll the types the caller may read rather than denying the request
    // because one type in the registry (a secret, say) is restricted. Named types are kept, so an
    // unreadable one is still denied below.
    final Collection<String> resolvedEntityNames =
        namesEntityTypes
            ? requestedEntityNames
            : EntityAuthorizationUtils.filterAPIAuthorizedSearchEntityTypes(
                opContext, requestedEntityNames);

    if (!EntityAuthorizationUtils.isAPIAuthorizedSearchEntityTypes(
        opContext, resolvedEntityNames)) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + "  entities.");
    }

    List<SortCriterion> sortCriteria;
    if (entityAspectsBody.getSortCriteria() != null) {
      sortCriteria =
          entityAspectsBody.getSortCriteria().stream()
              .map(
                  sortCriterion -> {
                    SortCriterion pegasusSortCriterion = sortCriterion.toRecordTemplate();
                    if (sortCriterion.getMissingValue() != null) {
                      pegasusSortCriterion
                          .data()
                          .put("missingValue", sortCriterion.getMissingValue().getValue());
                    }
                    return pegasusSortCriterion;
                  })
              .toList();
    } else if (!CollectionUtils.isEmpty(sortFields)) {
      sortCriteria =
          sortFields.stream()
              .map(field -> SearchUtil.sortBy(field, SortOrder.valueOf(sortOrder)))
              .toList();
    } else {
      sortCriteria =
          Collections.singletonList(SearchUtil.sortBy(sortField, SortOrder.valueOf(sortOrder)));
    }

    // An empty type list means "every type" to the search service.
    ScrollResult result =
        resolvedEntityNames.isEmpty()
            ? searchService.emptyScrollResult(count)
            : searchService.scrollAcrossEntities(
                opContext
                    .withSearchFlags(flags -> DEFAULT_SEARCH_FLAGS)
                    .withSearchFlags(
                        flags ->
                            SearchTemplateFlags.apply(
                                flags
                                    .setSkipCache(skipCache)
                                    .setSkipAggregates(skipAggregation)
                                    .setIncludeSoftDeleted(includeSoftDelete)
                                    .setSliceOptions(
                                        sliceId != null && sliceMax != null
                                            ? new SliceOptions().setId(sliceId).setMax(sliceMax)
                                            : null,
                                        SetMode.IGNORE_NULL),
                                searchTemplate,
                                includeExplain)),
                resolvedEntityNames,
                query,
                Optional.ofNullable(entityAspectsBody.getFilter())
                    .map(Filter::toRecordTemplate)
                    .orElse(null),
                sortCriteria,
                scrollId,
                pitKeepAlive != null && pitKeepAlive.isEmpty() ? null : pitKeepAlive,
                count);

    // This endpoint can scroll across multiple entity types at once, unlike
    // GenericEntitiesController's single-type getEntities — so a result page can mix query and
    // non-query entities. Query visibility varies per entity (subject-dataset scoped), so those
    // must be filtered individually rather than folded into the uniform, type-level check the
    // other entity types still get below.
    List<Urn> otherUrns =
        result.getEntities().stream()
            .map(SearchEntity::getEntity)
            .filter(urn -> !QUERY_ENTITY_NAME.equals(urn.getEntityType()))
            .collect(Collectors.toList());
    if (!otherUrns.isEmpty()
        && !EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, READ, otherUrns)) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + " entities.");
    }

    List<Urn> queryUrns =
        result.getEntities().stream()
            .map(SearchEntity::getEntity)
            .filter(urn -> QUERY_ENTITY_NAME.equals(urn.getEntityType()))
            .collect(Collectors.toList());
    Set<Urn> viewableQueryUrns =
        EntityAuthorizationUtils.filterAPIAuthorizedQueryUrns(opContext, queryUrns);
    SearchEntityArray authorizedEntities =
        new SearchEntityArray(
            result.getEntities().stream()
                .filter(
                    e ->
                        !QUERY_ENTITY_NAME.equals(e.getEntity().getEntityType())
                            || viewableQueryUrns.contains(e.getEntity()))
                .collect(Collectors.toList()));

    // Known limitations, accepted and documented rather than implemented (would require scrolling
    // to exhaustion, authorizing per batch, and either recomputing an exact total or reimplementing
    // facet bucketing in application code — the pattern ListQueriesResolver uses for GraphQL, out
    // of scope for this REST surface):
    //  - totalCount below is result.getNumEntities(), the raw, unfiltered candidate count; when
    //    the page mixes query and non-query entities, authorizedEntities can be a strict subset of
    //    result.getEntities() (denied queries dropped), so the total can include queries the actor
    //    can't see and the returned page can be underfilled relative to `count`.
    //  - result.getMetadata() (facets) is computed by the search backend over the same raw,
    //    unfiltered candidate set and isn't recomputed against the authorized subset either.
    return ResponseEntity.ok(
        buildScrollResult(
            opContext,
            authorizedEntities,
            result.getMetadata(),
            entityAspectsBody.getAspects(),
            withSystemMetadata,
            result.getScrollId(),
            entityAspectsBody.getAspects() != null,
            result.getNumEntities(),
            scrollIdPerEntity));
  }

  @Tag(name = "EntityVersioning")
  @PostMapping(
      value = "/versioning/{versionSetUrn}/relationship/versionOf/{entityUrn}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Link an Entity to a Version Set as the latest version")
  public ResponseEntity<List<GenericEntityV3>> linkLatestVersion(
      HttpServletRequest request,
      @PathVariable("versionSetUrn") String versionSetUrnString,
      @PathVariable("entityUrn") String entityUrnString,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata,
      @RequestBody @Nonnull VersionPropertiesInput versionPropertiesInput)
      throws URISyntaxException, JsonProcessingException {

    if (!configurationProvider.getFeatureFlags().isEntityVersioning()) {
      throw new IllegalAccessError(
          "Entity Versioning is not configured, please enable before attempting to use this feature.");
    }
    Authentication authentication = AuthenticationContext.getAuthentication();
    Urn versionSetUrn = UrnUtils.getUrn(versionSetUrnString);
    if (!VERSION_SET_ENTITY_NAME.equals(versionSetUrn.getEntityType())) {
      throw new IllegalArgumentException(
          String.format("Version Set urn %s must be of type Version Set.", versionSetUrnString));
    }
    Urn entityUrn = UrnUtils.getUrn(entityUrnString);
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "linkLatestVersion",
                    ImmutableSet.of(entityUrn.getEntityType(), versionSetUrn.getEntityType()))
                .withUsageOperation(UsageOperation.METADATA_INGEST),
            authorizationChain,
            authentication,
            true);
    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
        opContext, UPDATE, ImmutableSet.of(versionSetUrn, entityUrn))) {
      throw new UnauthorizedException(
          String.format(
              "%s is unauthorized to %s entities %s and %s",
              authentication.getActor().toUrnStr(), UPDATE, versionSetUrnString, entityUrnString));
    }

    return ResponseEntity.ok(
        buildEntityList(
            opContext,
            entityVersioningService.linkLatestVersion(
                opContext, versionSetUrn, entityUrn, versionPropertiesInput),
            false));
  }

  @Tag(name = "EntityVersioning")
  @DeleteMapping(
      value = "/versioning/{versionSetUrn}/relationship/versionOf/{entityUrn}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Unlink the latest linked version of an entity")
  public ResponseEntity<List<String>> unlinkVersion(
      HttpServletRequest request,
      @PathVariable("versionSetUrn") String versionSetUrnString,
      @PathVariable("entityUrn") String entityUrnString,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata)
      throws URISyntaxException, JsonProcessingException {

    if (!configurationProvider.getFeatureFlags().isEntityVersioning()) {
      throw new IllegalAccessError(
          "Entity Versioning is not configured, please enable before attempting to use this feature.");
    }
    Authentication authentication = AuthenticationContext.getAuthentication();
    Urn versionSetUrn = UrnUtils.getUrn(versionSetUrnString);
    if (!VERSION_SET_ENTITY_NAME.equals(versionSetUrn.getEntityType())) {
      throw new IllegalArgumentException(
          String.format("Version Set urn %s must be of type Version Set.", versionSetUrnString));
    }
    Urn entityUrn = UrnUtils.getUrn(entityUrnString);
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "unlinkVersion",
                    ImmutableSet.of(entityUrn.getEntityType(), versionSetUrn.getEntityType()))
                .withUsageOperation(UsageOperation.METADATA_INGEST),
            authorizationChain,
            authentication,
            true);
    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
        opContext, UPDATE, ImmutableSet.of(versionSetUrn, entityUrn))) {
      throw new UnauthorizedException(
          String.format(
              "%s is unauthorized to %s entities %s and %s",
              authentication.getActor().toUrnStr(), UPDATE, versionSetUrnString, entityUrnString));
    }
    List<RollbackResult> rollbackResults =
        entityVersioningService.unlinkVersion(opContext, versionSetUrn, entityUrn);

    return ResponseEntity.ok(
        rollbackResults.stream()
            .map(rollbackResult -> rollbackResult.getUrn().toString())
            .collect(Collectors.toList()));
  }

  /** Body of createVersionSnapshot. Omit version and sortId for a server-assigned label. */
  public record CreateVersionSnapshotRequest(
      @Nullable String version,
      @Nullable String sortId,
      @Nullable String expectedLatest,
      @Nullable Long ifUnmodifiedSince) {}

  /** What createVersionSnapshot did with one URN reference in a copied aspect. */
  public record PinnedReferenceResponse(String aspect, String from, String to, String status) {}

  public record CreateVersionSnapshotResponse(
      String urn,
      String version,
      String versionSet,
      boolean alreadyExisted,
      List<PinnedReferenceResponse> pins) {}

  /** A live URN resolved to one of its versions; entityUrn is null when there is none. */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record ResolvedVersionResponse(String urn, String version, String entityUrn) {}

  /** Mirrors the GraphQL BatchResolveVersionResult: either resolved or an error. */
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public record BatchResolveItemResponse(
      String urn,
      String requestedVersion,
      ResolvedVersionResponse resolved,
      String errorCode,
      String errorMessage) {}

  public record ListCurrentVersionsResponse(
      List<ResolvedVersionResponse> results, @Nullable String nextScrollId) {}

  /**
   * What deleteVersionSet deleted; head may no longer exist. When queued, the delete was accepted
   * to run later and nothing is deleted yet.
   */
  public record DeleteVersionSetResponse(
      String versionSet,
      String head,
      List<String> deletedSnapshots,
      int deletedColumnCopies,
      boolean headDeleted,
      boolean queued) {}

  private static ResolvedVersionResponse toResponse(ResolvedVersion resolved) {
    return new ResolvedVersionResponse(
        resolved.liveUrn().toString(),
        resolved.label(),
        resolved.entityUrn() == null ? null : resolved.entityUrn().toString());
  }

  @Tag(name = "EntityVersioning")
  @PostMapping(
      value = "/versioning/snapshot/{entityUrn}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary = "Copy a live entity into a new labelled, read-only version snapshot",
      description =
          "sortIds compare as plain strings, so the client encodes its own ordering: zero-pad"
              + " numeric parts, and encode a pre-release so it sorts below its release (as a"
              + " string, 1.0.0-rc.1 sorts above 1.0.0). Each new snapshot's sortId must be"
              + " strictly above the current latest's, so create versions in increasing order."
              + " The snapshot URN format is not a contract: read snapshots through the resolve"
              + " endpoints and never build their URNs.")
  @ApiResponse(responseCode = "200", description = "The snapshot, or the existing one on a retry")
  @ApiResponse(responseCode = "400", description = "Invalid label, sortId or request")
  @ApiResponse(responseCode = "403", description = "Missing edit rights on the entity or its set")
  @ApiResponse(responseCode = "404", description = "The entity does not exist")
  @ApiResponse(responseCode = "409", description = "Label, latest or HEAD conflict; re-read, retry")
  @ApiResponse(responseCode = "413", description = "The snapshot would exceed the size limits")
  @ApiResponse(responseCode = "503", description = "Too many creates running; retry after a pause")
  public ResponseEntity<CreateVersionSnapshotResponse> createVersionSnapshot(
      HttpServletRequest request,
      @PathVariable("entityUrn") String entityUrnString,
      @RequestBody(required = false) @Nullable CreateVersionSnapshotRequest body)
      throws InvalidUrnException {
    VersionSnapshotApiSupport.requireEnabled(configurationProvider.getFeatureFlags());
    Authentication authentication = AuthenticationContext.getAuthentication();
    Urn entityUrn = validatedUrn(entityUrnString);
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "createVersionSnapshot",
                    ImmutableSet.of(entityUrn.getEntityType()))
                .withUsageOperation(UsageOperation.METADATA_WRITE),
            authorizationChain,
            authentication,
            true);
    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
        opContext, UPDATE, ImmutableSet.of(entityUrn))) {
      throw new UnauthorizedException(
          String.format(
              "%s is unauthorized to %s entity %s",
              authentication.getActor().toUrnStr(), UPDATE, entityUrnString));
    }
    Urn versionSet = VersionSnapshotApiSupport.versionSetToAuthorize(opContext, entityUrn);
    if (versionSet != null
        && !EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
            opContext, UPDATE, ImmutableSet.of(versionSet))) {
      throw new UnauthorizedException(
          String.format(
              "%s is unauthorized to %s version set %s",
              authentication.getActor().toUrnStr(), UPDATE, versionSet));
    }
    VersionSnapshotResult result =
        entityVersioningService.createVersionSnapshot(
            opContext,
            entityUrn,
            VersionSnapshotRequest.builder()
                .label(body == null ? null : body.version())
                .sortId(body == null ? null : body.sortId())
                .expectedLatest(body == null ? null : body.expectedLatest())
                .ifUnmodifiedSince(body == null ? null : body.ifUnmodifiedSince())
                .authorizedVersionSet(new VersionSnapshotRequest.AuthorizedVersionSet(versionSet))
                .build());
    return ResponseEntity.ok(
        new CreateVersionSnapshotResponse(
            result.snapshotUrn().toString(),
            result.label(),
            result.versionSetUrn().toString(),
            result.alreadyExisted(),
            result.pins().stream()
                .map(
                    pin ->
                        new PinnedReferenceResponse(
                            pin.aspect(),
                            pin.from().toString(),
                            pin.to().toString(),
                            pin.status().name()))
                .collect(Collectors.toList())));
  }

  @Tag(name = "EntityVersioning")
  @DeleteMapping(
      value = "/versioning/versionSet/{versionSetUrn}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary = "Permanently delete a version set with all its snapshots",
      description =
          "Also deletes the assertion snapshots taken of the snapshots, and their column copies"
              + " when column deletes are enabled (DATAHUB_HARD_DELETE_DELETE_COLUMNS_ENABLED)."
              + " Other assertions or incidents that target a snapshot stay."
              + " The live entity (HEAD) stays, unversioned, unless deleteHead is true, which"
              + " hard-deletes it as the entity delete does; references to it are not removed."
              + " A snapshot with a caller-supplied label is found through the search index or the"
              + " graph, so one created moments before may be missed and left behind. Needs delete rights on the version set"
              + " and, while HEAD exists, on HEAD. Works even when version snapshots are disabled."
              + " The work grows"
              + " with the number of snapshots and columns; if the call fails or times out"
              + " part-way, call it again. A deployment may accept the delete and run it later: the"
              + " response then has queued=true and nothing is deleted yet.")
  @ApiResponse(responseCode = "200", description = "What was deleted, or that it was queued")
  @ApiResponse(
      responseCode = "400",
      description = "The URN is not a version set, or the set has no HEAD")
  @ApiResponse(responseCode = "403", description = "Missing delete rights on the set or its HEAD")
  @ApiResponse(responseCode = "404", description = "The version set does not exist")
  @ApiResponse(
      responseCode = "409",
      description =
          "The set or its HEAD changed after the authorization check, or snapshots kept being"
              + " added; call again")
  public ResponseEntity<DeleteVersionSetResponse> deleteVersionSet(
      HttpServletRequest request,
      @PathVariable("versionSetUrn") String versionSetUrnString,
      @RequestParam(value = "deleteHead", required = false, defaultValue = "false")
          Boolean deleteHead)
      throws InvalidUrnException {
    Authentication authentication = AuthenticationContext.getAuthentication();
    Urn versionSetUrn = validatedUrn(versionSetUrnString);
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "deleteVersionSet",
                    ImmutableSet.of(versionSetUrn.getEntityType()))
                .withUsageOperation(UsageOperation.ENTITY_DELETE),
            authorizationChain,
            authentication,
            true);
    VersionSnapshotApiSupport.SetDeleteTargets targets =
        VersionSnapshotApiSupport.targetsToAuthorizeForSetDelete(opContext, versionSetUrn);
    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, DELETE, targets.urns())) {
      throw new UnauthorizedException(
          String.format(
              "%s is unauthorized to %s version set %s and its HEAD",
              authentication.getActor().toUrnStr(), DELETE, versionSetUrnString));
    }
    VersionSetDeleteResult result =
        entityVersioningService.deleteVersionSet(
            opContext, versionSetUrn, deleteHead, targets.head());
    return ResponseEntity.ok(
        new DeleteVersionSetResponse(
            result.versionSetUrn().toString(),
            result.headUrn().toString(),
            result.deletedSnapshots().stream().map(Urn::toString).collect(Collectors.toList()),
            result.deletedColumnCopies(),
            result.headDeleted(),
            result.queued()));
  }

  @Tag(name = "EntityVersioning")
  @GetMapping(
      value = "/versioning/resolve/{entityUrn}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary = "Read an entity at a version (HEAD, latest or a snapshot label)",
      description =
          "The snapshot URN format is not a contract: use this or the batch resolve endpoint, and"
              + " never build snapshot URNs. Needs read rights on the live entity (403 otherwise,"
              + " before any lookup). The resolved"
              + " label is in the X-DataHub-Version header. Unlike GraphQL resolveVersion, which"
              + " returns null, nothing to return is a 404. A version the caller may not read or view"
              + " is answered as if it did not exist: a label is a 404 like an unknown label, and"
              + " latest is HEAD, as for an entity with no snapshot yet.")
  @ApiResponse(responseCode = "200", description = "The entity at that version")
  @ApiResponse(responseCode = "403", description = "Missing read rights on the live entity")
  @ApiResponse(responseCode = "404", description = "No such entity or version, or not readable")
  public ResponseEntity<GenericEntityV3> resolveVersion(
      HttpServletRequest request,
      @PathVariable("entityUrn") String entityUrnString,
      @RequestParam(value = "version", defaultValue = VersionSnapshotMarker.LATEST_LABEL)
          String version,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata)
      throws URISyntaxException, InvalidUrnException {
    VersionSnapshotApiSupport.requireEnabled(configurationProvider.getFeatureFlags());
    Authentication authentication = AuthenticationContext.getAuthentication();
    Urn entityUrn = validatedUrn(entityUrnString);
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "resolveVersion",
                    ImmutableSet.of(entityUrn.getEntityType()))
                .withUsageOperation(UsageOperation.METADATA_READ),
            authorizationChain,
            authentication,
            true);
    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
        opContext, READ, ImmutableSet.of(entityUrn))) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + " entities.");
    }
    ResolvedVersion found =
        VersionSnapshotApiSupport.resolve(opContext, entityVersioningService, entityUrn, version);
    // A version the caller may not read is answered as if it had never been created, so its
    // existence does not leak: an unknown label (404), or for latest HEAD (snapshot set) or 404.
    ResolvedVersion resolved =
        found.entityUrn() != null
                && !found.entityUrn().equals(entityUrn)
                && !EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
                    opContext, READ, ImmutableSet.of(found.entityUrn()))
            ? VersionSnapshotVisibility.hiddenVersion(
                opContext, entityUrn, version, found.entityUrn())
            : found;
    Urn target = resolved.entityUrn();
    if (target == null) {
      return ResponseEntity.notFound().build();
    }
    return buildEntityList(opContext, List.of(target), Set.of(), withSystemMetadata, true).stream()
        .findFirst()
        .map(
            entity -> {
              ResponseEntity.BodyBuilder ok = ResponseEntity.ok();
              if (resolved.label() != null) {
                ok.header("X-DataHub-Version", resolved.label());
              }
              return ok.body(entity);
            })
        .orElse(ResponseEntity.notFound().build());
  }

  @Tag(name = "EntityVersioning")
  @PostMapping(
      value = "/versioning/resolve",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary = "Resolve many (urn, version) pairs",
      description =
          "The snapshot URN format is not a contract: resolve versions here and never build"
              + " snapshot URNs. Needs read rights on every live entity named (403 otherwise). One"
              + " result per item in"
              + " request order; a bad item fails only itself. An item the caller may not view or"
              + " read looks the same as one that does not exist: a hidden live entity resolves"
              + " with no version and no entity; a hidden label resolves with that label and no"
              + " entity, like an unknown label; a hidden latest resolves to HEAD in a snapshot set"
              + " and to nothing in an append-only set.")
  @ApiResponse(responseCode = "200", description = "One result per requested item")
  @ApiResponse(responseCode = "400", description = "A null item or more items than the maximum")
  @ApiResponse(responseCode = "403", description = "Missing read rights on a live entity")
  public ResponseEntity<List<BatchResolveItemResponse>> batchResolveVersions(
      HttpServletRequest request,
      @RequestBody @Nonnull List<VersionSnapshotApiSupport.RequestedVersion> items) {
    VersionSnapshotApiSupport.requireEnabled(configurationProvider.getFeatureFlags());
    Authentication authentication = AuthenticationContext.getAuthentication();
    Set<Urn> liveUrns = VersionSnapshotApiSupport.parseableUrns(items);
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "batchResolveVersions",
                    liveUrns.stream().map(Urn::getEntityType).collect(Collectors.toSet()))
                .withUsageOperation(UsageOperation.METADATA_READ),
            authorizationChain,
            authentication,
            true);
    if (!EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, READ, liveUrns)) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + " entities.");
    }
    List<VersionSnapshotApiSupport.BatchItemResult> results =
        VersionSnapshotApiSupport.batchResolve(opContext, entityVersioningService, items);
    // As in resolveVersion: a snapshot the caller may not read looks the same as a missing one.
    Map<Urn, Boolean> readable = new HashMap<>();
    return ResponseEntity.ok(
        results.stream()
            .map(
                r -> {
                  ResolvedVersion resolved = r.resolved();
                  if (resolved != null
                      && resolved.entityUrn() != null
                      && !resolved.entityUrn().equals(resolved.liveUrn())
                      && !readable.computeIfAbsent(
                          resolved.entityUrn(),
                          target ->
                              EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
                                  opContext, READ, ImmutableSet.of(target)))) {
                    resolved =
                        VersionSnapshotVisibility.hiddenVersion(
                            opContext,
                            resolved.liveUrn(),
                            r.requestedVersion(),
                            resolved.entityUrn());
                  }
                  return new BatchResolveItemResponse(
                      r.urn(),
                      r.requestedVersion(),
                      resolved != null ? toResponse(resolved) : null,
                      r.errorCode(),
                      r.errorMessage());
                })
            .collect(Collectors.toList()));
  }

  @Tag(name = "EntityVersioning")
  @GetMapping(
      value = "/versioning/current/{entityType}",
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary = "Page through live entities of a type that have snapshots, with their latest",
      description =
          "entityType is the registry name in any case (dataset, dataProduct) or the GraphQL"
              + " EntityType form (DATA_PRODUCT); it must have versionProperties (400 otherwise)."
              + " Needs read rights on the entity type (403 otherwise). Entities, or latest versions,"
              + " the caller may not view or read are left out, so a page can hold fewer than"
              + " count results, or none; keep paging until scrollId is absent.")
  @ApiResponse(responseCode = "200", description = "A page of results; count is capped at 1000")
  @ApiResponse(responseCode = "400", description = "Unknown or unversioned entity type")
  @ApiResponse(responseCode = "403", description = "Missing read rights on the entity type")
  public ResponseEntity<ListCurrentVersionsResponse> listCurrentVersions(
      HttpServletRequest request,
      @PathVariable("entityType") String entityTypeArg,
      @RequestParam(value = "count", required = false) @Nullable Integer count,
      @RequestParam(value = "scrollId", required = false) @Nullable String scrollId) {
    VersionSnapshotApiSupport.requireEnabled(configurationProvider.getFeatureFlags());
    String entityType =
        VersionSnapshotApiSupport.snapshottableEntityName(
            systemOperationContext.getEntityRegistry(), entityTypeArg);
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "listCurrentVersions",
                    ImmutableSet.of(entityType))
                .withUsageOperation(UsageOperation.METADATA_READ),
            authorizationChain,
            authentication,
            true);
    if (!AuthUtil.isAPIAuthorizedEntityType(opContext, READ, entityType)) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr() + " is unauthorized to " + READ + " " + entityType);
    }
    CurrentVersionsPage page =
        VersionSnapshotApiSupport.listCurrentVersions(
            opContext, entityVersioningService, entityType, count, scrollId);
    // As in resolveVersion: an entity or latest snapshot the caller may not read is left out.
    Map<Urn, Boolean> readable = new HashMap<>();
    Predicate<Urn> canRead =
        urn ->
            readable.computeIfAbsent(
                urn,
                u ->
                    EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
                        opContext, READ, ImmutableSet.of(u)));
    return ResponseEntity.ok(
        new ListCurrentVersionsResponse(
            page.results().stream()
                .filter(
                    r ->
                        canRead.test(r.liveUrn())
                            && (r.entityUrn() == null
                                || r.entityUrn().equals(r.liveUrn())
                                || canRead.test(r.entityUrn())))
                .map(EntityController::toResponse)
                .collect(Collectors.toList()),
            page.nextScrollId()));
  }

  @Tag(name = "Generic Entities")
  @PatchMapping(
      value = "/{entityName}",
      consumes = {"application/json-patch+json", MediaType.APPLICATION_JSON_VALUE},
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Patch a batch of entities.")
  public ResponseEntity<List<GenericEntityV3>> patchEntity(
      HttpServletRequest request,
      @PathVariable("entityName") String entityName,
      @RequestParam(value = "async", required = false, defaultValue = "true") Boolean async,
      @RequestParam(value = "systemMetadata", required = false, defaultValue = "false")
          Boolean withSystemMetadata,
      @RequestBody @Nonnull String jsonEntityPatchList)
      throws InvalidUrnException, JsonProcessingException {

    Authentication authentication = AuthenticationContext.getAuthentication();
    long usageQuantity =
        RequestContext.resolveIngestUsageQuantity(jsonEntityPatchList, objectMapper);
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "patchEntity", entityName)
                .withUsageOperation(UsageOperation.METADATA_INGEST)
                .withUsageQuantity(usageQuantity),
            authorizationChain,
            authentication,
            true);

    // Per-URN auth after toMCPBatch (existence-aware + domains). Do not gate on type-level
    // UPDATE: EntitySpec(type, "") has no DOMAIN field, so domain-scoped edit policies cannot
    // match a type-only check (same rationale as create paths dropping type-level CREATE).
    AspectsBatch batch =
        toMCPBatch(opContext, jsonEntityPatchList, authentication.getActor(), ChangeType.PATCH);
    assertBatchItemsAuthorized(opContext, authentication, batch.getItems());
    List<IngestResult> results = entityService.ingestProposal(opContext, batch, async);

    if (!async) {
      return ResponseEntity.ok(buildEntityList(opContext, results, withSystemMetadata));
    } else {
      return ResponseEntity.accepted().build();
    }
  }

  /* ===================================================================================== */
  /*  CROSS-ENTITY  POST  /entity/generic                                                   */
  /* ===================================================================================== */
  @Tag(name = "Generic Entities")
  @PostMapping(
      value = "/generic",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Create / replace aspects on multiple entity types in one call.")
  public ResponseEntity<Map<String, List<GenericEntityV3>>> createGenericEntities(
      HttpServletRequest request,
      @RequestParam(value = "async", defaultValue = "true") boolean async,
      @RequestParam(value = "systemMetadata", defaultValue = "false") boolean withSystemMetadata,
      @RequestBody String jsonBody)
      throws Exception {

    Authentication authentication = AuthenticationContext.getAuthentication();
    ObjectNode root = (ObjectNode) objectMapper.readTree(jsonBody);
    Map<String, List<GenericEntityV3>> response = new LinkedHashMap<>();

    // Collect all entity types from the request for authorization
    Set<String> entityTypes = new LinkedHashSet<>();
    for (Iterator<String> it = root.fieldNames(); it.hasNext(); ) {
      String entityName = it.next();
      JsonNode array = root.get(entityName);

      if (!array.isArray()) {
        throw new IllegalArgumentException(
            "Value of property '" + entityName + "' must be an array");
      }
      entityTypes.add(entityName);
    }

    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    "createGenericEntities",
                    entityTypes)
                .withUsageOperation(UsageOperation.METADATA_INGEST)
                .withUsageQuantity(RequestContext.resolveIngestUsageQuantity(root)),
            authorizationChain,
            authentication,
            true);

    // Build a single batch containing all entities from all types by combining individual batches
    // (per-URN auth below; no type-level CREATE — domain-scoped policies cannot match empty URN).
    List<BatchItem> allBatchItems = new ArrayList<>();

    for (Iterator<String> it = root.fieldNames(); it.hasNext(); ) {
      String entityName = it.next();
      JsonNode array = root.get(entityName);

      // Create a batch for this entity type and extract its items
      AspectsBatch entityTypeBatch =
          toMCPBatch(opContext, objectMapper.writeValueAsString(array), authentication.getActor());
      allBatchItems.addAll(entityTypeBatch.getItems());
    }

    // Create a combined batch with all items
    AspectsBatch batch =
        AspectsBatchImpl.builder()
            .items(allBatchItems)
            .retrieverContext(opContext.getRetrieverContext())
            .build(opContext);
    assertBatchItemsAuthorized(opContext, authentication, allBatchItems);
    List<IngestResult> results = entityService.ingestProposal(opContext, batch, async);

    // Group results by entity type for response structure
    Map<String, List<IngestResult>> resultsByEntityType = new HashMap<>();
    for (IngestResult result : results) {
      String entityType = result.getUrn().getEntityType().toLowerCase();
      resultsByEntityType.computeIfAbsent(entityType, k -> new ArrayList<>()).add(result);
    }

    for (String entityName : entityTypes) {
      List<IngestResult> entityResults =
          resultsByEntityType.getOrDefault(entityName.toLowerCase(), List.of());
      response.put(entityName, buildEntityList(opContext, entityResults, withSystemMetadata));
    }

    return async ? ResponseEntity.accepted().body(response) : ResponseEntity.ok(response);
  }

  /* ===================================================================================== */
  /*  CROSS-ENTITY  PATCH  /entity/generic                                                  */
  /* ===================================================================================== */
  @Tag(name = "Generic Entities")
  @PatchMapping(
      value = "/generic",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Patch aspects on multiple entity types in one call.")
  public ResponseEntity<Map<String, List<GenericEntityV3>>> patchGenericEntities(
      HttpServletRequest request,
      @RequestParam(value = "async", defaultValue = "true") boolean async,
      @RequestParam(value = "systemMetadata", defaultValue = "false") boolean withSystemMetadata,
      @RequestBody String jsonBody)
      throws Exception {

    ObjectNode root = (ObjectNode) objectMapper.readTree(jsonBody);
    Map<String, List<GenericEntityV3>> response = new LinkedHashMap<>();

    for (Iterator<String> it = root.fieldNames(); it.hasNext(); ) {
      String entityName = it.next();
      JsonNode array = root.get(entityName);

      if (!array.isArray()) {
        throw new IllegalArgumentException(
            "Value of property '" + entityName + "' must be an array");
      }

      ResponseEntity<List<GenericEntityV3>> part =
          patchEntity(
              request,
              entityName,
              async,
              withSystemMetadata,
              objectMapper.writeValueAsString(array));

      // 202 (Accepted) has no body in the original method; preserve that semantics
      response.put(
          entityName,
          part.getStatusCode().is2xxSuccessful() && part.getBody() != null
              ? part.getBody()
              : List.of());
    }

    return async ? ResponseEntity.accepted().body(response) : ResponseEntity.ok(response);
  }

  /* ===================================================================================== */
  /*  CROSS-ENTITY  batchGet  /entity/generic/batchGet                                      */
  /* ===================================================================================== */
  @Tag(name = "Generic Entities")
  @PostMapping(
      value = "/generic/batchGet",
      consumes = MediaType.APPLICATION_JSON_VALUE,
      produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(summary = "Batch-get entities across multiple entity types.")
  public ResponseEntity<Map<String, List<GenericEntityV3>>> batchGetGenericEntities(
      HttpServletRequest request,
      @RequestParam(value = "systemMetadata", defaultValue = "false") boolean withSystemMetadata,
      @RequestBody String jsonBody)
      throws Exception {

    ObjectNode root = (ObjectNode) objectMapper.readTree(jsonBody);
    Map<String, List<GenericEntityV3>> response = new LinkedHashMap<>();

    for (Iterator<String> it = root.fieldNames(); it.hasNext(); ) {
      String entityName = it.next();
      JsonNode array = root.get(entityName);

      if (!array.isArray()) {
        throw new IllegalArgumentException(
            "Value of property '" + entityName + "' must be an array");
      }

      ResponseEntity<List<GenericEntityV3>> part =
          this.getEntityBatch(
              request,
              withSystemMetadata,
              objectMapper.writeValueAsString(array)); // reuse existing method

      response.put(entityName, part.getBody() == null ? List.of() : part.getBody());
    }

    return ResponseEntity.ok(response);
  }

  @Override
  public GenericEntityScrollResultV3 buildScrollResult(
      @Nonnull OperationContext opContext,
      SearchEntityArray searchEntities,
      @Nullable SearchResultMetadata searchResultMetadata,
      Set<String> aspectNames,
      boolean withSystemMetadata,
      @Nullable String scrollId,
      boolean expandEmpty,
      int totalCount,
      boolean includeScrollIdPerEntity)
      throws URISyntaxException {

    List<FacetMetadata> facets = new ArrayList<>();

    if (searchResultMetadata != null && searchResultMetadata.hasAggregations()) {
      for (AggregationMetadata aggregationMetadata : searchResultMetadata.getAggregations()) {
        FacetMetadata facetMetadata =
            FacetMetadata.builder()
                .field(aggregationMetadata.getName())
                .aggregations(aggregationMetadata.getAggregations())
                .build();
        facets.add(facetMetadata);
      }
    }

    return GenericEntityScrollResultV3.builder()
        .entities(
            toRecordTemplates(
                opContext,
                searchEntities,
                aspectNames,
                withSystemMetadata,
                expandEmpty,
                includeScrollIdPerEntity))
        .scrollId(scrollId)
        .facets(facets)
        .totalCount(totalCount)
        .routeChain(
            searchResultMetadata != null && searchResultMetadata.hasRouteChain()
                ? new ArrayList<>(searchResultMetadata.getRouteChain())
                : null)
        .build();
  }

  @Override
  protected List<GenericEntityV3> buildEntityVersionedAspectList(
      @Nonnull OperationContext opContext,
      Collection<Urn> requestedUrns,
      LinkedHashMap<Urn, Map<AspectSpec, Long>> urnAspectVersions,
      boolean withSystemMetadata,
      boolean expandEmpty)
      throws URISyntaxException {

    if (!urnAspectVersions.isEmpty()) {
      Map<Urn, List<EnvelopedAspect>> aspects =
          entityService.getEnvelopedVersionedAspects(
              opContext, aspectSpecsToAspectNames(urnAspectVersions, false), false);

      Map<Urn, Map<String, com.linkedin.metadata.aspect.EnvelopedAspect>> timeseriesAspects =
          aspectSpecsToAspectNames(urnAspectVersions, true).entrySet().stream()
              .map(
                  e -> {
                    // 0 is considered latest due to overlap with versioned and timeseries
                    Map<String, Long> endTimeMilliMap =
                        e.getValue().entrySet().stream()
                            .filter(endTEntry -> endTEntry.getValue() != 0L)
                            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
                    return Map.entry(
                        e.getKey(),
                        timeseriesAspectService
                            .getLatestTimeseriesAspectValues(
                                opContext,
                                Set.of(e.getKey()),
                                e.getValue().keySet(),
                                endTimeMilliMap)
                            .getOrDefault(e.getKey(), Map.of()));
                  })
              .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

      return urnAspectVersions.keySet().stream()
          .filter(
              urn ->
                  (aspects.containsKey(urn) && !aspects.get(urn).isEmpty())
                      || (timeseriesAspects.containsKey(urn)
                          && !timeseriesAspects.get(urn).isEmpty()))
          .map(
              u -> {
                Map<String, AspectItem> aspectItemMap = new HashMap<>();
                if (aspects.containsKey(u)) {
                  aspectItemMap.putAll(toAspectItemMap(u, aspects.get(u), withSystemMetadata));
                }
                if (timeseriesAspects.containsKey(u)) {
                  aspectItemMap.putAll(
                      toTimeseriesAspectItemMap(u, timeseriesAspects.get(u), withSystemMetadata));
                }
                aspectItemMap =
                    TimeseriesAuthUtil.omitUnauthorizedTimeseriesAspects(
                        opContext,
                        u,
                        aspectItemMap,
                        name ->
                            lookupAspectSpec(u, name).map(AspectSpec::isTimeseries).orElse(false));
                aspectItemMap =
                    SensitiveAspectAuthUtil.omitUnauthorizedAspects(opContext, u, aspectItemMap);
                aspectItemMap
                    .keySet()
                    .removeIf(
                        aspectName ->
                            EntityAuthorizationUtils.isQuerySqlAspectRestricted(
                                opContext, u, aspectName));
                if (aspectItemMap.containsKey(DATASET_USAGE_STATISTICS_ASPECT_NAME)) {
                  EntityAuthorizationUtils.stripTopSqlQueriesFromRawAspect(
                      opContext,
                      u,
                      DATASET_USAGE_STATISTICS_ASPECT_NAME,
                      aspectItemMap.get(DATASET_USAGE_STATISTICS_ASPECT_NAME).getAspect().data());
                }

                return GenericEntityV3.builder().build(objectMapper, u, aspectItemMap);
              })
          .collect(Collectors.toList());
    } else if (!expandEmpty) {
      return requestedUrns.stream()
          .map(u -> GenericEntityV3.builder().build(objectMapper, u, Collections.emptyMap()))
          .collect(Collectors.toList());
    }

    return List.of();
  }

  private Map<String, AspectItem> toAspectItemMap(
      Urn urn, List<EnvelopedAspect> aspects, boolean withSystemMetadata) {
    return aspects.stream()
        .map(
            a ->
                Map.entry(
                    a.getName(),
                    AspectItem.builder()
                        .aspect(toRecordTemplate(lookupAspectSpec(urn, a.getName()).get(), a))
                        .systemMetadata(withSystemMetadata ? a.getSystemMetadata() : null)
                        .auditStamp(withSystemMetadata ? a.getCreated() : null)
                        .build()))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  private Map<String, AspectItem> toTimeseriesAspectItemMap(
      Urn urn,
      Map<String, com.linkedin.metadata.aspect.EnvelopedAspect> aspects,
      boolean withSystemMetadata) {
    return aspects.entrySet().stream()
        .map(
            e ->
                Map.entry(
                    e.getKey(),
                    AspectItem.builder()
                        .aspect(
                            toRecordTemplate(lookupAspectSpec(urn, e.getKey()).get(), e.getValue()))
                        .systemMetadata(
                            withSystemMetadata ? e.getValue().getSystemMetadata() : null)
                        .build()))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  @Override
  protected List<GenericEntityV3> buildEntityList(
      OperationContext opContext,
      Collection<IngestResult> ingestResults,
      boolean withSystemMetadata) {
    List<GenericEntityV3> responseList = new LinkedList<>();

    Map<Urn, List<IngestResult>> entityMap =
        ingestResults.stream().collect(Collectors.groupingBy(IngestResult::getUrn));
    for (Map.Entry<Urn, List<IngestResult>> urnAspects : entityMap.entrySet()) {
      Map<String, AspectItem> aspectsMap =
          urnAspects.getValue().stream()
              .map(
                  ingest -> {
                    final AspectItem.AspectItemBuilder aspectItemBuilder =
                        AspectItem.builder()
                            .systemMetadata(
                                withSystemMetadata ? ingest.getRequest().getSystemMetadata() : null)
                            .auditStamp(
                                withSystemMetadata ? ingest.getRequest().getAuditStamp() : null);

                    RecordTemplate recordTemplate;
                    if (ingest.getRequest().getChangeType() == ChangeType.PATCH) {
                      try {
                        MCPItem mcpItem = (MCPItem) ingest.getRequest();
                        JsonNode jsonNode =
                            objectMapper.readTree(
                                mcpItem
                                    .getMetadataChangeProposal()
                                    .getAspect()
                                    .getValue()
                                    .asString(StandardCharsets.UTF_8));
                        recordTemplate = GenericRecordUtils.fromJson(jsonNode, "GenericJsonPatch");
                      } catch (JsonProcessingException e) {
                        throw new RuntimeException(e);
                      }
                    } else {
                      recordTemplate =
                          (ingest.getResult() != null && ingest.getResult().getNewValue() != null)
                              ? ingest.getResult().getNewValue()
                              : ingest.getRequest().getRecordTemplate();
                    }

                    return Map.entry(
                        ingest.getRequest().getAspectName(),
                        aspectItemBuilder.aspect(recordTemplate).build());
                  })
              // Map merge strategy, just take latest one
              .collect(
                  Collectors.toMap(
                      Map.Entry::getKey, Map.Entry::getValue, (value1, value2) -> value2));
      responseList.add(
          GenericEntityV3.builder().build(objectMapper, urnAspects.getKey(), aspectsMap));
    }
    return responseList;
  }

  @Override
  protected GenericEntityV3 buildGenericEntity(
      @Nonnull String aspectName,
      @Nonnull UpdateAspectResult updateAspectResult,
      boolean withSystemMetadata) {
    return GenericEntityV3.builder()
        .build(
            objectMapper,
            updateAspectResult.getUrn(),
            Map.of(
                aspectName,
                AspectItem.builder()
                    .aspect(updateAspectResult.getNewValue())
                    .systemMetadata(
                        withSystemMetadata ? updateAspectResult.getNewSystemMetadata() : null)
                    .auditStamp(withSystemMetadata ? updateAspectResult.getAuditStamp() : null)
                    .build()));
  }

  @Override
  protected GenericEntityV3 buildGenericEntity(
      @Nonnull String aspectName, @Nonnull IngestResult ingestResult, boolean withSystemMetadata) {
    return GenericEntityV3.builder()
        .build(
            objectMapper,
            ingestResult.getUrn(),
            Map.of(
                aspectName,
                AspectItem.builder()
                    .aspect(ingestResult.getRequest().getRecordTemplate())
                    .systemMetadata(
                        withSystemMetadata ? ingestResult.getRequest().getSystemMetadata() : null)
                    .auditStamp(
                        withSystemMetadata ? ingestResult.getRequest().getAuditStamp() : null)
                    .build()));
  }

  private List<GenericEntityV3> toRecordTemplates(
      @Nonnull OperationContext opContext,
      SearchEntityArray searchEntities,
      Set<String> aspectNames,
      boolean withSystemMetadata,
      boolean expandEmpty,
      boolean includeScrollId)
      throws URISyntaxException {

    List<GenericEntityV3> entities =
        buildEntityList(
            opContext,
            searchEntities.stream().map(SearchEntity::getEntity).collect(Collectors.toList()),
            aspectNames,
            withSystemMetadata,
            expandEmpty);

    // Attach a scrollId to each entity.
    if (includeScrollId) {
      // Build a map of URN -> per-entity scrollId if provided via SearchEntity.extraFields
      Map<String, String> perEntityScrollIds =
          searchEntities.stream()
              .collect(
                  Collectors.toMap(
                      searchEntity -> searchEntity.getEntity().toString(),
                      searchEntity ->
                          searchEntity.getExtraFields() != null
                              ? searchEntity.getExtraFields().get("scrollId")
                              : null,
                      (a, b) -> a,
                      LinkedHashMap::new));

      // Attach scrollId to each entity element when available
      for (GenericEntityV3 entity : entities) {
        String urn = entity.getUrn();
        String scrollId = perEntityScrollIds.get(urn);
        if (scrollId != null) {
          entity.put("scrollId", scrollId);
        }
      }
    }

    return entities;
  }

  private LinkedHashMap<Urn, Map<AspectSpec, Long>> toEntityVersionRequest(
      @Nonnull String entityArrayList) throws JsonProcessingException, InvalidUrnException {
    JsonNode entities = objectMapper.readTree(entityArrayList);

    LinkedHashMap<Urn, Map<AspectSpec, Long>> items = new LinkedHashMap<>();
    if (entities.isArray()) {
      Iterator<JsonNode> entityItr = entities.iterator();
      while (entityItr.hasNext()) {
        JsonNode entity = entityItr.next();
        if (!entity.has("urn")) {
          throw new IllegalArgumentException("Missing `urn` field");
        }
        Urn entityUrn = validatedUrn(entity.get("urn").asText());
        items.putIfAbsent(entityUrn, new HashMap<>());

        Iterator<Map.Entry<String, JsonNode>> aspectItr = entity.fields();
        while (aspectItr.hasNext()) {
          Map.Entry<String, JsonNode> aspect = aspectItr.next();

          if ("urn".equals(aspect.getKey())) {
            continue;
          }

          AspectSpec aspectSpec = lookupAspectSpec(entityUrn, aspect.getKey()).orElse(null);

          if (aspectSpec != null) {

            Map<String, String> headers = null;
            if (aspect.getValue().has("headers")) {
              headers =
                  objectMapper.convertValue(
                      aspect.getValue().get("headers"), new TypeReference<>() {});
              items
                  .get(entityUrn)
                  .put(
                      aspectSpec,
                      Long.parseLong(headers.getOrDefault(HTTP_HEADER_IF_VERSION_MATCH, "0")));
            } else {
              items.get(entityUrn).put(aspectSpec, 0L);
            }
          }
        }

        // handle no aspects specified, default latest version
        if (items.get(entityUrn).isEmpty()) {
          for (AspectSpec aspectSpec :
              entityRegistry.getEntitySpec(entityUrn.getEntityType()).getAspectSpecs()) {
            items.get(entityUrn).put(aspectSpec, 0L);
          }
        }
      }
    }

    return items;
  }

  @Override
  protected AspectsBatch toMCPBatch(
      @Nonnull OperationContext opContext, String entityArrayList, Actor actor)
      throws JsonProcessingException, InvalidUrnException {
    return toMCPBatch(opContext, entityArrayList, actor, ChangeType.UPSERT);
  }

  AspectsBatch toMCPBatch(
      @Nonnull OperationContext opContext,
      String entityArrayList,
      Actor actor,
      ChangeType changeType)
      throws JsonProcessingException, InvalidUrnException {
    JsonNode entities = objectMapper.readTree(entityArrayList);

    List<BatchItem> items = new LinkedList<>();
    if (entities.isArray()) {
      Iterator<JsonNode> entityItr = entities.iterator();
      while (entityItr.hasNext()) {
        JsonNode entity = entityItr.next();
        if (!entity.has("urn")) {
          throw new IllegalArgumentException("Missing `urn` field");
        }
        Urn entityUrn = validatedUrn(entity.get("urn").asText());

        Iterator<Map.Entry<String, JsonNode>> aspectItr = entity.fields();
        while (aspectItr.hasNext()) {
          Map.Entry<String, JsonNode> aspect = aspectItr.next();

          if (RequestInputUtil.isEntityDocumentMetadataKey(aspect.getKey())) {
            continue;
          }

          boolean alternateValidation =
              opContext.getValidationContext() != null
                  && opContext.getValidationContext().isAlternateValidation();
          final AspectSpec aspectSpec;
          if (alternateValidation) {
            // ProposedItem.build validates the aspect against the registry and rejects unknown
            // names, so the spec is only needed for the typed items built below.
            aspectSpec = lookupAspectSpec(entityUrn, aspect.getKey()).orElse(null);
          } else {
            aspectSpec =
                RequestInputUtil.requireAspectSpec(
                    entityRegistry.getEntitySpec(entityUrn.getEntityType()), aspect.getKey());
          }

          SystemMetadata systemMetadata = null;
          if (aspect.getValue().has("systemMetadata")) {
            systemMetadata =
                SystemMetadataUtils.parseSystemMetadata(
                    objectMapper.writeValueAsString(aspect.getValue().get("systemMetadata")));
            ((ObjectNode) aspect.getValue()).remove("systemMetadata");
          }
          Map<String, String> headers = null;
          if (aspect.getValue().has("headers")) {
            headers =
                objectMapper.convertValue(
                    aspect.getValue().get("headers"), new TypeReference<>() {});
          }

          JsonNode jsonNodeAspect = aspect.getValue().get("value");

          if (changeType == ChangeType.PATCH && !jsonNodeAspect.has(PATCH_FIELD)) {
            throw new IllegalArgumentException(String.format("Missing `%s` field.", PATCH_FIELD));
          }

          final GenericAspect genericAspect;
          if (ChangeType.PATCH == changeType) {
            genericAspect = GenericRecordUtils.serializePatch(jsonNodeAspect);
          } else {
            genericAspect = GenericRecordUtils.serializeAspect(jsonNodeAspect);
          }

          AuditStamp auditStamp = AuditStampUtils.createAuditStamp(actor.toUrnStr());
          MetadataChangeProposal mcp =
              new MetadataChangeProposal()
                  .setEntityUrn(entityUrn)
                  .setAspectName(aspect.getKey())
                  .setEntityType(entityUrn.getEntityType())
                  .setChangeType(changeType)
                  .setHeaders(headers != null ? new StringMap(headers) : null, SetMode.IGNORE_NULL)
                  .setSystemMetadata(systemMetadata, SetMode.IGNORE_NULL)
                  .setAspect(genericAspect);

          if (alternateValidation) {
            items.add(ProposedItem.builder().build(mcp, auditStamp, entityRegistry));
          } else {
            if (ChangeType.PATCH == changeType) {
              items.add(
                  PatchItemImpl.builder()
                      .build(
                          mcp, AuditStampUtils.createAuditStamp(actor.toUrnStr()), entityRegistry));
            } else {
              ChangeItemImpl.ChangeItemImplBuilder builder =
                  ChangeItemImpl.builder()
                      .urn(entityUrn)
                      .aspectName(aspectSpec.getName())
                      .changeType(changeType)
                      .auditStamp(auditStamp)
                      .systemMetadata(systemMetadata)
                      .headers(headers)
                      .recordTemplate(
                          GenericRecordUtils.deserializeAspect(
                              ByteString.copyString(
                                  objectMapper.writeValueAsString(jsonNodeAspect),
                                  StandardCharsets.UTF_8),
                              GenericRecordUtils.JSON,
                              aspectSpec));

              items.add(builder.build(opContext.getRetrieverContext().getAspectRetriever()));
            }
          }
        }
      }
    }
    return AspectsBatchImpl.builder()
        .items(items)
        .retrieverContext(opContext.getRetrieverContext())
        .build(opContext);
  }

  @Override
  protected ChangeMCP toUpsertItem(
      @Nonnull AspectRetriever aspectRetriever,
      Urn entityUrn,
      AspectSpec aspectSpec,
      Boolean createIfEntityNotExists,
      Boolean createIfNotExists,
      String jsonAspect,
      Actor actor)
      throws JsonProcessingException {
    JsonNode jsonNode = objectMapper.readTree(jsonAspect);
    String aspectJson = jsonNode.get("value").toString();

    final ChangeType changeType;
    if (Boolean.TRUE.equals(createIfEntityNotExists)) {
      changeType = ChangeType.CREATE_ENTITY;
    } else if (Boolean.TRUE.equals(createIfNotExists)) {
      changeType = ChangeType.CREATE;
    } else {
      changeType = ChangeType.UPSERT;
    }

    SystemMetadata systemMetadata = null;
    if (jsonNode.has("systemMetadata")) {
      systemMetadata =
          SystemMetadataUtils.parseSystemMetadata(
              objectMapper.writeValueAsString(jsonNode.get("systemMetadata")));
    }
    Map<String, String> headers = null;
    if (jsonNode.has("headers")) {
      headers = objectMapper.convertValue(jsonNode.get("headers"), new TypeReference<>() {});
    }

    return ChangeItemImpl.builder()
        .urn(entityUrn)
        .aspectName(aspectSpec.getName())
        .changeType(changeType)
        .auditStamp(AuditStampUtils.createAuditStamp(actor.toUrnStr()))
        .recordTemplate(
            GenericRecordUtils.deserializeAspect(
                ByteString.copyString(aspectJson, StandardCharsets.UTF_8),
                GenericRecordUtils.JSON,
                aspectSpec))
        .systemMetadata(systemMetadata)
        .headers(headers)
        .build(aspectRetriever);
  }
}
