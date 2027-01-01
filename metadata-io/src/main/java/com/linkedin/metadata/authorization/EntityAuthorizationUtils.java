package com.linkedin.metadata.authorization;

import static com.linkedin.metadata.Constants.CHART_ENTITY_NAME;
import static com.linkedin.metadata.Constants.CHART_QUERY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATASET_USAGE_STATISTICS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_JOB_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_TRANSFORM_LOGIC_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DOCUMENT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.GLOBAL_TAGS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.QUERY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VIEW_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.authorization.ApiGroup.ENTITY;
import static com.linkedin.metadata.authorization.ApiOperation.CREATE;
import static com.linkedin.metadata.authorization.ApiOperation.DELETE;
import static com.linkedin.metadata.authorization.ApiOperation.READ;
import static com.linkedin.metadata.authorization.ApiOperation.UPDATE;

import com.datahub.authorization.AuthUtil;
import com.datahub.util.ModelUtils;
import com.datahub.util.RecordUtils;
import com.linkedin.common.DataPlatformInstance;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.authorization.AssertionAuthorizationUtils.AssertionWrite;
import com.linkedin.metadata.authorization.AssertionAuthorizationUtils.AssertionWrites;
import com.linkedin.metadata.browse.BrowseResult;
import com.linkedin.metadata.browse.BrowseResultEntity;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.AutoCompleteEntity;
import com.linkedin.metadata.query.AutoCompleteResult;
import com.linkedin.metadata.search.LineageScrollResult;
import com.linkedin.metadata.search.LineageSearchResult;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.service.DocumentAuthorizationUtils;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.apache.http.HttpStatus;

/**
 * Generic entity authorization facade.
 *
 * <p>Privilege evaluation is shared; activation is not:
 *
 * <ul>
 *   <li>{@link #isAPIAuthorizedEntityUrns} — OpenAPI / Rest.li; active only when REST API
 *       authorization is enabled
 *   <li>{@link #canViewEntity} — shared privilege evaluator (documents bridge-aware, queries
 *       subject-derived). Callers decide activation: View Authorization wrappers for GraphQL
 *       redaction, REST API wrappers for OpenAPI/Rest.li, or unconditional use for explicit GraphQL
 *       document operations
 * </ul>
 *
 * <p>Default API behavior delegates to {@link AuthUtil}. Entity-specific utilities are consulted
 * only when a URN or MCP requires specialized authorization (currently documents; schema field API
 * READ inherits from the parent dataset; query and schema field VIEW are handled on search/view
 * paths).
 */
@Slf4j
public final class EntityAuthorizationUtils {

  private static final Set<ApiOperation> ASSERTION_WRITE_OPERATIONS =
      EnumSet.of(CREATE, UPDATE, DELETE);

  private EntityAuthorizationUtils() {}

  /**
   * Authorizes entity URNs for API surfaces (OpenAPI / RestLi). Activation follows {@code
   * authorization.restApiAuthorization}. Document URNs use document-specific CREATE/UPDATE
   * existence classification and bridge-aware READ. Schema field READ inherits from the parent
   * dataset encoded in the URN (same candidate order as GraphQL VIEW), then falls back to a direct
   * grant on the schema field; other operations on schema fields use {@link AuthUtil}. All other
   * entity types use {@link AuthUtil}.
   *
   * <p>Independent of View Authorization: when REST API auth is enabled, READ is enforced even if
   * view/search access controls are disabled.
   */
  public static boolean isAPIAuthorizedEntityUrns(
      @Nonnull OperationContext opContext,
      @Nonnull ApiOperation apiOperation,
      @Nonnull Collection<Urn> urns) {
    List<Urn> documents =
        urns.stream().filter(DocumentAuthorizationUtils::isDocumentEntity).toList();
    List<Urn> schemaFields =
        urns.stream()
            .filter(urn -> !DocumentAuthorizationUtils.isDocumentEntity(urn))
            .filter(EntityAspectAuthorizationUtils::isSchemaFieldEntity)
            .toList();
    List<Urn> queries =
        urns.stream().filter(EntityAspectAuthorizationUtils::isQueryEntity).toList();
    List<Urn> assertions =
        urns.stream().filter(AssertionAuthorizationUtils::isAssertionEntity).toList();
    List<Urn> others =
        urns.stream()
            .filter(urn -> !DocumentAuthorizationUtils.isDocumentEntity(urn))
            .filter(urn -> !EntityAspectAuthorizationUtils.isSchemaFieldEntity(urn))
            .filter(urn -> !EntityAspectAuthorizationUtils.isQueryEntity(urn))
            .filter(urn -> !AssertionAuthorizationUtils.isAssertionEntity(urn))
            .toList();
    if (!others.isEmpty() && !AuthUtil.isAPIAuthorizedEntityUrns(opContext, apiOperation, others)) {
      return false;
    }
    if (!assertions.isEmpty()
        && !isAPIAuthorizedAssertionUrns(opContext, apiOperation, assertions)) {
      return false;
    }
    if (!schemaFields.isEmpty()
        && !isAPIAuthorizedSchemaFieldUrns(opContext, apiOperation, schemaFields)) {
      return false;
    }
    if (!queries.isEmpty() && !isAPIAuthorizedQueryUrns(opContext, apiOperation, queries)) {
      return false;
    }
    return documents.isEmpty()
        || DocumentAuthorizationUtils.isAPIAuthorizedDocumentUrns(
            opContext, apiOperation, documents);
  }

  /**
   * Authorizes query entity URNs for API surfaces. READ requires {@code VIEW_ENTITY_QUERIES} (or a
   * privilege implying it) on the query's subject datasets via {@link
   * EntityAspectAuthorizationUtils#filterViewableQueryEntities} — active only when REST API
   * authorization is enabled AND query-read authorization is enabled (see {@link
   * EntityAspectAuthorizationUtils#isQueryViewAuthorizationEnabled}); when inactive, no subject
   * lookups are performed. System-auth requests bypass this filtering entirely, as the GraphQL
   * query paths already do. Query entities with no subjects are fail-closed. Other operations use
   * {@link AuthUtil} without inheritance.
   */
  private static boolean isAPIAuthorizedQueryUrns(
      @Nonnull OperationContext opContext,
      @Nonnull ApiOperation apiOperation,
      @Nonnull Collection<Urn> queryUrns) {
    if (queryUrns.isEmpty()) {
      return true;
    }
    if (apiOperation != READ) {
      return AuthUtil.isAPIAuthorizedEntityUrns(opContext, apiOperation, queryUrns);
    }
    return filterAPIAuthorizedQueryUrns(opContext, queryUrns).containsAll(queryUrns);
  }

  /**
   * Filters {@code queryUrns} down to the subset viewable by the actor, per {@link
   * EntityAspectAuthorizationUtils#filterViewableQueryEntities} — same activation conditions as
   * {@link #isAPIAuthorizedQueryUrns} (REST API authorization enabled, query-read authorization
   * enabled, not system auth), returning every urn unfiltered when any of those are inactive. Used
   * by result-set surfaces (search/scroll) that need to keep the queries the actor IS authorized to
   * see rather than rejecting the whole result because it also contains one they aren't — the same
   * all-or-nothing boolean above is correct for single-entity or batch existence-style checks,
   * where a mixed outcome should reasonably deny the caller's specific request.
   */
  @Nonnull
  public static Set<Urn> filterAPIAuthorizedQueryUrns(
      @Nonnull OperationContext opContext, @Nonnull Collection<Urn> queryUrns) {
    if (queryUrns.isEmpty()
        || !AuthUtil.isRestApiAuthorizationEnabled()
        || !EntityAspectAuthorizationUtils.isQueryViewAuthorizationEnabled(opContext)
        || opContext.isSystemAuth()) {
      return new HashSet<>(queryUrns);
    }
    return EntityAspectAuthorizationUtils.filterViewableQueryEntities(
        opContext,
        opContext,
        opContext.getAspectRetriever(),
        queryUrns,
        EntityAspectAuthorizationUtils.requireAllQuerySubjects(opContext));
  }

  /**
   * Authorizes assertion URNs for API surfaces. Writes (CREATE/UPDATE/DELETE) are allowed with the
   * generic privilege on the assertion itself, or, matching the GraphQL assertion mutations, with
   * {@code EDIT_ENTITY_ASSERTIONS} / {@code EDIT_ENTITY} on the persisted asserted entity. Other
   * operations use {@link AuthUtil} without inheritance.
   *
   * <p>Deletes and run events additionally need the asserted-entity privilege even when the
   * assertion-level check passes; {@code AssertionAuthorizationValidator} enforces that in the
   * write path so every API that deletes or ingests reaches it.
   */
  private static boolean isAPIAuthorizedAssertionUrns(
      @Nonnull OperationContext opContext,
      @Nonnull final ApiOperation apiOperation,
      @Nonnull final Collection<Urn> assertionUrns) {
    final boolean authorized =
        AuthUtil.isAPIAuthorizedEntityUrns(opContext, apiOperation, assertionUrns);
    if (authorized
        || !ASSERTION_WRITE_OPERATIONS.contains(apiOperation)
        || !AuthUtil.isRestApiAuthorizationEnabled()) {
      return authorized;
    }
    final Set<Urn> denied =
        assertionUrns.stream()
            .filter(
                urn -> !AuthUtil.isAPIAuthorizedEntityUrns(opContext, apiOperation, List.of(urn)))
            .collect(Collectors.toSet());
    return denied.isEmpty()
        || AssertionAuthorizationUtils.filterAuthorizedViaAssertedEntities(
                opContext, denied, AssertionWrites.NONE)
            .equals(denied);
  }

  /**
   * Authorizes schema field URNs for API surfaces. READ reuses parent-dataset inheritance via
   * {@link EntityAspectAuthorizationUtils#canViewSchemaFieldEntity} when REST API authorization is
   * enabled; other operations use {@link AuthUtil} without inheritance.
   */
  private static boolean isAPIAuthorizedSchemaFieldUrns(
      @Nonnull OperationContext opContext,
      @Nonnull ApiOperation apiOperation,
      @Nonnull Collection<Urn> schemaFieldUrns) {
    if (schemaFieldUrns.isEmpty()) {
      return true;
    }
    if (apiOperation != READ) {
      return AuthUtil.isAPIAuthorizedEntityUrns(opContext, apiOperation, schemaFieldUrns);
    }
    if (!AuthUtil.isRestApiAuthorizationEnabled()) {
      return true;
    }
    return schemaFieldUrns.stream()
        .allMatch(urn -> EntityAspectAuthorizationUtils.canViewSchemaFieldEntity(opContext, urn));
  }

  /**
   * Authorizes MCP ingest. Applies existence-aware CREATE vs EDIT privilege selection for all
   * entity types, seeds proposed domains for domain-scoped create/edit matching, and retains
   * document-specific effective change-type remapping.
   */
  public static List<Pair<MetadataChangeProposal, Integer>> isAPIAuthorizedIngest(
      @Nonnull OperationContext opContext,
      @Nonnull EntityRegistry entityRegistry,
      @Nonnull Collection<MetadataChangeProposal> mcps) {
    if (!AuthUtil.isRestApiAuthorizationEnabled()) {
      return AuthUtil.isAPIAuthorized(opContext, ENTITY, entityRegistry, mcps);
    }

    DomainWriteAuthorizationUtils.seedProposedDomainsFromMcps(opContext, entityRegistry, mcps);
    DataPlatformInstanceWriteAuthorizationUtils.seedProposedInstancesFromMcps(
        opContext, entityRegistry, opContext.getAspectRetriever(), mcps);

    List<Pair<MetadataChangeProposal, Pair<ChangeType, Urn>>> resolvedProposals =
        mcps.stream()
            .map(
                mcp -> {
                  Urn urn = mcp.getEntityUrn();
                  if (urn == null) {
                    urn =
                        EntityKeyUtils.getUrnFromProposal(
                            mcp,
                            entityRegistry.getEntitySpec(mcp.getEntityType()).getKeyAspectSpec());
                  }
                  return Pair.of(mcp, Pair.of(mcp.getChangeType(), urn));
                })
            .toList();

    final AssertionWrites assertionWrites =
        AssertionAuthorizationUtils.collectAssertionWrites(
            resolvedProposals.stream()
                .filter(
                    p -> AssertionAuthorizationUtils.isAssertionEntity(p.getSecond().getSecond()))
                .map(
                    p ->
                        AssertionWrite.fromProposal(
                            opContext, entityRegistry, p.getSecond().getSecond(), p.getFirst()))
                .toList());

    return authorizeResolvedChangeUrns(opContext, resolvedProposals, assertionWrites);
  }

  /**
   * Authorize each change in an AspectsBatch (OpenAPI createEntity path) with existence-aware
   * privileges and proposed-domain seeding.
   */
  public static List<Pair<BatchItem, Integer>> isAPIAuthorizedBatchItems(
      @Nonnull OperationContext opContext, @Nonnull Collection<? extends BatchItem> items) {
    if (!AuthUtil.isRestApiAuthorizationEnabled()) {
      return items.stream().map(item -> Pair.of((BatchItem) item, HttpStatus.SC_OK)).toList();
    }

    List<? extends BatchItem> orderedItems =
        items instanceof List ? (List<? extends BatchItem>) items : List.copyOf(items);
    DomainWriteAuthorizationUtils.seedProposedDomainsForApiAuth(
        opContext, opContext, opContext.getAspectRetriever(), orderedItems);
    DataPlatformInstanceWriteAuthorizationUtils.seedProposedInstancesForApiAuth(
        opContext, opContext.getAspectRetriever(), orderedItems);

    List<Pair<BatchItem, Pair<ChangeType, Urn>>> resolved =
        items.stream()
            .map(item -> Pair.of((BatchItem) item, Pair.of(item.getChangeType(), item.getUrn())))
            .toList();

    final AssertionWrites assertionWrites =
        AssertionAuthorizationUtils.collectAssertionWrites(
            items.stream()
                .filter(item -> AssertionAuthorizationUtils.isAssertionEntity(item.getUrn()))
                .map(AssertionWrite::fromItem)
                .toList());

    return authorizeResolvedChangeUrns(opContext, resolved, assertionWrites);
  }

  /**
   * Authorize whole-entity upserts (legacy Rest.li snapshot ingest) with the same existence-aware
   * CREATE vs EDIT selection as {@link #isAPIAuthorizedIngest}: CREATE privileges only suffice for
   * entities that do not exist yet.
   *
   * <p>Unlike the MCP paths this does not seed proposed domains: no snapshot aspect union includes
   * {@code Domains}, so a snapshot can never propose one. Nor does it include an assertion
   * snapshot, so no assertion writes reach this path. A proposed platform instance is seeded by
   * {@link #isAPIAuthorizedUpsertEntities}.
   */
  public static boolean isAPIAuthorizedUpsertUrns(
      @Nonnull OperationContext opContext, @Nonnull Collection<Urn> urns) {
    if (!AuthUtil.isRestApiAuthorizationEnabled()) {
      return true;
    }
    return authorizeResolvedChangeUrns(
            opContext,
            urns.stream().map(urn -> Pair.of(urn, Pair.of(ChangeType.UPSERT, urn))).toList(),
            AssertionWrites.NONE)
        .stream()
        .allMatch(result -> result.getSecond() == HttpStatus.SC_OK);
  }

  /**
   * Authorize whole-entity upserts from snapshots (legacy Rest.li snapshot ingest). Snapshots can
   * carry a {@code dataPlatformInstance}, so an entity without a stored instance is matched against
   * the proposed one, as on the MCP paths.
   */
  public static boolean isAPIAuthorizedUpsertEntities(
      @Nonnull OperationContext opContext, @Nonnull Collection<Snapshot> snapshots) {
    List<Urn> urns =
        snapshots.stream().map(ModelUtils::getUrnFromSnapshotUnion).collect(Collectors.toList());
    if (AuthUtil.isRestApiAuthorizationEnabled()) {
      // Each snapshot is ingested in its own transaction. A URN that appears in several snapshots
      // is not seeded: another snapshot for it could commit without the instance.
      Set<Urn> repeated =
          urns.stream()
              .filter(urn -> Collections.frequency(urns, urn) > 1)
              .collect(Collectors.toSet());
      Map<Urn, DataPlatformInstance> proposed = new HashMap<>();
      for (Snapshot snapshot : snapshots) {
        if (repeated.contains(ModelUtils.getUrnFromSnapshotUnion(snapshot))) {
          continue;
        }
        ModelUtils.getAspectsFromSnapshot(RecordUtils.getSelectedRecordTemplateFromUnion(snapshot))
            .stream()
            .filter(DataPlatformInstance.class::isInstance)
            .map(DataPlatformInstance.class::cast)
            .forEach(
                instance -> proposed.put(ModelUtils.getUrnFromSnapshotUnion(snapshot), instance));
      }
      DataPlatformInstanceWriteAuthorizationUtils.seedProposedInstances(
          opContext, opContext.getAspectRetriever(), proposed);
    }
    return isAPIAuthorizedUpsertUrns(opContext, urns);
  }

  private static <T> List<Pair<T, Integer>> authorizeResolvedChangeUrns(
      @Nonnull OperationContext opContext,
      @Nonnull final List<Pair<T, Pair<ChangeType, Urn>>> resolved,
      @Nonnull final AssertionWrites assertionWrites) {

    Set<Urn> allUrns =
        resolved.stream().map(pair -> pair.getSecond().getSecond()).collect(Collectors.toSet());
    Map<Urn, Boolean> entityExists =
        allUrns.isEmpty()
            ? Map.of()
            : opContext.getAspectRetriever().entityExists(opContext, allUrns);

    Map<Pair<ChangeType, Urn>, Pair<ChangeType, Urn>> effectiveAuthorizationKeys =
        resolved.stream()
            .map(Pair::getSecond)
            .distinct()
            .collect(
                Collectors.toMap(
                    changeUrn -> changeUrn,
                    changeUrn ->
                        DocumentAuthorizationUtils.isDocumentEntity(changeUrn.getSecond())
                            ? DocumentAuthorizationUtils.effectiveDocumentIngestAuthorizationKey(
                                changeUrn.getFirst(),
                                changeUrn.getSecond(),
                                entityExists.getOrDefault(changeUrn.getSecond(), false))
                            : changeUrn));

    Map<Pair<ChangeType, Urn>, Integer> authorizationResults =
        new HashMap<>(
            AuthUtil.isAPIAuthorizedUrns(
                opContext, ENTITY, Set.copyOf(effectiveAuthorizationKeys.values()), entityExists));

    // Assertion writes denied on the assertion itself fall back to the asserted entity rule.
    final Set<Urn> deniedAssertions =
        authorizationResults.entrySet().stream()
            .filter(e -> e.getValue() == HttpStatus.SC_FORBIDDEN)
            .map(e -> e.getKey().getSecond())
            .filter(AssertionAuthorizationUtils::isAssertionEntity)
            .collect(Collectors.toSet());
    final Set<Urn> allowedAssertions =
        deniedAssertions.isEmpty()
            ? Set.of()
            : AssertionAuthorizationUtils.filterAuthorizedViaAssertedEntities(
                opContext, deniedAssertions, assertionWrites);
    if (!allowedAssertions.isEmpty()) {
      authorizationResults.replaceAll(
          (key, status) ->
              status == HttpStatus.SC_FORBIDDEN && allowedAssertions.contains(key.getSecond())
                  ? HttpStatus.SC_OK
                  : status);
    }

    return resolved.stream()
        .map(
            proposal -> {
              int status =
                  authorizationResults.getOrDefault(
                      effectiveAuthorizationKeys.get(proposal.getSecond()),
                      HttpStatus.SC_INTERNAL_SERVER_ERROR);
              String aspectName = aspectName(proposal.getFirst());
              if (isSubResourceCheckedAspect(aspectName)) {
                status =
                    coarseSubResourceStatus(
                        opContext,
                        proposal.getSecond().getFirst(),
                        proposal.getSecond().getSecond(),
                        aspectName,
                        entityExists);
                // Managing an assertion through its asserted entities covers its structured
                // properties; StructuredPropertyPrivilegeConstraintsValidator makes the precise
                // check against the stored targets.
                if (status == HttpStatus.SC_FORBIDDEN
                    && STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectName)
                    && allowedAssertions.contains(proposal.getSecond().getSecond())) {
                  status = HttpStatus.SC_OK;
                }
              }
              return Pair.of(proposal.getFirst(), status);
            })
        .toList();
  }

  /**
   * Aspects that hold only the sub-resource their validator checks. The gate accepts the same
   * privilege set and a wildcard sub-resource, so a policy with a list is not rejected before the
   * validator sees the diff. The validator then applies the list to the real URNs.
   *
   * <p>{@code schemaMetadata} and {@code editableSchemaMetadata} are excluded on purpose: they hold
   * more than tags, so they keep the entity privilege check. A column tag privilege alone must not
   * admit a write to them.
   */
  private static boolean isSubResourceCheckedAspect(@Nullable String aspectName) {
    return STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectName)
        || GLOBAL_TAGS_ASPECT_NAME.equals(aspectName);
  }

  @Nullable
  private static String aspectName(@Nonnull Object item) {
    if (item instanceof MetadataChangeProposal mcp) {
      return mcp.getAspectName();
    }
    if (item instanceof BatchItem batchItem) {
      return batchItem.getAspectName();
    }
    return null;
  }

  private static int coarseSubResourceStatus(
      @Nonnull OperationContext opContext,
      @Nonnull ChangeType changeType,
      @Nonnull Urn urn,
      @Nonnull String aspectName,
      @Nullable Map<Urn, Boolean> entityExists) {
    // A missing answer is not "does not exist". Treating it as a create would let Create Entity
    // authorize a property or tag write on an entity that may already exist.
    if (AuthUtil.subResourceWriteOperationNeedsExistence(changeType, urn)
        && (entityExists == null || entityExists.get(urn) == null)) {
      return HttpStatus.SC_FORBIDDEN;
    }
    boolean exists = entityExists != null && Boolean.TRUE.equals(entityExists.get(urn));
    return AuthUtil.isCoarseSubResourceWriteAuthorized(
            opContext, changeType, urn, aspectName, exists)
        ? HttpStatus.SC_OK
        : HttpStatus.SC_FORBIDDEN;
  }

  /**
   * Entity-type gate used before search operations. Entity types that authorize only at the result
   * level (currently documents) are deferred; remaining types use {@link AuthUtil}.
   */
  public static boolean isAPIAuthorizedSearchEntityTypes(
      @Nonnull OperationContext opContext, @Nonnull Collection<String> entityTypes) {
    List<String> typeLevelEntityTypes =
        entityTypes.stream()
            .map(type -> canonicalEntityType(opContext, type))
            .filter(type -> !DOCUMENT_ENTITY_NAME.equals(type))
            .toList();
    return typeLevelEntityTypes.isEmpty()
        || AuthUtil.isAPIAuthorizedEntityType(opContext, READ, typeLevelEntityTypes);
  }

  /**
   * Narrows a default entity-type list, used when the caller named no types, to the types that pass
   * {@link #isAPIAuthorizedSearchEntityTypes}. One type the caller may not read (a secret, say)
   * must not deny a search across everything else. A caller that names types explicitly still goes
   * through {@link #isAPIAuthorizedSearchEntityTypes} and is denied for any unreadable type.
   *
   * <p>The names are returned as given, in order. An empty result means the caller may read none of
   * them: callers must return an empty result, since an empty type list means "every type" to the
   * search service.
   */
  @Nonnull
  public static List<String> filterAPIAuthorizedSearchEntityTypes(
      @Nonnull OperationContext opContext, @Nonnull Collection<String> entityTypes) {
    return entityTypes.stream()
        .filter(type -> isAPIAuthorizedSearchEntityTypes(opContext, List.of(type)))
        .toList();
  }

  /**
   * The search service works with lower-cased entity names, while the per-type privilege map is
   * keyed by the registry's name. Without this a lower-cased restricted type would be checked
   * against the default entity privileges.
   */
  @Nonnull
  private static String canonicalEntityType(
      @Nonnull OperationContext opContext, @Nonnull String entityType) {
    EntityRegistry entityRegistry = opContext.getEntityRegistry();
    if (entityRegistry == null) {
      return entityType;
    }
    return entityRegistry.findEntitySpec(entityType).map(EntitySpec::getName).orElse(entityType);
  }

  /**
   * Type-level gate used before write request bodies have been converted to URNs. Documents are
   * deferred to {@link #isAPIAuthorizedEntityUrns}: their required operation depends on existence,
   * so an early CREATE or UPDATE check can require both privileges for a single write.
   */
  public static boolean isAPIAuthorizedWriteEntityTypes(
      @Nonnull OperationContext opContext,
      @Nonnull ApiOperation apiOperation,
      @Nonnull Collection<String> entityTypes) {
    List<String> typeLevelEntityTypes =
        entityTypes.stream().filter(type -> !DOCUMENT_ENTITY_NAME.equals(type)).toList();
    return typeLevelEntityTypes.isEmpty()
        || AuthUtil.isAPIAuthorizedEntityType(opContext, apiOperation, typeLevelEntityTypes);
  }

  public static boolean isAPIAuthorizedResult(
      @Nonnull OperationContext opContext, @Nonnull SearchResult result) {
    return isAPIAuthorizedEntityUrns(
        opContext,
        READ,
        result.getEntities().stream().map(SearchEntity::getEntity).collect(Collectors.toList()));
  }

  public static boolean isAPIAuthorizedResult(
      @Nonnull OperationContext opContext, @Nonnull ScrollResult result) {
    return isAPIAuthorizedEntityUrns(
        opContext,
        READ,
        result.getEntities().stream().map(SearchEntity::getEntity).collect(Collectors.toList()));
  }

  public static boolean isAPIAuthorizedResult(
      @Nonnull OperationContext opContext, @Nonnull AutoCompleteResult result) {
    return isAPIAuthorizedEntityUrns(
        opContext,
        READ,
        result.getEntities().stream().map(AutoCompleteEntity::getUrn).collect(Collectors.toList()));
  }

  public static boolean isAPIAuthorizedResult(
      @Nonnull OperationContext opContext, @Nonnull BrowseResult result) {
    return isAPIAuthorizedEntityUrns(
        opContext,
        READ,
        result.getEntities().stream().map(BrowseResultEntity::getUrn).collect(Collectors.toList()));
  }

  public static boolean isAPIAuthorizedResult(
      @Nonnull OperationContext opContext, @Nonnull LineageSearchResult result) {
    return isAPIAuthorizedEntityUrns(
        opContext,
        READ,
        result.getEntities().stream()
            .map(entity -> entity.getEntity())
            .collect(Collectors.toList()));
  }

  public static boolean isAPIAuthorizedResult(
      @Nonnull OperationContext opContext, @Nonnull LineageScrollResult result) {
    return isAPIAuthorizedEntityUrns(
        opContext,
        READ,
        result.getEntities().stream()
            .map(entity -> entity.getEntity())
            .collect(Collectors.toList()));
  }

  /**
   * Whether {@code aspectName} on {@code entityUrn} carries SQL text ({@code viewProperties} on
   * datasets, {@code dataTransformLogic} on data jobs, {@code chartQuery} on charts — the same
   * fields GraphQL's {@code DatasetMapper}/{@code VersionedDatasetMapper}/{@code
   * DataTransformLogicMapper}/{@code ChartMapper} withhold) that the actor lacks {@link
   * EntityAspectAuthorizationUtils#canViewQueriesOnEntity} to see. OpenAPI (v1/v2/v3) and Rest.li
   * entity-read surfaces serialize aspect content generically — there is no per-field mapper the
   * way GraphQL has — so every one of them must consult this for these aspect names specifically
   * before including them in a response, withholding the whole aspect (coarser than GraphQL's
   * field-level redaction, which keeps non-SQL fields like {@code materialized}/{@code language} or
   * {@code type} visible) rather than not at all.
   */
  public static boolean isQuerySqlAspectRestricted(
      @Nonnull OperationContext opContext, @Nonnull Urn entityUrn, @Nonnull String aspectName) {
    boolean isSqlBearingAspect =
        (DATASET_ENTITY_NAME.equals(entityUrn.getEntityType())
                && VIEW_PROPERTIES_ASPECT_NAME.equals(aspectName))
            || (DATA_JOB_ENTITY_NAME.equals(entityUrn.getEntityType())
                && DATA_TRANSFORM_LOGIC_ASPECT_NAME.equals(aspectName))
            || (CHART_ENTITY_NAME.equals(entityUrn.getEntityType())
                && CHART_QUERY_ASPECT_NAME.equals(aspectName));
    return isSqlBearingAspect
        && !EntityAspectAuthorizationUtils.canViewQueriesOnEntity(opContext, entityUrn);
  }

  /**
   * Removes SQL-bearing aspects (per {@link #isQuerySqlAspectRestricted}) from {@code responses} in
   * place — the shared redaction step for OpenAPI/Rest.li surfaces that fetch full {@link
   * EntityResponse} objects (v1 {@code EntitiesController}, Rest.li {@code EntityV2Resource});
   * surfaces that build a generic per-aspect map directly (v2/v3 {@code EntityController}) call
   * {@link #isQuerySqlAspectRestricted} themselves against their own map shape.
   */
  public static void completelyRedactUnauthorizedQuerySqlAspects(
      @Nonnull OperationContext opContext, @Nonnull Map<Urn, EntityResponse> responses) {
    for (Map.Entry<Urn, EntityResponse> entry : responses.entrySet()) {
      Urn urn = entry.getKey();
      EnvelopedAspectMap aspects = entry.getValue().getAspects();
      if (aspects == null) {
        continue;
      }
      for (String aspectName :
          List.of(
              VIEW_PROPERTIES_ASPECT_NAME,
              DATA_TRANSFORM_LOGIC_ASPECT_NAME,
              CHART_QUERY_ASPECT_NAME)) {
        if (aspects.containsKey(aspectName)
            && isQuerySqlAspectRestricted(opContext, urn, aspectName)) {
          aspects.remove(aspectName);
        }
      }
    }
  }

  /**
   * Whether {@code topSqlQueries} within a raw {@code datasetUsageStatistics} timeseries aspect for
   * {@code entityUrn} must be withheld from the actor. Unlike {@link #isQuerySqlAspectRestricted},
   * this only ever restricts one field within the aspect — the numeric usage counts alongside it
   * are never privilege-gated — so callers strip just that field (via {@link
   * #stripTopSqlQueriesFromRawAspect}) rather than dropping the whole aspect.
   */
  public static boolean isTopSqlQueriesFieldRestricted(
      @Nonnull OperationContext opContext, @Nonnull Urn entityUrn, @Nonnull String aspectName) {
    return DATASET_ENTITY_NAME.equals(entityUrn.getEntityType())
        && DATASET_USAGE_STATISTICS_ASPECT_NAME.equals(aspectName)
        && EntityAspectAuthorizationUtils.isTopSqlQueriesRestricted(opContext, entityUrn);
  }

  /**
   * Removes {@code topSqlQueries} in place from a raw {@code datasetUsageStatistics} aspect map
   * when {@link #isTopSqlQueriesFieldRestricted} — the generic-read counterpart to {@code
   * UsageStats#stripTopSqlQueriesIfRestricted}, for surfaces (v3 {@code EntityController}'s
   * timeseries branch, GraphQL's raw-aspect resolver, OpenAPI v2 {@code TimeseriesController}) that
   * already hold the aspect as a live map — a Pegasus {@link DataMap} (itself a {@code Map<String,
   * Object>}) or, for the Elasticsearch-backed OpenAPI v2 path, the plain {@code Map<String,
   * Object>} parsed straight from the search hit's source — rather than {@link
   * com.linkedin.mxe.GenericAspect}-serialized bytes.
   */
  public static void stripTopSqlQueriesFromRawAspect(
      @Nonnull OperationContext opContext,
      @Nonnull Urn entityUrn,
      @Nonnull String aspectName,
      @Nonnull Map<String, Object> aspectValue) {
    if (isTopSqlQueriesFieldRestricted(opContext, entityUrn, aspectName)) {
      aspectValue.remove("topSqlQueries");
    }
  }

  /**
   * {@link #stripTopSqlQueriesFromRawAspect}'s counterpart for surfaces (Rest.li {@code
   * AspectResource#getTimeseriesAspectValues}, OpenAPI v2 {@code TimeseriesController}) that carry
   * timeseries aspect values as {@link com.linkedin.mxe.GenericAspect}-serialized bytes rather than
   * a live DataMap: deserializes, strips the field if restricted, and re-serializes back onto
   * {@code envelopedAspect} in place. A no-op re-serialization when nothing was stripped is
   * accepted for simplicity, since this only ever runs for {@code datasetUsageStatistics} values.
   */
  public static void stripTopSqlQueriesFromEnvelopedAspect(
      @Nonnull OperationContext opContext,
      @Nonnull Urn entityUrn,
      @Nonnull String aspectName,
      @Nonnull com.linkedin.metadata.aspect.EnvelopedAspect envelopedAspect) {
    if (!isTopSqlQueriesFieldRestricted(opContext, entityUrn, aspectName)) {
      return;
    }
    final com.linkedin.mxe.GenericAspect generic = envelopedAspect.getAspect();
    final com.linkedin.dataset.DatasetUsageStatistics stats =
        com.linkedin.metadata.utils.GenericRecordUtils.deserializeAspect(
            generic.getValue(),
            generic.getContentType(),
            com.linkedin.dataset.DatasetUsageStatistics.class);
    stats.data().remove("topSqlQueries");
    envelopedAspect.setAspect(
        com.linkedin.metadata.utils.GenericRecordUtils.serializeAspect(stats));
  }

  /**
   * Shared entity VIEW privilege evaluator. Not gated by View Authorization or REST API
   * authorization flags — callers wrap this when they need those activation switches.
   *
   * <p>Query entities inherit from subjects; schema fields inherit from their containing dataset;
   * documents use bridge-aware document VIEW; all others use {@link AuthUtil}.
   */
  public static boolean canViewEntity(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    if (QUERY_ENTITY_NAME.equals(urn.getEntityType())) {
      return EntityAspectAuthorizationUtils.canViewQueryEntity(
          opContext,
          opContext,
          opContext.getAspectRetriever(),
          urn,
          EntityAspectAuthorizationUtils.requireAllQuerySubjects(opContext));
    }
    if (DOCUMENT_ENTITY_NAME.equals(urn.getEntityType())) {
      return DocumentAuthorizationUtils.canViewDocumentEntity(opContext, urn);
    }
    if (SCHEMA_FIELD_ENTITY_NAME.equals(urn.getEntityType())) {
      return EntityAspectAuthorizationUtils.canViewSchemaFieldEntity(opContext, urn);
    }
    return AuthUtil.canViewEntity(opContext, urn);
  }
}
