package com.linkedin.metadata.entity;

import static com.linkedin.metadata.search.utils.QueryUtils.*;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.datahub.util.RecordUtils;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Forms;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.file.BucketStorageLocation;
import com.linkedin.file.DataHubFileInfo;
import com.linkedin.form.FormInfo;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.aspect.models.graph.RelatedEntity;
import com.linkedin.metadata.aspect.plugins.validation.WriteRejectedException;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.extractor.FieldExtractor;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.run.DeleteReferencesResponse;
import com.linkedin.metadata.run.RelatedAspect;
import com.linkedin.metadata.run.RelatedAspectArray;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.service.AssertionService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.CascadeOperationContext;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.metadata.utils.objectstorage.ObjectStorageClient;
import com.linkedin.metadata.utils.objectstorage.ObjectStorageReference;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class DeleteEntityService {

  /** Cascade outcome for a reference that stays because its referrer's entity type is unknown. */
  static final String UNKNOWN_REFERENCE_LEFT_OUTCOME = "unknown_reference_left";

  private final EntityService<?> _entityService;
  private final GraphService _graphService;
  private final EntitySearchService _searchService;
  @Nullable private final ObjectStorageClient _objectStorageClient;
  @Nullable private final MetricUtils _metricUtils;
  private final boolean _conditionalReferenceWrites;
  private final int _conditionalWriteLimit;
  private final int _dependentDeleteLimit;
  private final boolean _deleteDependentsEnabled;
  private final boolean _deleteColumnsEnabled;
  @Nullable private final FormReferenceRejections _formReferenceRejections;

  /** Per target entity type, the relationships whose source is deleted with the target. */
  private final Map<String, Set<String>> _dependentRelationships = new ConcurrentHashMap<>();

  private static final Integer BATCH_SIZE = 1000;
  private static final String SCROLL_KEEP_ALIVE = "5m";

  /** The assertion index field holding {@code assertionInfo.entityUrn}, the entity it asserts. */
  private static final String ASSERTED_ENTITY_FIELD = "entity";

  /**
   * Builds the service. Unset, {@code conditionalReferenceWrites} is off, {@code
   * conditionalWriteLimit} is 3, {@code dependentDeleteLimit} is 100 and {@code
   * deleteDependentsEnabled} is on and {@code deleteColumnsEnabled} is off: the defaults of the
   * configuration keys.
   */
  public static class DeleteEntityServiceBuilder {
    private int conditionalWriteLimit = 3;
    private int dependentDeleteLimit = 100;
    private boolean deleteDependentsEnabled = true;
    private boolean deleteColumnsEnabled = false;
  }

  /**
   * @param conditionalReferenceWrites when true, a graph reference is removed from an aspect only
   *     if that aspect is still at the version it was read at, so an edit made to it meanwhile is
   *     kept rather than overwritten
   * @param conditionalWriteLimit writes of one reference removal, the first included, before its
   *     failure is reported; at least 1
   * @param dependentDeleteLimit most entities a hard delete inside a request deletes because they
   *     depend on the deleted entity ({@code hardDelete.dependents-in-request-limit}); at least 0
   * @param deleteDependentsEnabled {@code hardDelete.delete-dependents-enabled}; when false, an
   *     entity is never deleted because the entity it depends on was deleted
   * @param deleteColumnsEnabled {@code hardDelete.delete-columns-enabled}; when true, a
   *     hard-deleted dataset's column entities are deleted with it
   * @param formReferenceRejections classifies a rejected removal of a deleted form from an asset;
   *     required with {@code conditionalReferenceWrites}
   */
  @Builder
  public DeleteEntityService(
      EntityService<?> entityService,
      GraphService graphService,
      EntitySearchService searchService,
      @Nullable ObjectStorageClient objectStorageClient,
      @Nullable MetricUtils metricUtils,
      final boolean conditionalReferenceWrites,
      final int conditionalWriteLimit,
      final int dependentDeleteLimit,
      final boolean deleteDependentsEnabled,
      final boolean deleteColumnsEnabled,
      @Nullable final FormReferenceRejections formReferenceRejections) {
    if (conditionalWriteLimit < 1) {
      throw new IllegalArgumentException(
          "conditionalWriteLimit must be at least 1, got " + conditionalWriteLimit);
    }
    if (dependentDeleteLimit < 0) {
      throw new IllegalArgumentException(
          "dependentDeleteLimit must be at least 0, got " + dependentDeleteLimit);
    }
    if (conditionalReferenceWrites && formReferenceRejections == null) {
      throw new IllegalArgumentException(
          "formReferenceRejections is required with conditionalReferenceWrites");
    }
    _entityService = entityService;
    _graphService = graphService;
    _searchService = searchService;
    _objectStorageClient = objectStorageClient;
    _metricUtils = metricUtils;
    _conditionalReferenceWrites = conditionalReferenceWrites;
    _conditionalWriteLimit = conditionalWriteLimit;
    _dependentDeleteLimit = dependentDeleteLimit;
    _deleteDependentsEnabled = deleteDependentsEnabled;
    _deleteColumnsEnabled = deleteColumnsEnabled;
    _formReferenceRejections = formReferenceRejections;
    log.info(
        "Hard delete dependents enabled={}, columns enabled={}",
        deleteDependentsEnabled,
        deleteColumnsEnabled);
  }

  /**
   * Public endpoint that deletes references to a given urn across DataHub's metadata graph. This is
   * the entrypoint for addressing dangling pointers whenever a user deletes some entity.
   *
   * @param urn The urn for which to delete references in DataHub's metadata graph.
   * @param dryRun Specifies if the delete logic should be executed to conclusion or if the caller
   *     simply wants a preview of the response.
   * @return A {@link DeleteReferencesResponse} instance detailing the response of deleting
   *     references to the provided urn.
   */
  public DeleteReferencesResponse deleteReferencesTo(
      @Nonnull OperationContext opContext, final Urn urn, final boolean dryRun) {
    return deleteReferencesTo(opContext, urn, dryRun, null);
  }

  /**
   * Removes the graph references other entities hold to {@code urn}, one page at a time. The page
   * is discarded once its references are removed, so the referrers are not held as one list. A
   * referrer that depends on {@code urn} is left untouched: the hard delete deletes it with {@code
   * urn} ({@link HardDeleteService}). The entity itself is left in place; a caller deletes it after
   * this returns, while the edges are still the ones this read.
   */
  public void deleteGraphReferences(@Nonnull OperationContext opContext, @Nonnull final Urn urn) {
    try (CascadeOperationContext cascade =
        CascadeOperationContext.begin(_metricUtils, "deleteGraphReferences", urn, -1)) {
      RelatedEntitiesScrollResult scrollResult =
          scrollGraphReferrers(opContext, urn, ImmutableSet.of(), null, BATCH_SIZE);
      int totalProcessed = 0;
      final Map<String, Integer> unknownReferencesLeft = new TreeMap<>();
      while (true) {
        if (!scrollResult.getEntities().isEmpty()) {
          log.info(
              "Processing batch of {} graph references (total processed: {}, total: {})",
              scrollResult.getEntities().size(),
              totalProcessed,
              scrollResult.getNumResults());
          for (RelatedEntities entity : scrollResult.getEntities()) {
            deleteReference(opContext, urn, entity, cascade, unknownReferencesLeft);
            cascade.recordEntityProcessed();
          }
          totalProcessed += scrollResult.getEntities().size();
        }
        final String nextScrollId = scrollResult.getScrollId();
        if (nextScrollId == null) {
          break;
        }
        scrollResult =
            scrollGraphReferrers(opContext, urn, ImmutableSet.of(), nextScrollId, BATCH_SIZE);
      }
      log.info(
          "Graph reference cleanup complete for {}: {} references processed", urn, totalProcessed);
      warnIfUnknownReferencesLeft(urn, unknownReferencesLeft);
    }
  }

  /**
   * The entities that may depend on {@code target}: those holding a graph edge to it through a
   * relationship marked {@code deleteWithDestination}, read now. When {@code target} is gone (a
   * retry after its key delete, which drops those edges, or the references of a gone entity), the
   * assertions whose index names it as the entity they assert are read as well. Pages, of at most
   * {@code atLeast}, are read until {@code atLeast} are found or there are no more, so a caller
   * that only needs to know whether there are more than a limit passes the limit plus one, and
   * {@link Integer#MAX_VALUE} reads every page. A caller checks each one with {@link #isDependent}
   * before deleting it. With the switch off, or for a target type that no such relationship points
   * at, it is empty and nothing is read.
   */
  @Nonnull
  public List<Urn> findDependents(
      @Nonnull final OperationContext opContext, @Nonnull final Urn target, final int atLeast) {
    final Set<String> relationships = dependentRelationshipNames(opContext, target.getEntityType());
    if (relationships.isEmpty()) {
      return List.of();
    }
    final int pageSize = Math.max(1, Math.min(BATCH_SIZE, atLeast));
    final Set<Urn> found = new LinkedHashSet<>();
    String scrollId = null;
    do {
      final RelatedEntitiesScrollResult page =
          scrollGraphReferrers(opContext, target, relationships, scrollId, pageSize);
      page.getEntities().forEach(referrer -> found.add(UrnUtils.getUrn(referrer.getUrn())));
      scrollId = page.getScrollId();
    } while (scrollId != null && found.size() < atLeast);
    if (scrollId != null) {
      // Stopped early: the scroll, and a point-in-time it opened, are not continued.
      _graphService.closeRelatedEntitiesScroll(opContext, scrollId);
    }
    if (found.size() < atLeast && !_entityService.exists(opContext, target, true)) {
      // shortcut: only assertions are found from their own side, the one dependent type today; a
      // new deleteWithDestination source needs its target in its index to be found here too.
      final OperationContext searchContext =
          opContext.withSearchFlags(flags -> flags.setSkipCache(true).setIncludeSoftDeleted(true));
      final Filter asserting = newFilter(ASSERTED_ENTITY_FIELD, target.toString());
      if (atLeast <= BATCH_SIZE) {
        // One page of distinct hits is enough, read without a scroll so none is left open (the
        // graph read above closes its own).
        _searchService
            .filter(searchContext, Constants.ASSERTION_ENTITY_NAME, asserting, null, 0, atLeast)
            .getEntities()
            .forEach(hit -> found.add(hit.getEntity()));
      } else {
        // shortcut: a bounded read above BATCH_SIZE that stops early leaves its scroll open until
        // SCROLL_KEEP_ALIVE; close it once the search service can close a scroll.
        String searchScrollId = null;
        do {
          final ScrollResult page =
              _searchService.structuredScroll(
                  searchContext,
                  List.of(Constants.ASSERTION_ENTITY_NAME),
                  "*",
                  asserting,
                  null,
                  searchScrollId,
                  SCROLL_KEEP_ALIVE,
                  pageSize);
          page.getEntities().forEach(hit -> found.add(hit.getEntity()));
          searchScrollId = page.getScrollId();
        } while (searchScrollId != null && found.size() < atLeast);
      }
    }
    return List.copyOf(found);
  }

  /**
   * The relationships marked {@code deleteWithDestination} that point at {@code targetType}: an
   * entity holding one of them to a deleted entity of that type is deleted with it. Empty when none
   * does, or when the switch is off. Read from the entity registry once per type.
   */
  @Nonnull
  public Set<String> dependentRelationshipNames(
      @Nonnull final OperationContext opContext, @Nonnull final String targetType) {
    if (!_deleteDependentsEnabled) {
      return Set.of();
    }
    return _dependentRelationships.computeIfAbsent(
        targetType, type -> dependentRelationships(opContext, type));
  }

  private static Set<String> dependentRelationships(
      @Nonnull final OperationContext opContext, @Nonnull final String targetType) {
    return opContext.getEntityRegistry().getEntitySpecs().values().stream()
        .flatMap(entitySpec -> entitySpec.getAspectSpecMap().values().stream())
        .flatMap(aspectSpec -> aspectSpec.getRelationshipFieldSpecs().stream())
        .filter(
            field ->
                field.getRelationshipAnnotation().isDeleteWithDestination()
                    && field.getValidDestinationTypes().contains(targetType))
        .map(RelationshipFieldSpec::getRelationshipName)
        .collect(Collectors.toUnmodifiableSet());
  }

  /** {@code hardDelete.delete-dependents-enabled}. */
  public boolean isDeleteDependentsEnabled() {
    return _deleteDependentsEnabled;
  }

  /**
   * True when a hard delete of {@code urn} deletes its column entities too: with {@code
   * hardDelete.delete-columns-enabled} on, and always for a version snapshot. The switch protects
   * what users add to a dataset's columns; a snapshot's column copies are read-only.
   */
  public boolean deletesColumnsOf(@Nonnull OperationContext opContext, @Nonnull final Urn urn) {
    return _deleteColumnsEnabled || isVersionSnapshot(opContext, urn);
  }

  /** {@code hardDelete.dependents-in-request-limit}. */
  public int getDependentDeleteLimit() {
    return _dependentDeleteLimit;
  }

  /**
   * Whether {@code candidate}, as stored now, depends on {@code target}: one of its aspects names
   * {@code target} in a field marked {@code deleteWithDestination}. False when it no longer exists,
   * or the switch is off.
   */
  public boolean isDependent(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn target,
      @Nonnull final Urn candidate) {
    if (!_deleteDependentsEnabled) {
      return false;
    }
    final Optional<EntitySpec> entitySpec =
        handling().entitySpecForData(opContext.getEntityRegistry(), candidate.getEntityType());
    if (entitySpec.isEmpty()) {
      return false;
    }
    final Map<String, AspectSpec> aspectSpecs =
        entitySpec.get().getAspectSpecMap().entrySet().stream()
            .filter(entry -> !deleteWithDestinationNames(entry.getValue()).isEmpty())
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    if (aspectSpecs.isEmpty()) {
      return false;
    }
    return getAspectsReferringTo(
            opContext.withReadPreference(ReadPreference.PRIMARY), candidate, aspectSpecs)
        .anyMatch(
            aspect -> {
              final AspectSpec spec = aspectSpecs.get(aspect.getName());
              return deleteWithDestinationNames(spec).stream()
                  .anyMatch(name -> namesAsDependent(target, name, spec, aspect.getValue()));
            });
  }

  private static Set<String> deleteWithDestinationNames(@Nonnull final AspectSpec spec) {
    return spec.getRelationshipFieldSpecs().stream()
        .filter(field -> field.getRelationshipAnnotation().isDeleteWithDestination())
        .map(RelationshipFieldSpec::getRelationshipName)
        .collect(Collectors.toSet());
  }

  /**
   * Whether {@code aspectAsRead} names {@code target} in a field of {@code relationshipType} marked
   * {@code deleteWithDestination}. Decided on the aspect as read: the copy with the reference
   * removed no longer names it. An assertion must also assert {@code target}.
   */
  private boolean namesAsDependent(
      @Nonnull final Urn target,
      @Nonnull final String relationshipType,
      @Nonnull final AspectSpec spec,
      @Nonnull final Aspect aspectAsRead) {
    if (!_deleteDependentsEnabled) {
      return false;
    }
    final List<RelationshipFieldSpec> fields =
        spec.getRelationshipFieldSpecs().stream()
            .filter(
                field ->
                    field.getRelationshipAnnotation().getName().equals(relationshipType)
                        && field.getRelationshipAnnotation().isDeleteWithDestination())
            .collect(Collectors.toList());
    if (fields.isEmpty()) {
      return false;
    }
    // FieldExtractor reads a typed record; a raw Aspect fails.
    final RecordTemplate record =
        RecordUtils.toRecordTemplate(spec.getDataTemplateClass(), aspectAsRead.data());
    final String targetUrn = target.toString();
    final boolean named =
        FieldExtractor.extractFields(record, fields).values().stream()
            .flatMap(List::stream)
            .anyMatch(value -> targetUrn.equals(value.toString()));
    // An assertion whose entityUrn names another entity belongs to that entity: deleting this
    // target must not delete it, whatever else it references.
    return named
        && (!(record instanceof AssertionInfo assertionInfo)
            || target.equals(AssertionService.getAsserteeUrn(assertionInfo)));
  }

  /**
   * How many entities hold a graph reference to {@code urn}: the total on the first scroll page,
   * which both stores report. One hit is requested, and that scroll is closed, including a
   * point-in-time it opened, because the caller does not continue it.
   */
  public int countGraphReferrers(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    final RelatedEntitiesScrollResult page =
        scrollGraphReferrers(opContext, urn, ImmutableSet.of(), null, 1);
    _graphService.closeRelatedEntitiesScroll(opContext, page.getScrollId());
    return page.getNumResults();
  }

  /**
   * Up to {@code max} of the entities that hold a graph reference to {@code urn}, in the order the
   * graph returns them, for a caller that leaves the rest behind and wants to say where to look.
   * One page is read and its scroll is closed, as in {@link #countGraphReferrers}. It reads the
   * edges as they are now, so a caller reads it before the key delete drops them.
   */
  @Nonnull
  public List<RelatedEntity> sampleGraphReferrers(
      @Nonnull final OperationContext opContext, @Nonnull final Urn urn, final int max) {
    final RelatedEntitiesScrollResult page =
        scrollGraphReferrers(opContext, urn, ImmutableSet.of(), null, max);
    _graphService.closeRelatedEntitiesScroll(opContext, page.getScrollId());
    return List.<RelatedEntity>copyOf(page.getEntities());
  }

  /**
   * A page of at most {@code count} entities holding a graph reference to {@code urn}, through any
   * of {@code relationshipTypes}; empty is every relationship.
   */
  private RelatedEntitiesScrollResult scrollGraphReferrers(
      @Nonnull OperationContext opContext,
      final Urn urn,
      @Nonnull final Set<String> relationshipTypes,
      @Nullable final String scrollId,
      final int count) {
    return _graphService.scrollRelatedEntities(
        opContext,
        null,
        newFilter("urn", urn.toString()),
        null,
        EMPTY_FILTER,
        relationshipTypes,
        newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING),
        Edge.EDGE_SORT_CRITERION,
        scrollId,
        SCROLL_KEEP_ALIVE,
        count,
        null,
        null);
  }

  /**
   * {@link #deleteReferencesTo(OperationContext, Urn, boolean)} with the graph references taken
   * from {@code graphReferrers} instead of the graph as it is now. An empty list removes no graph
   * references: the caller already removed them, and the key delete has dropped the edges, so
   * scrolling again would find none. Referrers that depend on {@code urn} keep their reference: the
   * hard delete deletes them ({@link HardDeleteService}), never this pass.
   *
   * <p>The caller does not say whether the key was deleted first. With conditional reference writes
   * on and a form as {@code urn}, its absence is read once on entry, from primary storage so a
   * lagging replica cannot hide the key delete; otherwise the pass runs as before the key delete.
   *
   * @param graphReferrers the graph references to remove; null reads them from the graph
   */
  public DeleteReferencesResponse deleteReferencesTo(
      @Nonnull OperationContext opContext,
      final Urn urn,
      final boolean dryRun,
      @Nullable final List<RelatedEntities> graphReferrers) {
    if (dryRun) {
      return deleteReferencesToDryRun(opContext, urn, new DeleteReferencesResponse());
    }
    final boolean afterKeyDelete =
        _conditionalReferenceWrites
            && "form".equals(urn.getEntityType())
            && !_entityService.exists(
                opContext.withReadPreference(ReadPreference.PRIMARY), urn, true);
    return deleteReferencesTo(opContext, urn, graphReferrers, afterKeyDelete);
  }

  /**
   * Deletes references to a given urn across DataHub's metadata graph. This is the entrypoint for
   * addressing dangling pointers whenever a user deletes some entity. Referrers that depend on
   * {@code urn} keep their reference: the hard delete deletes them ({@link HardDeleteService}),
   * never this pass.
   *
   * <p>With conditional reference writes on, an asset that rejects the removal of a deleted form
   * keeps it, and the pass goes on with the next asset. An asset whose forms kept changing until
   * the write limit ran out is tried once more after every phase ran. Then the assets that still
   * keep the form fail the call with one exception ({@link FormReferenceRejections#rejected}). A
   * missing privilege, or any failure of that write that is not a rejection, ends the pass at once.
   *
   * @param urn The urn for which to delete references in DataHub's metadata graph.
   * @param graphReferrers the graph references to remove; null reads them from the graph. An empty
   *     list removes no graph references: the caller already removed them, and the key delete has
   *     dropped the edges, so scrolling again would find none.
   * @param afterKeyDelete this pass runs after the key of {@code urn} was deleted. For a form, each
   *     asset is then left alone when the form exists again: it was recreated. Once that happens,
   *     every remaining asset is left alone, including ones that still carry the old assignment,
   *     and the search for assets stops after the current page. The check runs before the asset's
   *     forms are read, again right before its write, and again when that write conflicts.
   * @return A {@link DeleteReferencesResponse} instance detailing the response of deleting
   *     references to the provided urn.
   */
  public DeleteReferencesResponse deleteReferencesTo(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nullable final List<RelatedEntities> graphReferrers,
      final boolean afterKeyDelete) {
    // TODO: update DeleteReferencesResponse to have searchAspects and provide more helpful comment
    // in CLI
    final DeleteReferencesResponse result = new DeleteReferencesResponse();

    try (CascadeOperationContext cascade =
        CascadeOperationContext.begin(_metricUtils, "deleteReferencesTo", urn, -1)) {

      // Phase 1: Delete file references (object storage + file entity soft-delete)
      int totalFileCount = deleteFileReferences(opContext, urn, false, cascade);

      // Phase 2: Delete search-based references (forms, structured properties)
      final FormsPass formsPass =
          _conditionalReferenceWrites ? new FormsPass(afterKeyDelete) : null;
      int totalSearchAssetCount = deleteSearchReferences(opContext, urn, false, cascade, formsPass);

      // Phase 3: Delete graph-based references (scroll all incoming relationships)
      RelatedEntitiesScrollResult scrollResult =
          graphReferrers != null
              ? RelatedEntitiesScrollResult.builder()
                  .numResults(graphReferrers.size())
                  .pageSize(graphReferrers.size())
                  .scrollId(null)
                  .entities(graphReferrers)
                  .build()
              : scrollGraphReferrers(opContext, urn, ImmutableSet.of(), null, BATCH_SIZE);

      final List<RelatedAspect> relatedAspects =
          scrollResult.getEntities().stream()
              .flatMap(
                  relatedEntity ->
                      getRelatedAspectStream(
                          opContext,
                          urn,
                          UrnUtils.getUrn(relatedEntity.getUrn()),
                          relatedEntity.getRelationshipType()))
              .limit(10)
              .collect(Collectors.toList());

      result.setRelatedAspects(new RelatedAspectArray(relatedAspects));
      result.setTotal(scrollResult.getNumResults() + totalSearchAssetCount + totalFileCount);

      int totalProcessed = 0;
      final Map<String, Integer> unknownReferencesLeft = new TreeMap<>();
      do {
        if (!scrollResult.getEntities().isEmpty()) {
          log.info(
              "Processing batch of {} references (total processed: {}, total: {})",
              scrollResult.getEntities().size(),
              totalProcessed,
              scrollResult.getNumResults());
          scrollResult
              .getEntities()
              .forEach(
                  entity -> {
                    deleteReference(opContext, urn, entity, cascade, unknownReferencesLeft);
                    cascade.recordEntityProcessed();
                  });
          totalProcessed += scrollResult.getEntities().size();
        }

        String nextScrollId = scrollResult.getScrollId();
        if (nextScrollId == null) {
          break;
        }

        scrollResult =
            scrollGraphReferrers(opContext, urn, ImmutableSet.of(), nextScrollId, BATCH_SIZE);
      } while (true);
      log.info("Reference cleanup complete for {}: {} references processed", urn, totalProcessed);
      warnIfUnknownReferencesLeft(urn, unknownReferencesLeft);
      if (formsPass != null) {
        retryExhaustedFormWrites(opContext, urn, cascade, formsPass);
        if (formsPass.rejectedCount > 0) {
          log.warn(
              "Reference cleanup of {} could not remove it from the forms of {} asset(s). To remove"
                  + " it from them later, run `datahub delete references --urn {}`.",
              urn,
              formsPass.rejectedCount,
              urn);
          throw _formReferenceRejections.rejected(
              opContext, urn, formsPass.rejectedCount, formsPass.rejectedSample);
        }
      }
    }

    return result;
  }

  /**
   * One line per cleanup, naming the deleted urn so the references can be removed later; the
   * referrers' own urns stay out of the logs.
   */
  private static void warnIfUnknownReferencesLeft(
      @Nonnull final Urn urn, @Nonnull final Map<String, Integer> unknownReferencesLeft) {
    if (!unknownReferencesLeft.isEmpty()) {
      log.warn(
          "Reference cleanup of {} left the references held by entities of types this version"
              + " doesn't know, written by a newer version before a rollback: {}. After rolling"
              + " forward, restore the indices of those entity types, then remove the"
              + " references to this urn (datahub delete references --urn ...).",
          urn,
          unknownReferencesLeft);
    }
  }

  /**
   * Dry-run path: collects counts and a preview of related aspects without creating a cascade
   * context or performing any mutations.
   */
  private DeleteReferencesResponse deleteReferencesToDryRun(
      @Nonnull OperationContext opContext, final Urn urn, final DeleteReferencesResponse result) {
    int totalFileCount = deleteFileReferences(opContext, urn, true, null);
    int totalSearchAssetCount = deleteSearchReferences(opContext, urn, true, null, null);

    RelatedEntitiesScrollResult scrollResult =
        _graphService.scrollRelatedEntities(
            opContext,
            null,
            newFilter("urn", urn.toString()),
            null,
            EMPTY_FILTER,
            ImmutableSet.of(),
            newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING),
            Edge.EDGE_SORT_CRITERION,
            null,
            SCROLL_KEEP_ALIVE,
            BATCH_SIZE,
            null,
            null);

    final List<RelatedAspect> relatedAspects =
        scrollResult.getEntities().stream()
            .flatMap(
                relatedEntity ->
                    getRelatedAspectStream(
                        opContext,
                        urn,
                        UrnUtils.getUrn(relatedEntity.getUrn()),
                        relatedEntity.getRelationshipType()))
            .limit(10)
            .collect(Collectors.toList());

    result.setRelatedAspects(new RelatedAspectArray(relatedAspects));
    result.setTotal(scrollResult.getNumResults() + totalSearchAssetCount + totalFileCount);
    return result;
  }

  /**
   * Gets a stream of relatedAspects Pojos (high-level, trimmed information) that relate an entity
   * with urn `urn` to another entity of urn `relatedUrn` via a concrete relationship type. Used to
   * give users of this API a summary of what aspects are related to a given urn and how.
   *
   * @param urn The identifier of the source entity.
   * @param relatedUrn The identifier of the destination entity.
   * @param relationshipType The name of the relationship type that links urn to relatedUrn.
   * @return A stream of {@link RelatedAspect} instances that have the relationship from urn to
   *     relatedUrn.
   */
  private Stream<RelatedAspect> getRelatedAspectStream(
      @Nonnull OperationContext opContext, Urn urn, Urn relatedUrn, String relationshipType) {
    return getAspects(opContext, urn, relatedUrn, relationshipType)
        .map(
            enrichedAspect -> {
              final RelatedAspect relatedAspect = new RelatedAspect();
              relatedAspect.setEntity(relatedUrn);
              relatedAspect.setRelationship(relationshipType);
              relatedAspect.setAspect(enrichedAspect.getName());
              return relatedAspect;
            });
  }

  /**
   * Gets a stream of Enriched Aspect Pojos (Aspect + aspect spec tuple) that relate an entity with
   * urn `urn` to another entity of urn `relatedUrn` via a concrete relationship type.
   *
   * @param urn The identifier of the source entity.
   * @param relatedUrn The identifier of the destination entity.
   * @param relationshipType The name of the relationship type that links urn to relatedUrn.
   * @return A stream of {@link EnrichedAspect} instances that have the relationship from urn to
   *     relatedUrn.
   */
  private Stream<EnrichedAspect> getAspects(
      @Nonnull OperationContext opContext, Urn urn, Urn relatedUrn, String relationshipType) {
    return getAspects(opContext, urn, relatedUrn, relationshipType, null, null);
  }

  private Stream<EnrichedAspect> getAspects(
      @Nonnull OperationContext opContext,
      Urn urn,
      Urn relatedUrn,
      String relationshipType,
      @Nullable CascadeOperationContext cascade,
      @Nullable Map<String, Integer> unknownReferencesLeft) {
    final String relatedEntityName = relatedUrn.getEntityType();
    final Optional<EntitySpec> maybeRelatedEntitySpec =
        handling().entitySpecForData(opContext.getEntityRegistry(), relatedEntityName);
    // While unknown data is tolerated, an entity type this build does not know (e.g. a referrer
    // written by a newer build before a version rollback) cannot have its aspects edited here: skip
    // it instead of failing the whole reference cleanup. Otherwise the lookup fails as before.
    if (maybeRelatedEntitySpec.isEmpty()) {
      if (handling().toleratesUnknownEntityAspect()) {
        // Its reference stays. It is counted per reference (one graph edge), by the referrer's
        // entity type, for the cleanup's warning and in the cascade's unknown_reference_left
        // outcome, so memory stays at one counter per type; the dry-run preview passes neither.
        if (unknownReferencesLeft != null) {
          unknownReferencesLeft.merge(relatedEntityName, 1, Integer::sum);
        }
        if (cascade != null) {
          cascade.recordOutcome(UNKNOWN_REFERENCE_LEFT_OUTCOME);
        }
      } else {
        handleError(
            new DeleteEntityServiceError(
                "Related entity type not found in entity registry",
                DeleteEntityServiceErrorReason.ENTITY_REGISTRY_SPEC_NOT_FOUND,
                ImmutableMap.of(
                    "relatedEntityName", relatedEntityName, "relationshipType", relationshipType)),
            cascade);
      }
      return Stream.empty();
    }
    final EntitySpec relatedEntitySpec = maybeRelatedEntitySpec.get();
    final Map<String, AspectSpec> aspectSpecs =
        getAspectSpecsReferringTo(urn.getEntityType(), relationshipType, relatedEntitySpec);

    // If we have an empty map it means that we have a graph edge that points to some aspect spec
    // that we can't find in
    // the entity registry. It would be a corrupted edge in the graph index or backwards
    // incompatible change in the
    // entity registry (I.e: deleting the aspect from the metadata model without being consistent in
    // the graph index).
    if (aspectSpecs.isEmpty()) {
      log.error(
          "Unable to find any aspect spec that has a {} relationship to {} entities. This means that the entity "
              + "registry does not have relationships that the graph index has stored.",
          relationshipType,
          relatedEntityName);
      handleError(
          new DeleteEntityServiceError(
              "Unable to find aspect spec in entity registry",
              DeleteEntityServiceErrorReason.ENTITY_REGISTRY_SPEC_NOT_FOUND,
              ImmutableMap.of(
                  "relatedEntityName",
                  relatedEntityName,
                  "relationshipType",
                  relationshipType,
                  "relatedEntitySpec",
                  relatedEntitySpec)),
          cascade);
      return Stream.empty();
    }

    final List<EnvelopedAspect> aspectList =
        getAspectsReferringTo(opContext, relatedUrn, aspectSpecs).collect(Collectors.toList());

    // If we have an empty list it means that we have a graph edge that points to some aspect that
    // we can't find in the
    // entity service. It would be a corrupted edge in the graph index or corrupted record in the
    // entity DB.
    if (aspectList.isEmpty()) {
      log.error(
          "Unable to find an aspect instance that relates {} {} via relationship {} in the entity service. "
              + "This is potentially a lack of consistency between the graph and entity DBs.",
          urn,
          relatedUrn,
          relationshipType);
      handleError(
          new DeleteEntityServiceError(
              "Unable to find aspect instance in entity service",
              DeleteEntityServiceErrorReason.ENTITY_SERVICE_ASPECT_NOT_FOUND,
              ImmutableMap.of(
                  "urn",
                  urn,
                  "relatedUrn",
                  relatedUrn,
                  "relationship",
                  relationshipType,
                  "aspectSpecs",
                  aspectSpecs)),
          cascade);
      return Stream.empty();
    }

    return aspectList.stream()
        .filter(
            envelopedAspect ->
                hasRelationshipInstanceTo(
                    envelopedAspect.getValue(),
                    urn.getEntityType(),
                    relationshipType,
                    aspectSpecs.get(envelopedAspect.getName())))
        .map(
            envelopedAspect ->
                new EnrichedAspect(
                    envelopedAspect.getName(),
                    envelopedAspect.getValue(),
                    aspectSpecs.get(envelopedAspect.getName()),
                    _conditionalReferenceWrites
                        ? ConditionalWriteValidator.resolveAspectVersion(envelopedAspect)
                        : null,
                    _conditionalReferenceWrites && hasStoredVersion(envelopedAspect)));
  }

  private static boolean hasStoredVersion(final EnvelopedAspect aspect) {
    return aspect.hasSystemMetadata() && aspect.getSystemMetadata().hasVersion();
  }

  /**
   * True when {@code urn} is a version snapshot or a snapshot's column copy. Reference cleanup
   * leaves those alone: they are read-only and keep naming what was deleted. A failed read is
   * thrown, so the cleanup's retry decides rather than a guess.
   */
  private boolean isVersionSnapshot(@Nonnull OperationContext opContext, @Nonnull final Urn urn) {
    return VersionSnapshotMarker.isSnapshot(
        opContext.withReadPreference(ReadPreference.PRIMARY), opContext.getAspectRetriever(), urn);
  }

  /**
   * Processes an aspect of a given {@link RelatedEntity} instance that references a given {@link
   * Urn}, removes said urn from the aspects and submits an MCP with the updated aspects. A referrer
   * that depends on {@code urn} is left untouched instead: the hard delete deletes it with {@code
   * urn}, and stripping the reference would leave it without its target.
   *
   * @param urn The urn to be found.
   * @param relatedEntity The entity to be modified.
   * @param unknownReferencesLeft the references this cleanup leaves because this version doesn't
   *     know their referrer's entity type, counted by that type
   */
  private void deleteReference(
      @Nonnull OperationContext opContext,
      final Urn urn,
      final RelatedEntity relatedEntity,
      final CascadeOperationContext cascade,
      @Nonnull final Map<String, Integer> unknownReferencesLeft) {
    final Urn relatedUrn = UrnUtils.getUrn(relatedEntity.getUrn());
    if (isVersionSnapshot(opContext, relatedUrn)) {
      return;
    }
    final String relationshipType = relatedEntity.getRelationshipType();
    final List<EnrichedAspect> aspects =
        getAspects(opContext, urn, relatedUrn, relationshipType, cascade, unknownReferencesLeft)
            .collect(Collectors.toList());
    if (aspects.stream()
        .anyMatch(
            aspect ->
                namesAsDependent(urn, relationshipType, aspect.getSpec(), aspect.getAspect()))) {
      return;
    }
    aspects.forEach(
        enrichedAspect -> {
          final String aspectName = enrichedAspect.getName();
          final Aspect aspect = enrichedAspect.getAspect();
          final AspectSpec aspectSpec = enrichedAspect.getSpec();

          final AtomicReference<Aspect> updatedAspect =
              withReferenceRemoved(urn, aspect, aspectSpec, relationshipType, cascade);
          if (updatedAspect == null) {
            return;
          }

          // If there has been an update, then we produce an MCE.
          if (!aspect.equals(updatedAspect.get())) {
            if (enrichedAspect.getVersion() != null) {
              writeIfUnchanged(
                  opContext,
                  relatedUrn,
                  aspectName,
                  aspectSpec,
                  aspect,
                  enrichedAspect.getVersion(),
                  enrichedAspect.isVersionStored(),
                  updatedAspect.get(),
                  latest ->
                      withReferenceRemoved(urn, latest, aspectSpec, relationshipType, cascade),
                  cascade,
                  null,
                  null);
            } else if (updatedAspect.get() == null) {
              // Then we should remove the aspect.
              deleteAspect(opContext, relatedUrn, aspectName, aspect, null, cascade);
            } else {
              // Then we should update the aspect.
              updateAspect(
                  opContext, relatedUrn, aspectName, aspect, updatedAspect.get(), null, cascade);
            }
          }
        });
  }

  /**
   * Copies {@code aspect} and removes every reference to {@code urn} through {@code
   * relationshipType} from the copy.
   *
   * @return the copy, holding null when the aspect has to be deleted; null when the aspect could
   *     not be copied (already reported)
   */
  @Nullable
  private AtomicReference<Aspect> withReferenceRemoved(
      final Urn urn,
      final Aspect aspect,
      final AspectSpec aspectSpec,
      final String relationshipType,
      @Nullable final CascadeOperationContext cascade) {
    final AtomicReference<Aspect> updatedAspect;
    try {
      updatedAspect = new AtomicReference<>(aspect.copy());
    } catch (CloneNotSupportedException e) {
      log.error("Failed to clone aspect {}", aspect);
      handleError(
          new DeleteEntityServiceError(
              "Failed to clone aspect",
              DeleteEntityServiceErrorReason.CLONE_FAILED,
              ImmutableMap.of("aspect", aspect)),
          cascade);
      return null;
    }

    aspectSpec.getRelationshipFieldSpecs().stream()
        .filter(
            relationshipFieldSpec ->
                relationshipFieldSpec
                    .getRelationshipAnnotation()
                    .getName()
                    .equals(relationshipType))
        .forEach(
            relationshipFieldSpec -> {
              final PathSpec path = relationshipFieldSpec.getPath();
              updatedAspect.set(
                  DeleteEntityUtils.getAspectWithReferenceRemoved(
                      urn.toString(), updatedAspect.get(), aspectSpec.getPegasusSchema(), path));
            });
    return updatedAspect;
  }

  /**
   * Writes a reference removal only if the referencing aspect is still at the version it was read
   * at, so an edit made to it meanwhile is not overwritten. When the aspect has moved on, it is
   * read again and the reference removed from what is there now, up to the configured number of
   * writes in all; after that the failure is reported as for an unconditional write.
   *
   * @param readAspect the aspect as read
   * @param readVersion its version, as {@link ConditionalWriteValidator#resolveAspectVersion}
   * @param readVersionStored whether the aspect as read has a version in its system metadata; a
   *     legacy aspect without one is deleted unbounded, as an unconditional write would, since its
   *     older rows would not match a bound on the resolved version and would be restored
   * @param updatedAspect {@code readAspect} with the reference removed; null to delete the aspect
   * @param removeReference removes the reference from the aspect as stored now, as {@link
   *     #withReferenceRemoved} does: the copy, holding null to delete the aspect; null when the
   *     aspect could not be copied (already reported)
   * @param formsPass set only for the removal of a deleted form from an asset's {@code forms}: a
   *     rejection is counted there and the pass goes on, unless it must end the pass ({@link
   *     FormReferenceRejections#endsPass}, a missing privilege), when {@link
   *     FormReferenceRejections#passEnded} is thrown. A write dropped with no exception is reported
   *     as a failed write and counted the same way. When the aspect kept changing until the write
   *     limit ran out, the asset is set aside for one more round at the end of the pass; in that
   *     round, running out again is counted as a rejection.
   * @param deletedUrn the deleted urn; set with {@code formsPass}, null otherwise
   */
  private void writeIfUnchanged(
      @Nonnull OperationContext opContext,
      final Urn relatedUrn,
      final String aspectName,
      final AspectSpec aspectSpec,
      final Aspect readAspect,
      final long readVersion,
      final boolean readVersionStored,
      @Nullable final Aspect updatedAspect,
      @Nonnull final Function<Aspect, AtomicReference<Aspect>> removeReference,
      @Nonnull final CascadeOperationContext cascade,
      @Nullable final FormsPass formsPass,
      @Nullable final Urn deletedUrn) {
    Aspect current = readAspect;
    long version = readVersion;
    boolean versionStored = readVersionStored;
    Aspect updated = updatedAspect;
    for (int writes = 1; ; writes++) {
      boolean settled;
      RuntimeException rejection = null;
      if (updated == null) {
        settled =
            deleteAspect(
                opContext,
                relatedUrn,
                aspectName,
                current,
                versionStored ? version : null,
                cascade);
      } else {
        try {
          settled =
              updateAspect(opContext, relatedUrn, aspectName, current, updated, version, cascade);
        } catch (RuntimeException e) {
          // Inside a request a version mismatch is thrown as a validation failure, the same type as
          // a validator rejecting the write, so the read below tells a mismatch from any other
          // failure.
          settled = false;
          rejection = e;
        }
      }
      if (settled) {
        return;
      }

      final EnvelopedAspect latest =
          readLatestAspect(opContext, relatedUrn, aspectName, aspectSpec);
      final AtomicReference<Aspect> latestUpdated =
          latest == null ? null : removeReference.apply(latest.getValue());
      if (latestUpdated == null || latest.getValue().equals(latestUpdated.get())) {
        // The aspect, or the reference in it, is gone already.
        return;
      }
      final long latestVersion = ConditionalWriteValidator.resolveAspectVersion(latest);
      final boolean versionMoved = latestVersion != version;
      if (!versionMoved && rejection != null) {
        if (rejection instanceof WriteRejectedException) {
          if (formsPass != null) {
            if (_formReferenceRejections.endsPass(rejection)) {
              // The rejection names the asset, which the caller may not be allowed to see: log it
              // and fail naming only the form.
              log.warn(
                  "Removing {} from {} of {} was rejected; ending the cleanup pass",
                  deletedUrn,
                  aspectName,
                  relatedUrn,
                  rejection);
              throw _formReferenceRejections.passEnded(deletedUrn, rejection);
            }
            if (updated != null) {
              formsPass.recordRejected(formsProposal(relatedUrn, aspectName, updated));
            }
          }
          reportUpdateRejected(relatedUrn, aspectName, rejection, cascade);
          return;
        }
        // Not a rejection (an outage, a timeout): thrown as is so it stays retryable, not a 422.
        throw rejection;
      }
      if (versionMoved
          && formsPass != null
          && deletedUrn != null
          && formExistsAgain(opContext, deletedUrn, formsPass)) {
        // The conflict may be the form's recreate assigning it to this asset again: keep the
        // asset, as the check before its first write does.
        cascade.recordOutcome("referencing_asset_kept_form_exists");
        return;
      }
      if (!versionMoved || writes >= _conditionalWriteLimit) {
        if (versionMoved && formsPass != null && !formsPass.endOfPassRound) {
          // The aspect kept changing, which a later try may get past: retried once at the end of
          // the pass instead of being counted as a rejection now.
          formsPass.exhausted.add(new ExhaustedWrite(relatedUrn, aspectName));
          return;
        }
        if (updated == null) {
          reportDeleteFailed(relatedUrn, aspectName, current, cascade);
        } else {
          if (formsPass != null) {
            // The asset keeps the form, whether the write was dropped without an exception or the
            // aspect kept changing in the end-of-pass round too, so the pass must fail as for a
            // rejection.
            formsPass.recordRejected(formsProposal(relatedUrn, aspectName, updated));
          }
          reportUpdateFailed(
              current,
              updated,
              ImmutableMap.of("urn", relatedUrn, "aspectName", aspectName),
              cascade);
        }
        return;
      }
      current = latest.getValue();
      version = latestVersion;
      versionStored = hasStoredVersion(latest);
      updated = latestUpdated.get();
    }
  }

  /** The forms proposal a counted rejection carries in the failure after the pass. */
  private static MetadataChangeProposal formsProposal(
      final Urn assetUrn, final String aspectName, @Nonnull final Aspect updated) {
    return AspectUtils.buildMetadataChangeProposal(assetUrn, aspectName, new Forms(updated.data()));
  }

  /** The aspect as stored now, read from primary storage so a lagging replica cannot hide it. */
  @Nullable
  private EnvelopedAspect readLatestAspect(
      @Nonnull OperationContext opContext,
      final Urn urn,
      final String aspectName,
      final AspectSpec aspectSpec) {
    return getAspectsReferringTo(
            opContext.withReadPreference(ReadPreference.PRIMARY),
            urn,
            Map.of(aspectName, aspectSpec))
        .findFirst()
        .orElse(null);
  }

  /**
   * Delete an existing aspect for an urn.
   *
   * @param urn the urn of the entity to remove the aspect for
   * @param aspectName the aspect to remove
   * @param prevAspect the old value for the aspect
   * @param maxVersion when set, the aspect is deleted only if it is at or below this version
   * @return false when a delete bounded by {@code maxVersion} matched nothing, so the aspect may
   *     have changed since it was read; true otherwise (deleted, or the failure was reported)
   */
  private boolean deleteAspect(
      @Nonnull OperationContext opContext,
      Urn urn,
      String aspectName,
      RecordTemplate prevAspect,
      @Nullable Long maxVersion,
      @Nonnull CascadeOperationContext cascade) {
    final Map<String, String> conditions = new HashMap<>();
    if (maxVersion != null) {
      conditions.put(EntityService.DELETE_CONDITION_MAX_VERSION, String.valueOf(maxVersion));
    }
    final Optional<RollbackResult> rollbackResult;
    try {
      rollbackResult =
          _entityService.deleteAspect(opContext, urn.toString(), aspectName, conditions, true);
    } catch (IllegalArgumentException | WriteRejectedException e) {
      // Delete-time guards and aspect validators can reject individual aspect deletions — e.g.
      // the propertyDefinition of an ACTIVE structured property that references the deleted
      // entity requires a prior soft delete, and an assertionInfo delete requires Edit Assertions
      // on the asserted asset. Leave that aspect in place, report it, and continue the cascade for
      // the remaining references instead of aborting cleanup mid-loop. Other failures propagate.
      log.warn(
          "Reference cleanup skipped deleting aspect {} of {}; the aspect was left in place: {}",
          aspectName,
          urn,
          e.getMessage());
      handleError(
          new DeleteEntityServiceError(
              "Aspect delete rejected",
              DeleteEntityServiceErrorReason.ASPECT_DELETE_FAILED,
              ImmutableMap.of("urn", urn, "aspectName", aspectName)),
          cascade);
      return true;
    }
    if (maxVersion != null && rollbackResult.isEmpty()) {
      return false;
    }
    if (rollbackResult.isEmpty() || rollbackResult.get().getNewValue() != null) {
      reportDeleteFailed(urn, aspectName, prevAspect, cascade);
    }
    return true;
  }

  private void reportDeleteFailed(
      Urn urn,
      String aspectName,
      RecordTemplate prevAspect,
      @Nonnull CascadeOperationContext cascade) {
    log.error(
        "Failed to delete aspect with references. Before {}, after: null, please check GMS logs"
            + " logs for more information",
        prevAspect);
    handleError(
        new DeleteEntityServiceError(
            "Failed to ingest new aspect",
            DeleteEntityServiceErrorReason.ASPECT_DELETE_FAILED,
            ImmutableMap.of("urn", urn, "aspectName", aspectName)),
        cascade);
  }

  /**
   * Update an aspect for an urn.
   *
   * @param urn the urn of the entity to remove the aspect for
   * @param aspectName the aspect to remove
   * @param prevAspect the old value for the aspect
   * @param newAspect the new value for the aspect
   * @param ifVersionMatch when set, the aspect is written only if it is still at this version
   * @return false when nothing was written and nothing reported: outside a request, a write whose
   *     version does not match is dropped rather than thrown
   * @throws WriteRejectedException when {@code ifVersionMatch} is set and the write is rejected,
   *     since that may be a version mismatch; an unconditional write's rejection is reported
   */
  private boolean updateAspect(
      @Nonnull OperationContext opContext,
      Urn urn,
      String aspectName,
      RecordTemplate prevAspect,
      RecordTemplate newAspect,
      @Nullable Long ifVersionMatch,
      @Nonnull CascadeOperationContext cascade) {
    final MetadataChangeProposal proposal = new MetadataChangeProposal();
    proposal.setEntityUrn(urn);
    proposal.setChangeType(ChangeType.UPSERT);
    proposal.setEntityType(urn.getEntityType());
    proposal.setAspectName(aspectName);
    proposal.setAspect(GenericRecordUtils.serializeAspect(newAspect));
    if (ifVersionMatch != null) {
      proposal.setHeaders(
          new StringMap(
              Map.of(
                  ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH,
                  String.valueOf(ifVersionMatch))));
    }

    // Attach cascade operation ID for cross-service correlation via Kafka
    proposal.setSystemMetadata(new SystemMetadata());
    cascade.attachToSystemMetadata(proposal.getSystemMetadata());

    final AuditStamp auditStamp =
        new AuditStamp()
            .setActor(UrnUtils.getUrn(Constants.SYSTEM_ACTOR))
            .setTime(System.currentTimeMillis());
    final IngestResult ingestProposalResult;
    try {
      ingestProposalResult = _entityService.ingestProposal(opContext, proposal, auditStamp, false);
    } catch (WriteRejectedException e) {
      if (ifVersionMatch != null) {
        // A version mismatch is rejected the same way; writeIfUnchanged tells the two apart.
        throw e;
      }
      reportUpdateRejected(urn, aspectName, e, cascade);
      return true;
    }

    if (ingestProposalResult != null && !ingestProposalResult.isSqlCommitted()) {
      reportUpdateFailed(prevAspect, newAspect, ImmutableMap.of("proposal", proposal), cascade);
    }
    return ingestProposalResult != null;
  }

  /**
   * Aspect validators can reject a reference-removal upsert, e.g. an assertionInfo whose targets
   * change requires Edit Assertions on the asserted asset, or the aspect left after the reference
   * is stripped no longer passes validation. Leave that aspect in place, report it, and continue
   * the cascade for the remaining references, as {@link #deleteAspect} does for a rejected delete.
   */
  private void reportUpdateRejected(
      final Urn urn,
      final String aspectName,
      final RuntimeException rejection,
      @Nonnull final CascadeOperationContext cascade) {
    log.warn(
        "Reference cleanup skipped updating aspect {} of {} {}; the aspect was left in place: {}",
        aspectName,
        urn.getEntityType(),
        urn,
        rejection.getMessage());
    handleError(
        new DeleteEntityServiceError(
            "Aspect update rejected",
            DeleteEntityServiceErrorReason.MCP_PROCESSOR_FAILED,
            ImmutableMap.of("urn", urn, "aspectName", aspectName)),
        cascade);
  }

  private void reportUpdateFailed(
      RecordTemplate prevAspect,
      RecordTemplate newAspect,
      Map<String, Object> context,
      @Nonnull CascadeOperationContext cascade) {
    log.error(
        "Failed to ingest aspect with references removed. Before {}, after: {}, please check MCP processor"
            + " logs for more information",
        prevAspect,
        newAspect);
    handleError(
        new DeleteEntityServiceError(
            "Failed to ingest new aspect",
            DeleteEntityServiceErrorReason.MCP_PROCESSOR_FAILED,
            context),
        cascade);
  }

  /**
   * Utility method that attempts to find Aspect information as well as the associated path spec for
   * a given urn that has a relationship of type `relationType` to another urn.
   *
   * @param relatedUrn The urn of the related entity in which we want to find the aspect that has a
   *     relationship to `urn`.
   * @param aspectSpecs The entity spec of the related entity.
   * @return A {@link Stream} of {@link EnvelopedAspect} instances that contain relationships
   *     between `urn` & `relatedUrn`.
   */
  private Stream<EnvelopedAspect> getAspectsReferringTo(
      @Nonnull OperationContext opContext,
      final Urn relatedUrn,
      final Map<String, AspectSpec> aspectSpecs) {

    // FIXME: Can we not depend on entity service?
    final EntityResponse entityResponse;
    try {
      entityResponse =
          _entityService.getEntityV2(
              opContext, relatedUrn.getEntityType(), relatedUrn, aspectSpecs.keySet());
    } catch (URISyntaxException e) {
      log.error("Unable to retrieve entity data for relatedUrn " + relatedUrn, e);
      return Stream.empty();
    }
    // Entity may have been concurrently deleted during cascade
    if (entityResponse == null) {
      return Stream.empty();
    }
    // Find aspect which contains the relationship with the value we are looking for
    return entityResponse.getAspects().values().stream()
        // Get aspects which contain the relationship field specs found above
        .filter(Objects::nonNull)
        .filter(aspect -> aspectSpecs.containsKey(aspect.getName()));
  }

  /**
   * Utility method that determines whether a given aspect has an instance of a relationship of type
   * relationType to a given entity type.
   *
   * @param aspect The aspect in which to search for the relationship.
   * @param entityType The name of the entity the method checks against.
   * @param relationType The name of the relationship to search for.
   * @param aspectSpec The aspect spec in which to search for a concrete relationship with
   *     name=relationType and that targets the entityType passed by parameter.
   * @return {@code True} if the aspect has a relationship with the intended conditions, {@code
   *     False} otherwise.
   */
  private boolean hasRelationshipInstanceTo(
      final Aspect aspect,
      final String entityType,
      final String relationType,
      final AspectSpec aspectSpec) {

    final RecordTemplate recordTemplate =
        RecordUtils.toRecordTemplate(aspectSpec.getDataTemplateClass(), aspect.data());

    final Map<RelationshipFieldSpec, List<Object>> extractFields =
        FieldExtractor.extractFields(recordTemplate, aspectSpec.getRelationshipFieldSpecs());

    // Is there is any instance of the relationship specs defined in the aspect's spec extracted
    // from the
    // aspect record instance?
    return findRelationshipFor(aspectSpec, relationType, entityType)
        .map(extractFields::get)
        .filter(Objects::nonNull)
        .anyMatch(list -> !list.isEmpty());
  }

  /**
   * Computes the set of aspect specs of an entity that contain a relationship of a given name to a
   * specific entity type.
   *
   * @param relatedEntityType The name of the entity.
   * @param relationshipType The name of the relationship.
   * @param entitySpec The entity spec from which to retrieve the aspect specs, if any.
   * @return A filtered dictionary of aspect name to aspect specs containing only aspects that have
   *     a relationship of name relationshipType to the given relatedEntityType.
   */
  private Map<String, AspectSpec> getAspectSpecsReferringTo(
      final String relatedEntityType, final String relationshipType, final EntitySpec entitySpec) {
    return entitySpec.getAspectSpecMap().entrySet().stream()
        .filter(
            entry ->
                findRelationshipFor(entry.getValue(), relationshipType, relatedEntityType)
                    .findAny()
                    .isPresent())
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  /**
   * Utility method to find the relationship specs within an AspectSpec with name relationshipName
   * and which has relatedEntity name as a valid destination type.
   *
   * @param spec The aspect spec from which to extract relationship field specs.
   * @param relationshipType The name of the relationship to find.
   * @param entityType The name of the entity type (i.e: dataset, chart, usergroup, etc...) which
   *     the relationship is valid for.
   * @return The list of relationship field specs which match the criteria.
   */
  private Stream<RelationshipFieldSpec> findRelationshipFor(
      final AspectSpec spec, final String relationshipType, final String entityType) {
    return spec.getRelationshipFieldSpecs().stream()
        .filter(
            relationship ->
                relationship.getRelationshipName().equals(relationshipType)
                    && relationship.getValidDestinationTypes().contains(entityType));
  }

  /**
   * Entrypoint to handle the various errors that may occur during the execution of the delete
   * entity service.
   *
   * @param error The error instance that provides context on what issue occured.
   */
  private void handleError(final DeleteEntityServiceError error) {
    log.warn("deleteReference error: reason={}, context={}", error.getReason(), error.getContext());
  }

  private void handleError(
      final DeleteEntityServiceError error, @Nullable final CascadeOperationContext cascade) {
    handleError(error);
    if (cascade != null) {
      cascade.recordError(error.getReason().name().toLowerCase());
    }
  }

  private static class AssetScrollResult {
    String scrollId;
    List<Urn> assets;
    int totalAssetCount;
  }

  /** The forms writes of one pass with conditional reference writes on. */
  private static final class FormsPass {
    /** Most rejected proposals the failure after the pass carries. */
    private static final int REJECTED_SAMPLE_SIZE = 10;

    final boolean afterKeyDelete;

    int rejectedCount;
    final List<MetadataChangeProposal> rejectedSample = new ArrayList<>();

    /** The forms writes that ran out of conflict retries, tried once more at the end. */
    final List<ExhaustedWrite> exhausted = new ArrayList<>();

    /** Set while those are tried again: running out then counts as a rejection. */
    boolean endOfPassRound;

    /** The deleted form was seen to exist again: every remaining asset keeps it. */
    boolean formRecreated;

    FormsPass(final boolean afterKeyDelete) {
      this.afterKeyDelete = afterKeyDelete;
    }

    void recordRejected(@Nonnull final MetadataChangeProposal proposal) {
      rejectedCount++;
      if (rejectedSample.size() < REJECTED_SAMPLE_SIZE) {
        rejectedSample.add(proposal);
      }
    }
  }

  /** A forms write of one asset that ran out of conflict retries. */
  private record ExhaustedWrite(@Nonnull Urn assetUrn, @Nonnull String aspectName) {}

  /**
   * Gives each asset whose forms kept changing until the write limit ran out one more round, once
   * every phase ran: the recreate check, a fresh read and a conditional write with the same limit.
   * Only an asset that runs out again, or rejects the removal now, is counted as rejected. A
   * rejection in the first round is never retried.
   */
  private void retryExhaustedFormWrites(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn deletedUrn,
      @Nonnull final CascadeOperationContext cascade,
      @Nonnull final FormsPass formsPass) {
    formsPass.endOfPassRound = true;
    for (ExhaustedWrite write : formsPass.exhausted) {
      if (formsPass.formRecreated || formExistsAgain(opContext, deletedUrn, formsPass)) {
        cascade.recordOutcome("referencing_asset_kept_form_exists");
        continue;
      }
      removeFormIfUnchanged(
          opContext, write.assetUrn(), deletedUrn, write.aspectName(), cascade, formsPass);
    }
  }

  /**
   * Method that will find references through the search index and clean aspects up. Right now this
   * only works for deleting Forms entities. Later, we need to extend this for all searchables.
   *
   * @param formsPass with conditional reference writes on, what the forms writes left; null
   *     otherwise and on a dry run
   */
  private int deleteSearchReferences(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn deletedUrn,
      final boolean dryRun,
      @Nullable final CascadeOperationContext cascade,
      @Nullable final FormsPass formsPass) {
    int totalAssetCount = 0;
    String scrollId = null;
    do {
      AssetScrollResult assetScrollResult =
          getAssetsReferencingUrn(opContext, deletedUrn, scrollId, dryRun);
      List<Urn> assetsReferencingUrn = assetScrollResult.assets;
      totalAssetCount += assetScrollResult.totalAssetCount;
      scrollId = dryRun ? null : assetScrollResult.scrollId;
      if (!dryRun) {
        assetsReferencingUrn.forEach(
            assetUrn -> {
              if (isVersionSnapshot(opContext, assetUrn)) {
                return;
              }
              if (formsPass != null
                  && (formsPass.formRecreated
                      || formExistsAgain(opContext, deletedUrn, formsPass))) {
                // The form was recreated after its key delete: from here on every asset is kept,
                // including ones that still carry the old assignment, without another read.
                if (cascade != null) {
                  cascade.recordOutcome("referencing_asset_kept_form_exists");
                  cascade.recordEntityProcessed();
                }
                return;
              }
              List<MetadataChangeProposal> mcps =
                  deleteSearchReferencesForAsset(
                      opContext, assetUrn, deletedUrn, cascade, formsPass);
              mcps.forEach(
                  mcp -> {
                    if (cascade != null) {
                      if (mcp.getSystemMetadata() == null) {
                        mcp.setSystemMetadata(new SystemMetadata());
                      }
                      cascade.attachToSystemMetadata(mcp.getSystemMetadata());
                    }
                    _entityService.ingestProposal(opContext, mcp, createAuditStamp(), true);
                  });
              if (cascade != null) {
                cascade.recordEntityProcessed();
              }
            });
      }
      // Once the form is recreated every further asset would be kept: stop the search.
    } while (scrollId != null && (formsPass == null || !formsPass.formRecreated));
    return totalAssetCount;
  }

  /**
   * Whether the deleted form exists again, read from the primary right before an asset's writes,
   * again after its forms are read and again when its forms write conflicts, on a pass that runs
   * after the form's key delete. Never read for other deletes, such as a structured property's.
   * Once it is found, {@link FormsPass#formRecreated} is set.
   */
  private boolean formExistsAgain(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn deletedUrn,
      @Nonnull final FormsPass formsPass) {
    final boolean exists =
        formsPass.afterKeyDelete
            && "form".equals(deletedUrn.getEntityType())
            && _entityService.exists(
                opContext.withReadPreference(ReadPreference.PRIMARY), deletedUrn, true);
    if (exists) {
      formsPass.formRecreated = true;
    }
    return exists;
  }

  /**
   * Get all of the asset urns that reference the deleted urn This is hardcoded for forms right now,
   * we will use a more generic field to work with all searchables later.
   *
   * <p>TODO: Use the new referencedUrns index field once that exists
   */
  private AssetScrollResult getAssetsReferencingUrn(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn deletedUrn,
      @Nullable String scrollId,
      final boolean dryRun) {
    AssetScrollResult result = new AssetScrollResult();
    result.scrollId = null;
    result.totalAssetCount = 0;
    result.assets = new ArrayList<>();

    if (deletedUrn.getEntityType().equals("form")) {
      Filter filter = DeleteEntityUtils.getFilterForFormDeletion(deletedUrn);
      List<String> entityNames = DeleteEntityUtils.getEntityNamesForFormDeletion();
      return scrollForAssets(opContext, result, filter, entityNames, scrollId, dryRun);
    }
    if (deletedUrn.getEntityType().equals("structuredProperty")) {
      Filter filter = DeleteEntityUtils.getFilterForStructuredPropertyDeletion(deletedUrn);
      List<String> entityNames = DeleteEntityUtils.getEntityNamesForStructuredPropertyDeletion();
      return scrollForAssets(opContext, result, filter, entityNames, scrollId, dryRun);
    }
    return result;
  }

  private AssetScrollResult scrollForAssets(
      @Nonnull OperationContext opContext,
      AssetScrollResult result,
      final @Nullable Filter filter,
      final @Nonnull List<String> entityNames,
      @Nullable String scrollId,
      final boolean dryRun) {
    ScrollResult scrollResult =
        _searchService.structuredScroll(
            opContext,
            entityNames,
            "*",
            filter,
            null,
            scrollId,
            "5m",
            dryRun ? 1 : BATCH_SIZE); // need to pass in 1 for count otherwise get index error
    if (scrollResult.getNumEntities() == 0 || scrollResult.getEntities().size() == 0) {
      // Initialize assets to empty list and count to 0 if no results
      if (result.assets == null) {
        result.assets = new ArrayList<>();
      }
      result.totalAssetCount = 0;
      return result;
    }
    result.scrollId = scrollResult.getScrollId();
    result.totalAssetCount = scrollResult.getNumEntities();
    result.assets =
        scrollResult.getEntities().stream()
            .map(SearchEntity::getEntity)
            .collect(Collectors.toList());
    return result;
  }

  /**
   * Get all the aspects that need updating, then loop over and update them.
   *
   * @param formsPass with conditional reference writes on, what the forms writes left; any failure
   *     of the forms write that is not a counted rejection is thrown and ends the pass
   */
  private List<MetadataChangeProposal> deleteSearchReferencesForAsset(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn assetUrn,
      @Nonnull final Urn deletedUrn,
      @Nullable final CascadeOperationContext cascade,
      @Nullable final FormsPass formsPass) {
    if (shouldDeleteAssetReferencingUrn(assetUrn, deletedUrn)) {
      deleteReferencingEntity(opContext, assetUrn, cascade);
    }

    List<MetadataChangeProposal> mcps = new ArrayList<>();
    List<String> aspectsToUpdate = getAspectsToUpdate(deletedUrn, assetUrn);
    aspectsToUpdate.forEach(
        aspectName -> {
          try {
            // formInfo and forms are rewritten only if still at the version read, as the graph
            // phase does. Flag off stays the existing async whole-aspect path.
            if (_conditionalReferenceWrites
                && aspectName.equals("formInfo")
                && deletedUrn.getEntityType().equals("structuredProperty")) {
              removePromptsIfUnchanged(opContext, assetUrn, deletedUrn, aspectName, cascade);
              return;
            }
            if (_conditionalReferenceWrites && aspectName.equals("forms")) {
              removeFormIfUnchanged(
                  opContext, assetUrn, deletedUrn, aspectName, cascade, formsPass);
              return;
            }
            MetadataChangeProposal mcp =
                updateAspectForSearchReference(opContext, assetUrn, deletedUrn, aspectName);
            if (mcp != null) {
              mcps.add(mcp);
            }
          } catch (Exception e) {
            if (formsPass != null && aspectName.equals("forms")) {
              throw e instanceof RuntimeException runtime ? runtime : new RuntimeException(e);
            }
            log.error(
                String.format(
                    "Error trying to update aspect %s for asset %s when deleting %s",
                    aspectName, assetUrn, deletedUrn),
                e);
            if (cascade != null) {
              cascade.recordError("search_ref_update_failed");
            }
          }
        });
    return mcps;
  }

  /**
   * Removes the prompts referencing {@code deletedUrn} from a form's {@code formInfo} only if it is
   * still at the version read, as the graph phase does, so a prompt edited meanwhile is kept. The
   * write is synchronous: an asynchronous one could not report a version mismatch.
   */
  private void removePromptsIfUnchanged(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn assetUrn,
      @Nonnull final Urn deletedUrn,
      @Nonnull final String aspectName,
      @Nonnull final CascadeOperationContext cascade) {
    final AspectSpec aspectSpec =
        opContext
            .getEntityRegistry()
            .getEntitySpec(assetUrn.getEntityType())
            .getAspectSpec(aspectName);
    final EnvelopedAspect read = readLatestAspect(opContext, assetUrn, aspectName, aspectSpec);
    if (read == null) {
      return;
    }
    // Applied to what is stored, again after every conflict.
    final Function<Aspect, AtomicReference<Aspect>> removePrompts =
        aspect ->
            new AtomicReference<>(
                new Aspect(
                    DeleteEntityUtils.removePromptsFromFormInfoAspect(
                            new FormInfo(aspect.data()), deletedUrn)
                        .data()));
    final Aspect updated = removePrompts.apply(read.getValue()).get();
    if (read.getValue().equals(updated)) {
      return;
    }
    writeIfUnchanged(
        opContext,
        assetUrn,
        aspectName,
        aspectSpec,
        read.getValue(),
        ConditionalWriteValidator.resolveAspectVersion(read),
        hasStoredVersion(read),
        updated,
        removePrompts,
        cascade,
        null,
        null);
  }

  /**
   * Removes {@code deletedUrn} from an asset's {@code forms} only if it is still at the version
   * read, as the graph phase does, so a form assignment edited meanwhile is kept. The write is
   * synchronous: an asynchronous one could not report a version mismatch. Search can name an entity
   * type that has no forms aspect; do not write in that case.
   */
  private void removeFormIfUnchanged(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn assetUrn,
      @Nonnull final Urn deletedUrn,
      @Nonnull final String aspectName,
      @Nonnull final CascadeOperationContext cascade,
      @Nullable final FormsPass formsPass) {
    final AspectSpec aspectSpec =
        opContext
            .getEntityRegistry()
            .getEntitySpec(assetUrn.getEntityType())
            .getAspectSpec(aspectName);
    if (aspectSpec == null) {
      return;
    }
    final EnvelopedAspect read = readLatestAspect(opContext, assetUrn, aspectName, aspectSpec);
    if (read == null) {
      return;
    }
    final Function<Aspect, AtomicReference<Aspect>> removeForm =
        current -> {
          final Forms updated =
              DeleteEntityUtils.removeFormFromForms(new Forms(current.data()), deletedUrn);
          if (updated == null) {
            return null;
          }
          return new AtomicReference<>(new Aspect(updated.data()));
        };
    final AtomicReference<Aspect> updated = removeForm.apply(read.getValue());
    if (updated == null) {
      return;
    }
    if (formsPass != null && formExistsAgain(opContext, deletedUrn, formsPass)) {
      // Checked again after the read: a recreate that assigned the form between the check before
      // this asset and the read is in what was read, at the version read, so the write would
      // strip it.
      cascade.recordOutcome("referencing_asset_kept_form_exists");
      return;
    }
    writeIfUnchanged(
        opContext,
        assetUrn,
        aspectName,
        aspectSpec,
        read.getValue(),
        ConditionalWriteValidator.resolveAspectVersion(read),
        hasStoredVersion(read),
        updated.get(),
        removeForm,
        cascade,
        formsPass,
        deletedUrn);
  }

  /**
   * Hard-deletes an entity that only exists for the deleted one. With conditional reference writes
   * on, the versions of its aspects are captured first and the key is deleted only if nothing was
   * written since. Otherwise the entity stays with its newer rows and only the captured aspects are
   * removed. A kept entity is logged and counted as the cascade outcome {@code
   * referencing_entity_kept}, which is not an error. One with no key row is logged and counted as
   * the error {@code referencing_entity_missing}.
   */
  private void deleteReferencingEntity(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nullable final CascadeOperationContext cascade) {
    if (!_conditionalReferenceWrites) {
      _entityService.deleteUrn(opContext, urn);
      return;
    }
    final Optional<DeleteCeiling> ceiling = _entityService.captureDeleteCeiling(opContext, urn);
    if (ceiling.isEmpty()) {
      log.warn("Reference cleanup did not delete {}: it has no key row to capture", urn);
      if (cascade != null) {
        cascade.recordError("referencing_entity_missing");
      }
      return;
    }
    final RollbackRunResult deleted = _entityService.deleteUrn(opContext, urn, ceiling.get());
    final boolean keyDeleted =
        deleted.getRollbackResults().stream()
            .map(RollbackResult::getKeyAffected)
            .anyMatch(Boolean.TRUE::equals);
    if (!keyDeleted) {
      log.warn(
          "Reference cleanup kept {}: it was written to after its versions were captured, so only"
              + " what it had then was deleted",
          urn);
      if (cascade != null) {
        cascade.recordOutcome("referencing_entity_kept");
      }
    }
  }

  /**
   * Get the names of all the aspects that need to be updated when the deleted urn is removed.
   *
   * <p>TODO: extend this to support other types of deletes and be more dynamic depending on aspects
   * that the asset has
   */
  private List<String> getAspectsToUpdate(
      @Nonnull final Urn deletedUrn, @Nonnull final Urn assetUrn) {
    if (deletedUrn.getEntityType().equals("form")) {
      return ImmutableList.of("forms");
    }
    if (deletedUrn.getEntityType().equals("structuredProperty")
        && assetUrn.getEntityType().equals("form")) {
      return ImmutableList.of("formInfo");
    }
    return new ArrayList<>();
  }

  /**
   * Determine whether the asset referencing the deleted urn should be deleted itself.
   *
   * <p>TODO: extend this to support other types of deletes and be more dynamic depending on aspects
   * that the asset has
   */
  private boolean shouldDeleteAssetReferencingUrn(
      @Nonnull final Urn assetUrn, @Nonnull final Urn deletedUrn) {
    if (assetUrn.getEntityType().equals("test") && deletedUrn.getEntityType().equals("form")) {
      return true;
    }
    return false;
  }

  @Nullable
  private MetadataChangeProposal updateAspectForSearchReference(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn assetUrn,
      @Nonnull final Urn deletedUrn,
      @Nonnull final String aspectName) {
    if (aspectName.equals("forms")) {
      return updateFormsAspect(opContext, assetUrn, deletedUrn);
    }
    if (aspectName.equals("formInfo") && deletedUrn.getEntityType().equals("structuredProperty")) {
      return updateFormInfoAspect(opContext, assetUrn, deletedUrn);
    }
    return null;
  }

  @Nullable
  private MetadataChangeProposal updateFormsAspect(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn assetUrn,
      @Nonnull final Urn deletedUrn) {
    RecordTemplate record = _entityService.getLatestAspect(opContext, assetUrn, "forms");
    if (record == null) return null;

    return DeleteEntityUtils.removeFormFromFormsAspect(
        new Forms(record.data()), assetUrn, deletedUrn);
  }

  @Nullable
  private MetadataChangeProposal updateFormInfoAspect(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn assetUrn,
      @Nonnull final Urn deletedUrn) {
    RecordTemplate record = _entityService.getLatestAspect(opContext, assetUrn, "formInfo");
    if (record == null) return null;

    return DeleteEntityUtils.createFormInfoUpdateProposal(
        new FormInfo(record.data()), assetUrn, deletedUrn);
  }

  private AuditStamp createAuditStamp() {
    return new AuditStamp()
        .setActor(UrnUtils.getUrn(Constants.SYSTEM_ACTOR))
        .setTime(System.currentTimeMillis());
  }

  /**
   * Find and delete files from object storage when their referenced entity is being deleted. This
   * method finds all DataHub file entities that reference the deleted entity via the
   * referencedByAsset field, deletes them from object storage, and soft-deletes the file entities.
   *
   * @param opContext the operation context
   * @param deletedUrn the URN of the entity being deleted
   * @param dryRun if true, only count files without deleting them
   * @return the number of files processed
   */
  private int deleteFileReferences(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn deletedUrn,
      final boolean dryRun,
      @Nullable final CascadeOperationContext cascade) {

    Filter filter = DeleteEntityUtils.getFilterForFileDeletion(deletedUrn);
    List<String> entityNames = ImmutableList.of(Constants.DATAHUB_FILE_ENTITY_NAME);

    int totalFileCount = 0;
    String scrollId = null;

    do {
      AssetScrollResult result =
          scrollForAssets(
              opContext, new AssetScrollResult(), filter, entityNames, scrollId, dryRun);

      totalFileCount += result.totalAssetCount;
      scrollId = dryRun ? null : result.scrollId;

      if (!dryRun) {
        result.assets.forEach(
            fileUrn -> {
              try {
                deleteFileAndStorageObject(opContext, fileUrn, deletedUrn);
                if (cascade != null) {
                  cascade.recordEntityProcessed();
                }
              } catch (Exception e) {
                log.error(
                    "Failed to process file deletion for urn: {} referenced by deleted entity: {}",
                    fileUrn,
                    deletedUrn,
                    e);
                if (cascade != null) {
                  cascade.recordError("file_delete_failed");
                }
              }
            });
      }
    } while (scrollId != null);

    if (totalFileCount > 0) {
      log.info("Processed {} file(s) referencing deleted entity: {}", totalFileCount, deletedUrn);
    }

    return totalFileCount;
  }

  /**
   * Delete a file from object storage and soft-delete the DataHub file entity. This ensures the
   * file is removed from storage and marked as deleted in DataHub for audit purposes.
   *
   * @param opContext the operation context
   * @param fileUrn the URN of the file to delete
   * @param deletedEntityUrn the URN of the entity being deleted (for logging)
   */
  private void deleteFileAndStorageObject(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn fileUrn,
      @Nonnull final Urn deletedEntityUrn) {

    log.info(
        "Processing file cleanup for file: {} (referenced by deleted entity: {})",
        fileUrn,
        deletedEntityUrn);

    try {
      // Get file info to retrieve storage location
      RecordTemplate record =
          _entityService.getLatestAspect(
              opContext, fileUrn, Constants.DATAHUB_FILE_INFO_ASPECT_NAME);

      if (record == null) {
        log.warn("Could not retrieve file info for urn: {}, skipping cleanup", fileUrn);
        return;
      }

      DataHubFileInfo fileInfo = new DataHubFileInfo(record.data());

      // Delete from object storage when client is available and file has storage location
      if (_objectStorageClient != null
          && _objectStorageClient.isConfigured()
          && fileInfo.hasBucketStorageLocation()) {
        BucketStorageLocation location = fileInfo.getBucketStorageLocation();
        String bucket = location.getStorageBucket();
        String key = location.getStorageKey();

        try {
          _objectStorageClient.deleteObject(new ObjectStorageReference(bucket, key));
          log.info(
              "Successfully deleted file from object storage: bucket={}, key={}, urn={}",
              bucket,
              key,
              fileUrn);
        } catch (Exception e) {
          log.error(
              "Failed to delete file from object storage for urn: {}. Will continue with soft-delete to avoid "
                  + "leaving entity in inconsistent state. Manual cleanup may be required.",
              fileUrn,
              e);
        }
      } else {
        log.warn(
            "Object storage not configured or file has no storage location, skipping object deletion for file: {}",
            fileUrn);
      }

      // Soft delete the file entity
      MetadataChangeProposal softDeleteMcp = DeleteEntityUtils.buildSoftDeleteProposal(fileUrn);
      _entityService.ingestProposal(opContext, softDeleteMcp, createAuditStamp(), true);
      log.info("Soft-deleted DataHub file entity: {}", fileUrn);

    } catch (Exception e) {
      log.error("Failed to process file deletion for urn: {}", fileUrn, e);
      throw new RuntimeException("Failed to delete file: " + fileUrn, e);
    }
  }

  @AllArgsConstructor
  @Data
  private static class DeleteEntityServiceError {
    String message;
    DeleteEntityServiceErrorReason reason;
    Map<String, Object> context;
  }

  private enum DeleteEntityServiceErrorReason {
    ENTITY_SERVICE_ASPECT_NOT_FOUND,
    ENTITY_REGISTRY_SPEC_NOT_FOUND,
    MCP_PROCESSOR_FAILED,
    ASPECT_DELETE_FAILED,
    CLONE_FAILED,
  }

  @AllArgsConstructor
  @Data
  private static class EnrichedAspect {
    String name;
    Aspect aspect;
    AspectSpec spec;

    /** The version as read; set only when reference removals are written conditionally. */
    @Nullable Long version;

    /** Whether the aspect as read has a version in its system metadata. */
    boolean versionStored;
  }
}
