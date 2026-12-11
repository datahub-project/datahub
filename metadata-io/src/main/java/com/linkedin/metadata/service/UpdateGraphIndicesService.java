package com.linkedin.metadata.service;

import static com.linkedin.metadata.Constants.FORCE_INDEXING_KEY;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_OF_RELATIONSHIP_NAME;
import static com.linkedin.metadata.search.utils.QueryUtils.createRelationshipFilter;
import static com.linkedin.metadata.search.utils.QueryUtils.newRelationshipFilter;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.EdgeUrnType;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchIndicesService;
import com.linkedin.metadata.entity.ebean.batch.MCLItemImpl;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.graph.EdgeDiff;
import com.linkedin.metadata.graph.GraphIndexUtils;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.elastic.utils.GraphQueryConstants;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.LogicalValueType;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class UpdateGraphIndicesService implements SearchIndicesService {
  private static final String GRAPH_DIFF_MODE_REMOVE_METRIC = "diff_remove_edge";
  private static final String GRAPH_DIFF_MODE_ADD_METRIC = "diff_add_edge";
  private static final String GRAPH_DIFF_MODE_UPDATE_METRIC = "diff_update_edge";
  private List<String> fineGrainedLineageNotAllowedForPlatforms;

  public static UpdateGraphIndicesService withService(GraphService graphService) {
    return new UpdateGraphIndicesService(graphService);
  }

  private final GraphService graphService;

  @Nullable private final VersionSnapshotRules snapshotRules;

  /** Entity types whose snapshot policy couldn't be read, so the failure is logged once. */
  private final Set<String> unreadableSnapshotPolicies = ConcurrentHashMap.newKeySet();

  /** See {@link #registryDestinationTypes}. */
  private volatile RegistryDestinationTypes registryDestinationTypes;

  @Getter private final boolean graphStatusEnabled;
  @Getter private final boolean structuredPropertyGraphEdgesEnabled;

  @Getter @Setter @VisibleForTesting private boolean graphDiffMode;

  @VisibleForTesting
  public void setFineGrainedLineageNotAllowedForPlatforms(List<String> platforms) {
    this.fineGrainedLineageNotAllowedForPlatforms = platforms;
  }

  private static final Set<ChangeType> UPDATE_CHANGE_TYPES =
      ImmutableSet.of(
          ChangeType.CREATE,
          ChangeType.CREATE_ENTITY,
          ChangeType.UPSERT,
          ChangeType.RESTATE,
          ChangeType.PATCH);

  public UpdateGraphIndicesService(GraphService graphService) {
    this(graphService, true, true, true, Collections.emptyList(), null);
  }

  /**
   * @param snapshotRules the version snapshot policy, read for the relationships a snapshot keeps
   *     to other snapshots; null (tests and {@link #withService}) keeps only their VersionOf edges
   */
  public UpdateGraphIndicesService(
      GraphService graphService,
      boolean graphDiffMode,
      boolean graphStatusEnabled,
      boolean structuredPropertyGraphEdgesEnabled,
      List<String> fineGrainedLineageNotAllowedForPlatforms,
      @Nullable VersionSnapshotRules snapshotRules) {
    this.graphService = graphService;
    this.graphDiffMode = graphDiffMode;
    this.graphStatusEnabled = graphStatusEnabled;
    this.structuredPropertyGraphEdgesEnabled = structuredPropertyGraphEdgesEnabled;
    this.fineGrainedLineageNotAllowedForPlatforms = fineGrainedLineageNotAllowedForPlatforms;
    this.snapshotRules = snapshotRules;
  }

  @Override
  public void handleChangeEvent(
      @Nonnull OperationContext opContext, @Nonnull final MetadataChangeLog event) {
    handleChangeEvents(opContext, java.util.Collections.singletonList(event));
  }

  @Override
  public void handleChangeEvents(
      @Nonnull OperationContext opContext, @Nonnull final Collection<MetadataChangeLog> events) {
    for (MetadataChangeLog event : events) {
      MCLItemImpl mclItem = MCLItemImpl.builder().build(event, opContext.getAspectRetriever());
      handleItem(opContext, mclItem, mclItem.getPreviousRecordTemplate(), true);
    }
  }

  /**
   * Updates the graph for an event built without its previous value, because a newer version wrote
   * that value and this version can't validate it (e.g. an enum symbol only the newer version
   * defines). {@code unvalidatedPrevious} is that value as deserialized here, or null if it can't
   * be; only its urns are read. An upsert diffs against it, or replaces the edges of the new
   * value's relationship types when it is null. A delete removes its edges. As for any upsert, the
   * edges to entity types this version doesn't know are left as they are (see {@link
   * #handleUpdateChangeEvent}).
   */
  public void handleChangeEventWithUnvalidatedPrevious(
      @Nonnull OperationContext opContext,
      @Nonnull final MetadataChangeLog event,
      @Nullable final RecordTemplate unvalidatedPrevious) {
    MCLItemImpl mclItem = MCLItemImpl.builder().build(event, opContext.getAspectRetriever());
    handleItem(opContext, mclItem, unvalidatedPrevious, unvalidatedPrevious != null);
  }

  private void handleItem(
      @Nonnull final OperationContext opContext,
      @Nonnull final MCLItem mclItem,
      @Nullable final RecordTemplate previousAspect,
      final boolean diffable) {
    try {
      if (UPDATE_CHANGE_TYPES.contains(mclItem.getChangeType())) {
        handleUpdateChangeEvent(opContext, mclItem, previousAspect, diffable);

        if (graphStatusEnabled && mclItem.getAspectName().equals(STATUS_ASPECT_NAME)) {
          handleStatusUpdateChangeEvent(opContext, mclItem);
        }
      } else if (mclItem.getChangeType() == ChangeType.DELETE) {
        handleDeleteChangeEvent(opContext, mclItem, previousAspect);

        if (graphStatusEnabled && mclItem.getAspectName().equals(STATUS_ASPECT_NAME)) {
          handleStatusUpdateChangeEvent(opContext, mclItem);
        }
      }
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  private void handleStatusUpdateChangeEvent(
      @Nonnull final OperationContext opContext, @Nonnull final MCLItem item) {
    final Boolean removed;
    if (ChangeType.DELETE.equals(item.getChangeType())) {
      removed = false;
    } else if (ChangeType.RESTATE.equals(item.getChangeType())
        || item.getPreviousRecordTemplate() == null
        || !item.getPreviousAspect(Status.class).equals(item.getAspect(Status.class))) {
      removed = item.getAspect(Status.class).isRemoved();
    } else {
      removed = null;
    }

    if (removed != null) {
      graphService.setEdgeStatus(opContext, item.getUrn(), removed, EdgeUrnType.values());
    }
  }

  /**
   * This very important method processes {@link MetadataChangeLog} events that represent changes to
   * the Metadata Graph.
   *
   * <p>In particular, it handles updating the Search, Graph, Timeseries, and System Metadata stores
   * in response to a given change type to reflect the changes present in the new aspect.
   *
   * @param event the change event to be processed.
   * @param previousAspect the value the event replaces, to diff against
   * @param diffable false when there is no previous value to diff against, so the edges of the new
   *     value's relationship types are replaced even in diff mode
   */
  private void handleUpdateChangeEvent(
      @Nonnull final OperationContext opContext,
      @Nonnull final MCLItem event,
      @Nullable final RecordTemplate previousAspect,
      final boolean diffable)
      throws IOException {

    final AspectSpec aspectSpec = event.getAspectSpec();
    final Urn urn = event.getUrn();

    RecordTemplate aspect = event.getRecordTemplate();

    // With entity tolerance on, edges to entity types this version doesn't know (written by a
    // newer version) are left as they are (see knownDestinations). Building the item removed the
    // references to those types, whole list elements with them, so for an aspect whose MCL still
    // holds such references the graph is computed from the MCL's value instead: the known edges
    // of those elements are kept, added and removed like any other. Restore indices sends values
    // already stripped on read, so the edges to unknown types are kept even when the MCL holds
    // none of them. An aspect that yields no edges isn't read again.
    final EntityRegistry registry = opContext.getEntityRegistry();
    final boolean leaveUnknownDestinations = handling().toleratesUnknownEntityAspect();
    RecordTemplate graphAspect = aspect;
    RecordTemplate graphPrevious = previousAspect;
    if (leaveUnknownDestinations && mayHaveEdges(aspectSpec)) {
      final RecordTemplate storedAspect =
          asStored(event.getMetadataChangeLog().getAspect(), aspectSpec, aspect);
      final RecordTemplate storedPrevious =
          event.getMetadataChangeLog().hasPreviousAspectValue()
              ? asStored(
                  event.getMetadataChangeLog().getPreviousAspectValue(), aspectSpec, previousAspect)
              : previousAspect;
      if (referencesUnknownEntityType(storedAspect, registry)
          || referencesUnknownEntityType(storedPrevious, registry)) {
        graphAspect = storedAspect;
        graphPrevious = storedPrevious;
      }
    }

    // Version snapshots are inert: their references stay in their aspects as data. The only edges
    // they draw are VersionOf (version-set membership) and edges to other snapshots whose
    // relationship their policy lists.
    final boolean snapshotEvent =
        VersionSnapshotMarker.isSnapshotEvent(
            urn, event.getSystemMetadata(), event.getPreviousSystemMetadata());

    // For all aspects, attempt to update Graph
    SystemMetadata systemMetadata = event.getSystemMetadata();
    final boolean diffGraph =
        graphDiffMode
            && diffable
            && (systemMetadata == null
                || systemMetadata.getProperties() == null
                || !Boolean.parseBoolean(systemMetadata.getProperties().get(FORCE_INDEXING_KEY)));
    if (diffGraph) {
      updateGraphServiceDiff(
          opContext,
          urn,
          aspectSpec,
          graphPrevious,
          graphAspect,
          event.getMetadataChangeLog(),
          leaveUnknownDestinations,
          snapshotEvent);
    } else {
      updateGraphService(
          opContext,
          urn,
          aspectSpec,
          graphAspect,
          event.getMetadataChangeLog(),
          leaveUnknownDestinations,
          snapshotEvent);
    }

    if (structuredPropertyGraphEdgesEnabled) {
      if (STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName())) {
        updateStructuredPropertyGraphEdges(
            opContext, urn, previousAspect, aspect, systemMetadata, !diffGraph, snapshotEvent);
      }

      if (STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME.equals(aspectSpec.getName())
          && valueTypeChangedAwayFromUrn(previousAspect, aspect)) {
        graphService.removeEdgesByLifecycleOwner(opContext, urn);
      }
    }
  }

  private static boolean valueTypeChangedAwayFromUrn(
      @Nullable final RecordTemplate previousAspect, @Nullable final RecordTemplate newAspect) {
    if (previousAspect == null) {
      return false;
    }
    final boolean wasUrn =
        StructuredPropertyUtils.getLogicalValueType(
                new StructuredPropertyDefinition(previousAspect.data()))
            == LogicalValueType.URN;
    final boolean isUrn =
        newAspect != null
            && StructuredPropertyUtils.getLogicalValueType(
                    new StructuredPropertyDefinition(newAspect.data()))
                == LogicalValueType.URN;
    return wasUrn && !isUrn;
  }

  /**
   * Materializes graph edges for URN-valued, {@code isRelationship} structured-property
   * assignments. The {@code structuredProperties} aspect has no {@code @Relationship} specs for
   * {@link GraphIndexUtils} to read, so its edges are computed here instead.
   *
   * @param snapshotEvent when true, only the edges a version snapshot may draw are added
   */
  private void updateStructuredPropertyGraphEdges(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nullable final RecordTemplate previousAspect,
      @Nullable final RecordTemplate newAspect,
      @Nullable final SystemMetadata systemMetadata,
      final boolean replace,
      final boolean snapshotEvent) {
    final StructuredProperties previous =
        previousAspect != null && !replace ? new StructuredProperties(previousAspect.data()) : null;
    final StructuredProperties current =
        newAspect != null ? new StructuredProperties(newAspect.data()) : null;
    final Map<Urn, Map<String, Aspect>> propertyAspects =
        StructuredPropertyGraphEdgeExtractor.resolvePropertyAspects(
            opContext, Stream.of(previous, current).filter(Objects::nonNull).toList());
    final List<Edge> extracted =
        StructuredPropertyGraphEdgeExtractor.extractEdges(
            urn, current, propertyAspects, systemMetadata);
    final Set<Edge> newEdges =
        new LinkedHashSet<>(
            snapshotEvent ? VersionSnapshotMarkers.snapshotEdges(opContext, extracted) : extracted);

    if (replace) {
      // With no previous value to diff against, stale edges are found by their marker.
      graphService.removeOutgoingEdgesBySource(
          opContext, urn, StructuredPropertyGraphEdgeExtractor.EDGE_SOURCE_VALUE, newEdges);
      newEdges.forEach(edge -> graphService.addEdge(opContext, edge));
      return;
    }

    final Set<Edge> previousEdges =
        new LinkedHashSet<>(
            StructuredPropertyGraphEdgeExtractor.extractEdges(
                urn, previous, propertyAspects, systemMetadata));
    for (Edge edge : previousEdges) {
      if (!newEdges.contains(edge)) {
        log.debug("Removing structured-property edge: {}", edge);
        graphService.removeEdge(opContext, edge);
      }
    }
    for (Edge edge : newEdges) {
      if (!previousEdges.contains(edge)) {
        log.debug("Adding structured-property edge: {}", edge);
        graphService.addEdge(opContext, edge);
      }
    }
  }

  /**
   * This very important method processes {@link MetadataChangeLog} deletion events to cleanup the
   * Metadata Graph when an aspect or entity is removed.
   *
   * <p>In particular, it handles updating the Search, Graph, Timeseries, and System Metadata stores
   * to reflect the deletion of a particular aspect.
   *
   * <p>Note that if an entity's key aspect is deleted, the entire entity will be purged from
   * search, graph, timeseries, etc.
   *
   * @param event the change event to be processed.
   * @param previousAspect the deleted value, whose edges are removed
   */
  private void handleDeleteChangeEvent(
      @Nonnull final OperationContext opContext,
      @Nonnull final MCLItem event,
      @Nullable final RecordTemplate previousAspect) {

    final EntitySpec entitySpec = event.getEntitySpec();
    final Urn urn = event.getUrn();

    AspectSpec aspectSpec = entitySpec.getAspectSpec(event.getAspectName());
    if (aspectSpec == null) {
      throw new RuntimeException(
          String.format(
              "Failed to retrieve Aspect Spec for entity with name %s, aspect with name %s. Cannot update indices for MCL.",
              urn.getEntityType(), event.getAspectName()));
    }

    final RecordTemplate aspect =
        previousAspect != null ? previousAspect : event.getRecordTemplate();
    Boolean isDeletingKey = event.getAspectName().equals(entitySpec.getKeyAspectName());

    final boolean snapshotEvent =
        VersionSnapshotMarker.isSnapshotEvent(
            urn, event.getSystemMetadata(), event.getPreviousSystemMetadata());
    if (!aspectSpec.isTimeseries()) {
      deleteGraphData(
          opContext,
          urn,
          aspectSpec,
          aspect,
          isDeletingKey,
          event.getMetadataChangeLog(),
          snapshotEvent);

      if (structuredPropertyGraphEdgesEnabled
          && !isDeletingKey
          && aspect != null
          && STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName())) {
        updateStructuredPropertyGraphEdges(
            opContext, urn, aspect, null, event.getSystemMetadata(), false, false);
      }
    }

    // Deleting the key is covered by removeNode, which also removes the edges whose lifecycleOwner
    // is the entity.
    if (structuredPropertyGraphEdgesEnabled
        && STRUCTURED_PROPERTY_ENTITY_NAME.equals(urn.getEntityType())
        && (STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME.equals(aspectSpec.getName())
            || STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME.equals(aspectSpec.getName()))) {
      graphService.removeEdgesByLifecycleOwner(opContext, urn);
    }
  }

  /**
   * Process snapshot and update graph index
   *
   * @param leaveUnknownDestinations when true, edges to entity types this version doesn't know are
   *     neither removed nor added
   * @param snapshotEvent when true, only the edges a version snapshot may draw are added
   */
  private void updateGraphService(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final AspectSpec aspectSpec,
      @Nonnull final RecordTemplate aspect,
      @Nonnull final MetadataChangeLog event,
      final boolean leaveUnknownDestinations,
      final boolean snapshotEvent) {
    final EntityRegistry registry = opContext.getEntityRegistry();
    Pair<List<Edge>, HashMap<Urn, Set<String>>> edgeAndRelationTypes =
        GraphIndexUtils.getEdgesAndRelationshipTypesFromAspect(
            urn,
            aspectSpec,
            aspect,
            event,
            true,
            fineGrainedLineageNotAllowedForPlatforms,
            registry);

    final List<Edge> edgesToAdd =
        knownDestinations(edgeAndRelationTypes.getFirst(), leaveUnknownDestinations, registry);
    final HashMap<Urn, Set<String>> urnToRelationshipTypesBeingAdded =
        edgeAndRelationTypes.getSecond();
    final Filter destinationFilter =
        leaveUnknownDestinations
            ? knownDestinationTypes(registry, edgesToAdd)
            : new Filter().setOr(new ConjunctiveCriterionArray());

    log.debug("Here's the relationship types found {}", urnToRelationshipTypesBeingAdded);
    if (!urnToRelationshipTypesBeingAdded.isEmpty()) {
      final Optional<Set<String>> included =
          snapshotEvent ? includedRelationships(urn, edgesToAdd) : Optional.of(Set.of());
      final boolean policyUnreadable = included.isEmpty();
      final Set<Urn> sources = removalSources(urn, urnToRelationshipTypesBeingAdded, snapshotEvent);
      for (Urn source : sources) {
        final Set<String> types =
            policyUnreadable
                ? versionOfOnly(urnToRelationshipTypesBeingAdded.get(source))
                : urnToRelationshipTypesBeingAdded.get(source);
        // An empty type set would match every relationship of the source.
        if (!types.isEmpty()) {
          graphService.removeEdgesFromNode(
              opContext,
              source,
              types,
              newRelationshipFilter(destinationFilter, RelationshipDirection.OUTGOING));
        }
      }
      final List<Edge> edgesToDraw =
          snapshotEvent
              ? VersionSnapshotMarkers.snapshotEdges(
                  opContext, edgesToAdd, included.orElse(Set.of()))
              : edgesToAdd;
      edgesToDraw.forEach(edge -> graphService.addEdge(opContext, edge));
    }
  }

  private void updateGraphServiceDiff(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final AspectSpec aspectSpec,
      @Nullable final RecordTemplate oldAspect,
      @Nonnull final RecordTemplate newAspect,
      @Nonnull final MetadataChangeLog event,
      final boolean leaveUnknownDestinations,
      final boolean snapshotEvent) {
    final EntityRegistry registry = opContext.getEntityRegistry();
    EdgeDiff edgeDiff =
        GraphIndexUtils.computeAspectEdgeDiff(
            urn,
            aspectSpec,
            oldAspect,
            newAspect,
            event,
            fineGrainedLineageNotAllowedForPlatforms,
            registry);
    if (snapshotEvent) {
      final List<Edge> declared = new ArrayList<>(edgeDiff.getEdgesToAdd());
      declared.addAll(edgeDiff.getEdgesToUpdate());
      final Optional<Set<String>> included = includedRelationships(urn, declared);
      edgeDiff =
          included.isPresent()
              ? VersionSnapshotMarkers.snapshotEdgeDiff(opContext, edgeDiff, included.get())
              : VersionSnapshotMarkers.versionOfChangesOnly(edgeDiff);
    }

    // Edges to add
    final List<Edge> additiveDifference =
        knownDestinations(edgeDiff.getEdgesToAdd(), leaveUnknownDestinations, registry);

    // Edges to remove
    final List<Edge> subtractiveDifference =
        knownDestinations(edgeDiff.getEdgesToRemove(), leaveUnknownDestinations, registry);

    // Edges to update
    final List<Edge> mergedEdges =
        knownDestinations(edgeDiff.getEdgesToUpdate(), leaveUnknownDestinations, registry);

    // Remove any old edges that no longer exist first
    if (!subtractiveDifference.isEmpty()) {
      log.debug("Removing edges: {}", subtractiveDifference);
      subtractiveDifference.forEach(edge -> graphService.removeEdge(opContext, edge));
      opContext
          .getMetricUtils()
          .ifPresent(
              metricUtils ->
                  metricUtils.increment(
                      this.getClass(),
                      GRAPH_DIFF_MODE_REMOVE_METRIC,
                      subtractiveDifference.size()));
    }

    // Then add new edges
    if (!additiveDifference.isEmpty()) {
      log.debug("Adding edges: {}", additiveDifference);
      additiveDifference.forEach(edge -> graphService.addEdge(opContext, edge));
      opContext
          .getMetricUtils()
          .ifPresent(
              metricUtils ->
                  metricUtils.increment(
                      this.getClass(), GRAPH_DIFF_MODE_ADD_METRIC, additiveDifference.size()));
    }

    // Then update existing edges
    if (!mergedEdges.isEmpty()) {
      log.debug("Updating edges: {}", mergedEdges);
      mergedEdges.forEach(edge -> graphService.upsertEdge(opContext, edge));
      opContext
          .getMetricUtils()
          .ifPresent(
              metricUtils ->
                  metricUtils.increment(
                      this.getClass(), GRAPH_DIFF_MODE_UPDATE_METRIC, mergedEdges.size()));
    }
  }

  /**
   * The aspect as stored, read from the MCL; {@code fallback} when there is none or it's
   * unreadable.
   */
  private static RecordTemplate asStored(
      @Nullable final GenericAspect stored,
      @Nonnull final AspectSpec aspectSpec,
      @Nullable final RecordTemplate fallback) {
    if (stored == null) {
      return fallback;
    }
    try {
      return GenericRecordUtils.deserializeAspect(
          stored.getValue(), stored.getContentType(), aspectSpec);
    } catch (RuntimeException unreadable) {
      return fallback;
    }
  }

  /**
   * The edges, without those whose destination's entity type this version doesn't know when {@code
   * leaveUnknownDestinations}. Only the destination's own type is checked, as {@link
   * #knownDestinationTypes} does for the replace's delete-by-query.
   */
  private static List<Edge> knownDestinations(
      @Nonnull final List<Edge> edges,
      final boolean leaveUnknownDestinations,
      @Nonnull final EntityRegistry registry) {
    if (!leaveUnknownDestinations) {
      return edges;
    }
    return edges.stream()
        .filter(edge -> registry.findEntitySpec(edge.getDestination().getEntityType()).isPresent())
        .toList();
  }

  /**
   * Matches edges whose destination's entity type this version knows. The match on the stored type
   * is exact while registry lookups ignore case, so each type is matched as the registry names it
   * and in lower case, and the types of {@code edges} as they are spelled in their urns. An edge to
   * a known type spelled in another case, and no longer in the aspect, isn't matched.
   */
  private Filter knownDestinationTypes(
      @Nonnull final EntityRegistry registry, @Nonnull final List<Edge> edges) {
    final RegistryDestinationTypes known = registryDestinationTypes(registry);
    // Usually every edge's type is spelled as the registry names it (or in lower case), so the
    // registry's own filter applies as it is.
    if (edges.stream().allMatch(edge -> known.types().contains(edgeDestinationType(edge)))) {
      return known.filter();
    }
    final SortedSet<String> types = new TreeSet<>(known.types());
    edges.forEach(edge -> types.add(edgeDestinationType(edge)));
    return destinationTypeFilter(types);
  }

  /**
   * The registry's entity types, as named and in lower case, and the filter matching them. They
   * don't change between events, so they are built once and rebuilt only for another registry, or
   * when entity types are added to this one (plugin registries are merged into it in place).
   */
  private RegistryDestinationTypes registryDestinationTypes(
      @Nonnull final EntityRegistry registry) {
    final Map<String, EntitySpec> specs = registry.getEntitySpecs();
    final RegistryDestinationTypes cached = registryDestinationTypes;
    if (cached != null && cached.registry() == registry && cached.specCount() == specs.size()) {
      return cached;
    }
    final SortedSet<String> types = new TreeSet<>();
    specs
        .values()
        .forEach(
            spec -> {
              types.add(spec.getName());
              types.add(spec.getName().toLowerCase());
            });
    final Filter filter = destinationTypeFilter(types);
    // Shared by every event, so nothing may change it.
    filter.data().makeReadOnly();
    final RegistryDestinationTypes built =
        new RegistryDestinationTypes(
            registry, specs.size(), Collections.unmodifiableSortedSet(types), filter);
    registryDestinationTypes = built;
    return built;
  }

  private static String edgeDestinationType(@Nonnull final Edge edge) {
    return edge.getDestination().getEntityType();
  }

  private static Filter destinationTypeFilter(@Nonnull final Set<String> types) {
    return new Filter()
        .setOr(
            new ConjunctiveCriterionArray(
                new ConjunctiveCriterion()
                    .setAnd(
                        new CriterionArray(
                            CriterionUtils.buildCriterion(
                                GraphQueryConstants.DESTINATION + ".entityType",
                                Condition.EQUAL,
                                types)))));
  }

  private record RegistryDestinationTypes(
      EntityRegistry registry, int specCount, SortedSet<String> types, Filter filter) {}

  /**
   * Whether the aspect can yield graph edges. The aspects whose schema field edges {@link
   * GraphIndexUtils} builds by hand have relationship fields too.
   */
  private static boolean mayHaveEdges(@Nonnull final AspectSpec aspectSpec) {
    return !aspectSpec.getRelationshipFieldSpecs().isEmpty();
  }

  private static boolean referencesUnknownEntityType(
      @Nullable final RecordTemplate aspect, @Nonnull final EntityRegistry registry) {
    return aspect != null && handling().aspectReferencesUnknownEntityType(aspect, registry);
  }

  /**
   * The sources whose edges an event may clear by relationship type. A snapshot event clears only
   * its own and its column copies' edges ({@link VersionSnapshotMarkers#snapshotRemovalSources}).
   */
  @Nonnull
  private static Set<Urn> removalSources(
      @Nonnull Urn urn,
      @Nonnull Map<Urn, Set<String>> relationshipTypesBySource,
      boolean snapshotEvent) {
    return snapshotEvent
        ? VersionSnapshotMarkers.snapshotRemovalSources(urn, relationshipTypesBySource.keySet())
        : relationshipTypesBySource.keySet();
  }

  /**
   * The relationships a snapshot of {@code urn}'s type keeps to other snapshots, read from its
   * policy only when some edge could use them; empty when the policy can't be read. The event's
   * type is the right one to read: an edge whose source isn't the event's entity is either lineage,
   * which no policy can list, or comes from the snapshot's own columns (e.g. ForeignKeyTo from its
   * fields). Column copies keep only VersionOf, and so does a service built without rules (tests).
   */
  @Nonnull
  private Optional<Set<String>> includedRelationships(
      @Nonnull Urn urn, @Nonnull Collection<Edge> edges) {
    final boolean onlyVersionOf =
        edges.stream()
            .allMatch(edge -> VERSION_OF_RELATIONSHIP_NAME.equals(edge.getRelationshipType()));
    final boolean isColumnCopy = SCHEMA_FIELD_ENTITY_NAME.equals(urn.getEntityType());
    if (onlyVersionOf || isColumnCopy || snapshotRules == null) {
      return Optional.of(Set.of());
    }
    final String entityType = urn.getEntityType();
    try {
      return Optional.of(
          snapshotRules.rule(entityType).map(SnapshotRule::includedRelationships).orElse(Set.of()));
    } catch (RuntimeException e) {
      if (unreadableSnapshotPolicies.add(entityType)) {
        log.error(
            "Could not read the version snapshot policy of {}; its snapshot events change only"
                + " VersionOf edges and leave their other edges as they are",
            entityType,
            e);
      }
      return Optional.empty();
    }
  }

  @Nonnull
  private static Set<String> versionOfOnly(@Nonnull Set<String> relationshipTypes) {
    return relationshipTypes.contains(VERSION_OF_RELATIONSHIP_NAME)
        ? Set.of(VERSION_OF_RELATIONSHIP_NAME)
        : Set.of();
  }

  private void deleteGraphData(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final AspectSpec aspectSpec,
      @Nullable final RecordTemplate aspect,
      @Nonnull final Boolean isKeyAspect,
      @Nonnull final MetadataChangeLog event,
      final boolean snapshotEvent) {
    if (isKeyAspect) {
      graphService.removeNode(opContext, urn);
      return;
    }

    if (aspect != null) {
      Pair<List<Edge>, HashMap<Urn, Set<String>>> edgeAndRelationTypes =
          GraphIndexUtils.getEdgesAndRelationshipTypesFromAspect(
              urn,
              aspectSpec,
              aspect,
              event,
              true,
              fineGrainedLineageNotAllowedForPlatforms,
              opContext.getEntityRegistry());

      final HashMap<Urn, Set<String>> urnToRelationshipTypesBeingRemoved =
          edgeAndRelationTypes.getSecond();
      if (!urnToRelationshipTypesBeingRemoved.isEmpty()) {
        for (Urn source : removalSources(urn, urnToRelationshipTypesBeingRemoved, snapshotEvent)) {
          graphService.removeEdgesFromNode(
              opContext,
              source,
              urnToRelationshipTypesBeingRemoved.get(source),
              createRelationshipFilter(
                  new Filter().setOr(new ConjunctiveCriterionArray()),
                  RelationshipDirection.OUTGOING));
        }
      }
    } else {
      log.warn(
          "Insufficient information to perform graph delete. Missing deleted aspect {} for entity {}",
          aspectSpec.getName(),
          urn);
    }
  }
}
