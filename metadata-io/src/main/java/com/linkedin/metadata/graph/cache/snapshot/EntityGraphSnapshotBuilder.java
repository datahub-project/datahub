package com.linkedin.metadata.graph.cache.snapshot;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.config.entitygraph.EntityGraphCacheProperties.ScopeMode;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.graph.cache.CacheStatus;
import com.linkedin.metadata.graph.cache.GraphBuildFailure;
import com.linkedin.metadata.graph.cache.GraphSnapshotSource;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.EntityGraphDefinition;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.ResolvedGraphEdge;
import com.linkedin.metadata.graph.cache.snapshot.EntityGraphSnapshot.DirectedEdge;
import com.linkedin.metadata.graph.cache.snapshot.TraversalCoverage.DirectionCoverage;
import com.linkedin.metadata.graph.cache.store.EntityGraphCacheKeys;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.extractor.FieldExtractor;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import io.datahubproject.metadata.context.OperationContext;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class EntityGraphSnapshotBuilder {

  private static final HexFormat HEX = HexFormat.of();
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final SortCriterion URN_SORT =
      new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING);

  @Value
  @Builder
  public static class BuildResult {
    EntityGraphSnapshot snapshot;
    CacheStatus status;
    String failureReason;
  }

  @Nonnull
  public BuildResult build(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nonnull GraphSnapshotSource source,
      @Nullable Collection<String> seeds) {
    // seeds is unused for FULL builds; seed-scoped builds use buildPartial().

    if (definition.getScope().getMode() == ScopeMode.PARTIAL) {
      throw new IllegalStateException(
          "PARTIAL graphs must be built via buildPartial(); graphId=" + definition.getGraphId());
    }

    if (source == GraphSnapshotSource.SEARCH) {
      return buildFullFromSearch(opContext, definition);
    }
    if (source == GraphSnapshotSource.GRAPH) {
      return buildFullFromGraph(opContext, definition);
    }
    return buildFailure(opContext, definition, "primary_full_unsupported");
  }

  @Nonnull
  private BuildResult buildFullFromSearch(
      @Nonnull OperationContext opContext, @Nonnull EntityGraphDefinition definition) {
    long startedAtMillis = System.currentTimeMillis();
    EdgeAccumulator accumulator = new EdgeAccumulator(definition);

    boolean anySearchable =
        definition.getResolvedEdges().stream().anyMatch(ResolvedGraphEdge::isSearchable);
    if (!anySearchable) {
      return buildFailure(opContext, definition, "search_not_configured");
    }

    boolean searchOk = buildFromSearch(opContext, definition, null, accumulator);
    if (accumulator.isScrollIncomplete()) {
      return buildFailure(opContext, definition, "scroll_incomplete");
    }
    if (!searchOk || accumulator.getEdges().isEmpty()) {
      return buildFailure(opContext, definition, searchOk ? "empty_snapshot" : "search_failed");
    }

    if (accumulator.isBypassed()) {
      return buildFailure(opContext, definition, accumulator.getBypassReason());
    }

    return snapshotFromEdges(
        definition,
        accumulator.getEdges(),
        GraphSnapshotSource.SEARCH.name(),
        EntityGraphCacheKeys.fullCacheKey(definition.getGraphId(), GraphSnapshotSource.SEARCH),
        TraversalCoverage.fullComplete(),
        startedAtMillis);
  }

  @Nonnull
  private BuildResult buildFullFromGraph(
      @Nonnull OperationContext opContext, @Nonnull EntityGraphDefinition definition) {
    long startedAtMillis = System.currentTimeMillis();
    EdgeAccumulator accumulator = new EdgeAccumulator(definition);
    boolean graphOk = buildFromGraph(opContext, definition, null, accumulator);
    if (accumulator.isScrollIncomplete()) {
      return buildFailure(opContext, definition, "scroll_incomplete");
    }
    if (!graphOk || accumulator.getEdges().isEmpty()) {
      return buildFailure(opContext, definition, graphOk ? "empty_snapshot" : "graph_failed");
    }

    if (accumulator.isBypassed()) {
      return buildFailure(opContext, definition, accumulator.getBypassReason());
    }

    return snapshotFromEdges(
        definition,
        accumulator.getEdges(),
        GraphSnapshotSource.GRAPH.name(),
        EntityGraphCacheKeys.fullCacheKey(definition.getGraphId(), GraphSnapshotSource.GRAPH),
        TraversalCoverage.fullComplete(),
        startedAtMillis);
  }

  @Nonnull
  public BuildResult buildPartial(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nonnull GraphSnapshotSource source,
      @Nonnull Collection<String> seeds,
      @Nonnull TraversalDirection direction,
      @Nullable List<DirectedEdge> existingEdges,
      @Nullable TraversalCoverage existingCoverage,
      @Nullable String existingCacheKey) {

    long startedAtMillis = System.currentTimeMillis();
    if (source == GraphSnapshotSource.SEARCH) {
      boolean anySearchable =
          definition.getResolvedEdges().stream().anyMatch(ResolvedGraphEdge::isSearchable);
      if (!anySearchable) {
        return buildFailure(opContext, definition, "search_not_configured");
      }
      if (direction != TraversalDirection.FORWARD) {
        return buildFailure(opContext, definition, "search_reverse_unsupported");
      }
    }

    if (source == GraphSnapshotSource.PRIMARY) {
      if (direction != TraversalDirection.FORWARD) {
        return buildFailure(opContext, definition, "primary_reverse_unsupported");
      }
    }

    Set<String> seedSet = seeds.stream().collect(Collectors.toCollection(LinkedHashSet::new));
    EdgeAccumulator accumulator = new EdgeAccumulator(definition);
    if (existingEdges != null) {
      for (DirectedEdge edge : existingEdges) {
        accumulator.addEdge(
            edge.getSourceUrn(),
            edge.getDestinationUrn(),
            edge.getRelationshipType(),
            definition.getBounds().getMaxVertices(),
            definition.getBounds().getMaxEdges().orElse(Integer.MAX_VALUE));
        if (accumulator.isBypassed()) {
          break;
        }
      }
    }

    int maxDepth = definition.getScope().getMaxDepth();
    RelationshipDirection scrollDirection =
        direction == TraversalDirection.FORWARD
            ? RelationshipDirection.OUTGOING
            : RelationshipDirection.INCOMING;

    Set<String> frontier = new LinkedHashSet<>(seedSet);
    Set<String> visited = new HashSet<>(seedSet);
    int exploredDepth = 0;
    String truncationReason = null;
    boolean scrollIncomplete = false;

    for (int depth = 0;
        depth < maxDepth && !frontier.isEmpty() && truncationReason == null;
        depth++) {
      Set<String> nextFrontier = new LinkedHashSet<>();

      for (String frontierUrn : frontier) {
        if (truncationReason != null) {
          break;
        }
        PartialScrollResult scrollResult =
            scrollPartialLayer(
                opContext, definition, source, Set.of(frontierUrn), scrollDirection, accumulator);
        if (scrollResult.isScrollIncomplete()) {
          scrollIncomplete = true;
        }
        if (accumulator.isBypassed()) {
          truncationReason = accumulator.getBypassReason();
          break;
        }

        for (String neighbor : scrollResult.getNeighbors()) {
          if (visited.add(neighbor)) {
            nextFrontier.add(neighbor);
          }
        }
      }

      exploredDepth = depth + 1;
      frontier = nextFrontier;
    }

    if (truncationReason == null && scrollIncomplete) {
      truncationReason = "scroll_incomplete";
    }
    if (truncationReason == null && accumulator.isBypassed()) {
      truncationReason = accumulator.getBypassReason();
    }

    boolean complete = truncationReason == null;
    DirectionCoverage directionCoverage =
        DirectionCoverage.builder()
            .direction(direction)
            .explored(true)
            .exploredDepth(exploredDepth)
            .configuredMaxDepth(maxDepth)
            .complete(complete)
            .truncationReason(truncationReason)
            .build();

    TraversalCoverage coverage =
        existingCoverage == null
            ? TraversalCoverage.builder().direction(directionCoverage).build()
            : existingCoverage.withDirection(directionCoverage);

    if (accumulator.isBypassed() && accumulator.getEdges().isEmpty()) {
      return buildFailure(opContext, definition, accumulator.getBypassReason());
    }

    List<DirectedEdge> edges = accumulator.getEdges();
    EntityGraphView buildView = new EntityGraphView(edges);
    edges = buildView.inducedComponentEdges(seedSet);
    if (edges.isEmpty()) {
      return buildFailure(
          opContext, definition, scrollIncomplete ? "scroll_incomplete" : "empty_component");
    }

    String fingerprint = topologyFingerprint(edges);
    String cacheKey =
        existingCacheKey != null
            ? existingCacheKey
            : EntityGraphCacheKeys.componentCacheKey(definition.getGraphId(), source, fingerprint);

    return snapshotFromEdges(definition, edges, source.name(), cacheKey, coverage, startedAtMillis);
  }

  @Nonnull
  private PartialScrollResult scrollPartialLayer(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nonnull GraphSnapshotSource source,
      @Nonnull Set<String> frontierUrns,
      @Nonnull RelationshipDirection scrollDirection,
      @Nonnull EdgeAccumulator accumulator) {

    if (source == GraphSnapshotSource.PRIMARY) {
      return scrollPartialLayerFromAspects(
          opContext, definition, frontierUrns, scrollDirection, accumulator);
    }
    if (source == GraphSnapshotSource.SEARCH) {
      return scrollPartialLayerFromSearch(
          opContext, definition, frontierUrns, scrollDirection, accumulator);
    }
    return scrollPartialLayerFromGraph(
        opContext, definition, frontierUrns, scrollDirection, accumulator);
  }

  @Nonnull
  private PartialScrollResult scrollPartialLayerFromAspects(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nonnull Set<String> frontierUrns,
      @Nonnull RelationshipDirection scrollDirection,
      @Nonnull EdgeAccumulator accumulator) {

    if (scrollDirection != RelationshipDirection.OUTGOING) {
      return new PartialScrollResult(Set.of(), false);
    }

    AspectRetriever aspectRetriever = opContext.getRetrieverContext().getAspectRetriever();
    EntityRegistry entityRegistry = aspectRetriever.getEntityRegistry();
    opContext
        .getMetricUtils()
        .ifPresent(m -> m.incrementMicrometer("entity.graph.build.primary_aspect", 1));

    Set<Urn> urns =
        frontierUrns.stream()
            .map(UrnUtils::getUrn)
            .collect(Collectors.toCollection(LinkedHashSet::new));
    Set<String> aspectNames =
        definition.getResolvedEdges().stream()
            .map(ResolvedGraphEdge::getAspectName)
            .filter(name -> name != null && !name.isBlank())
            .collect(Collectors.toCollection(LinkedHashSet::new));

    Map<Urn, Map<String, Aspect>> aspectBatch;
    try {
      aspectBatch = aspectRetriever.getLatestAspectObjects(opContext, urns, aspectNames);
    } catch (Exception e) {
      log.warn("Aspect batch read failed for graph {}", definition.getGraphId(), e);
      return new PartialScrollResult(Set.of(), true);
    }

    Set<String> neighbors = new LinkedHashSet<>();
    for (String frontierUrn : frontierUrns) {
      if (accumulator.isBypassed()) {
        break;
      }
      Urn urn = UrnUtils.getUrn(frontierUrn);
      Map<String, Aspect> aspectsForUrn = aspectBatch.getOrDefault(urn, Map.of());
      for (ResolvedGraphEdge resolved : definition.getResolvedEdges()) {
        if (accumulator.isBypassed()) {
          break;
        }
        Aspect aspect = aspectsForUrn.get(resolved.getAspectName());
        if (aspect == null) {
          continue;
        }
        AspectSpec aspectSpec =
            entityRegistry
                .getEntitySpec(urn.getEntityType())
                .getAspectSpec(resolved.getAspectName());
        if (aspectSpec == null) {
          continue;
        }
        RecordTemplate record =
            RecordUtils.toRecordTemplate(aspectSpec.getDataTemplateClass(), aspect.data());
        for (RelationshipFieldSpec relationshipField :
            matchingRelationshipFields(resolved, aspectSpec)) {
          Map<RelationshipFieldSpec, List<Object>> extracted =
              FieldExtractor.extractFields(record, List.of(relationshipField));
          for (Object value : extracted.getOrDefault(relationshipField, List.of())) {
            String destUrn = relationshipUrnToString(value);
            if (destUrn == null || destUrn.isBlank()) {
              continue;
            }
            accumulator.addEdge(
                frontierUrn,
                destUrn,
                resolved.getTriplet().getRelationshipType(),
                definition.getBounds().getMaxVertices(),
                definition.getBounds().getMaxEdges().orElse(Integer.MAX_VALUE));
            neighbors.add(destUrn);
          }
        }
      }
    }

    return new PartialScrollResult(neighbors, false);
  }

  @Nonnull
  private PartialScrollResult scrollPartialLayerFromGraph(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nonnull Set<String> frontierUrns,
      @Nonnull RelationshipDirection scrollDirection,
      @Nonnull EdgeAccumulator accumulator) {

    GraphRetriever graphRetriever = opContext.getRetrieverContext().getGraphRetriever();
    opContext
        .getMetricUtils()
        .ifPresent(m -> m.incrementMicrometer("entity.graph.build.graph_scroll", 1));

    Set<String> neighbors = new LinkedHashSet<>();
    boolean scrollIncomplete = false;

    Filter urnFilter =
        QueryUtils.newDisjunctiveFilter(
            CriterionUtils.buildCriterion(
                "urn",
                com.linkedin.metadata.query.filter.Condition.EQUAL,
                new ArrayList<>(frontierUrns)));

    for (ResolvedGraphEdge resolved : definition.getResolvedEdges()) {
      if (accumulator.isBypassed()) {
        break;
      }

      String sourceType = resolved.getTriplet().getSourceEntityType();
      String destType = resolved.getTriplet().getDestinationEntityType();
      String relType = resolved.getTriplet().getRelationshipType();

      RelatedEntitiesScrollResult result = null;
      do {
        result =
            graphRetriever.scrollRelatedEntities(
                Set.of(sourceType),
                urnFilter,
                Set.of(destType),
                QueryUtils.EMPTY_FILTER,
                Set.of(relType),
                QueryUtils.newRelationshipFilter(QueryUtils.EMPTY_FILTER, scrollDirection),
                Edge.EDGE_SORT_CRITERION,
                result == null ? null : result.getScrollId(),
                GraphRetriever.DEFAULT_EDGE_FETCH_LIMIT,
                null,
                null);

        if (result == null || result.getEntities() == null) {
          break;
        }

        for (RelatedEntities related : result.getEntities()) {
          if (accumulator.isBypassed()) {
            break;
          }
          addRelatedEdge(accumulator, related, relType, definition, neighbors);
        }

        if (result.getScrollId() != null && accumulator.isBypassed()) {
          break;
        }
      } while (result.getScrollId() != null && !accumulator.isBypassed());

      if (result != null && result.getScrollId() != null) {
        scrollIncomplete = true;
      }
    }

    return new PartialScrollResult(neighbors, scrollIncomplete);
  }

  @Nonnull
  private PartialScrollResult scrollPartialLayerFromSearch(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nonnull Set<String> frontierUrns,
      @Nonnull RelationshipDirection scrollDirection,
      @Nonnull EdgeAccumulator accumulator) {

    if (scrollDirection != RelationshipDirection.OUTGOING) {
      return new PartialScrollResult(Set.of(), false);
    }

    opContext
        .getMetricUtils()
        .ifPresent(m -> m.incrementMicrometer("entity.graph.build.search_scroll", 1));

    Map<String, List<ResolvedGraphEdge>> edgesBySourceType = new HashMap<>();
    for (ResolvedGraphEdge edge : definition.getResolvedEdges()) {
      if (!edge.isSearchable()) {
        continue;
      }
      edgesBySourceType
          .computeIfAbsent(
              edge.getTriplet().getSourceEntityType().toLowerCase(Locale.ROOT),
              k -> new ArrayList<>())
          .add(edge);
    }

    if (edgesBySourceType.isEmpty()) {
      return new PartialScrollResult(Set.of(), true);
    }

    Set<String> sourceTypes =
        definition.getResolvedEdges().stream()
            .map(e -> e.getTriplet().getSourceEntityType().toLowerCase(Locale.ROOT))
            .collect(Collectors.toCollection(LinkedHashSet::new));

    Filter urnFilter =
        QueryUtils.newDisjunctiveFilter(
            CriterionUtils.buildCriterion(
                "urn",
                com.linkedin.metadata.query.filter.Condition.EQUAL,
                new ArrayList<>(frontierUrns)));

    SearchFlags flags = searchBuildFlags(definition.getResolvedEdges());

    SearchRetriever searchRetriever = opContext.getRetrieverContext().getSearchRetriever();
    Set<String> neighbors = new LinkedHashSet<>();
    boolean scrollIncomplete = false;

    try {
      String scrollId = null;
      do {
        ScrollResult scrollResult =
            searchRetriever.scroll(
                new ArrayList<>(sourceTypes),
                urnFilter,
                scrollId,
                definition.getScrollBatchSize(),
                List.of(URN_SORT),
                flags);

        if (scrollResult.getEntities() == null || scrollResult.getEntities().isEmpty()) {
          break;
        }

        for (SearchEntity entity : scrollResult.getEntities()) {
          if (accumulator.isBypassed()) {
            break;
          }
          String sourceUrn = entity.getEntity().toString();
          if (!frontierUrns.contains(sourceUrn)) {
            continue;
          }
          List<ResolvedGraphEdge> applicable =
              edgesBySourceType.getOrDefault(
                  UrnUtils.getUrn(sourceUrn).getEntityType().toLowerCase(Locale.ROOT), List.of());
          for (ResolvedGraphEdge resolved : applicable) {
            for (String destUrn : relatedUrns(entity, resolved)) {
              accumulator.addEdge(
                  sourceUrn,
                  destUrn,
                  resolved.getTriplet().getRelationshipType(),
                  definition.getBounds().getMaxVertices(),
                  definition.getBounds().getMaxEdges().orElse(Integer.MAX_VALUE));
              neighbors.add(destUrn);
            }
          }
        }

        scrollId = scrollResult.getScrollId();
        if (scrollId != null && accumulator.isBypassed()) {
          break;
        }
      } while (scrollId != null && !accumulator.isBypassed());

      if (scrollId != null) {
        scrollIncomplete = true;
      }
    } catch (Exception e) {
      log.warn("Search partial scroll failed for graph {}", definition.getGraphId(), e);
      return new PartialScrollResult(Set.of(), true);
    }

    return new PartialScrollResult(neighbors, scrollIncomplete);
  }

  @Nonnull
  private BuildResult snapshotFromEdges(
      @Nonnull EntityGraphDefinition definition,
      @Nonnull List<DirectedEdge> edges,
      @Nonnull String buildSource,
      @Nonnull String cacheKey,
      @Nullable TraversalCoverage coverage,
      long sourceReadStartedAtMillis) {

    Set<String> vertices = new LinkedHashSet<>();
    for (DirectedEdge edge : edges) {
      vertices.add(edge.getSourceUrn());
      vertices.add(edge.getDestinationUrn());
    }

    EntityGraphSnapshot snapshot =
        EntityGraphSnapshot.builder()
            .graphId(definition.getGraphId())
            .cacheKey(cacheKey)
            .generation(0)
            .buildSource(buildSource)
            // The start of the source read, not the end: a write that became visible while the
            // build ran may be missing, and the freshness check must be able to tell.
            .builtAtMillis(sourceReadStartedAtMillis)
            .edges(edges)
            .vertexCount(vertices.size())
            .edgeCount(edges.size())
            .topologyFingerprint(topologyFingerprint(edges))
            .traversalCoverage(coverage)
            .build();

    return BuildResult.builder().snapshot(snapshot).status(CacheStatus.ACTIVE).build();
  }

  private boolean buildFromSearch(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nullable Collection<String> seeds,
      @Nonnull EdgeAccumulator accumulator) {

    Set<String> sourceTypes =
        definition.getResolvedEdges().stream()
            .map(e -> e.getTriplet().getSourceEntityType().toLowerCase(Locale.ROOT))
            .collect(Collectors.toCollection(LinkedHashSet::new));

    Map<String, List<ResolvedGraphEdge>> edgesBySourceType = new HashMap<>();
    for (ResolvedGraphEdge edge : definition.getResolvedEdges()) {
      if (!edge.isSearchable()) {
        continue;
      }
      edgesBySourceType
          .computeIfAbsent(
              edge.getTriplet().getSourceEntityType().toLowerCase(Locale.ROOT),
              k -> new ArrayList<>())
          .add(edge);
    }

    SearchFlags flags = searchBuildFlags(definition.getResolvedEdges());

    SearchRetriever searchRetriever = opContext.getRetrieverContext().getSearchRetriever();
    String scrollId = null;
    int batchSize = definition.getScrollBatchSize();

    try {
      do {
        ScrollResult scrollResult =
            searchRetriever.scroll(
                new ArrayList<>(sourceTypes), null, scrollId, batchSize, List.of(URN_SORT), flags);

        if (scrollResult.getEntities() == null || scrollResult.getEntities().isEmpty()) {
          break;
        }

        for (SearchEntity entity : scrollResult.getEntities()) {
          if (accumulator.isBypassed()) {
            return false;
          }
          String sourceUrn = entity.getEntity().toString();
          List<ResolvedGraphEdge> applicable =
              edgesBySourceType.getOrDefault(
                  UrnUtils.getUrn(sourceUrn).getEntityType().toLowerCase(Locale.ROOT), List.of());
          for (ResolvedGraphEdge resolved : applicable) {
            for (String destUrn : relatedUrns(entity, resolved)) {
              accumulator.addEdge(
                  sourceUrn,
                  destUrn,
                  resolved.getTriplet().getRelationshipType(),
                  definition.getBounds().getMaxVertices(),
                  definition.getBounds().getMaxEdges().orElse(Integer.MAX_VALUE));
            }
          }
        }

        scrollId = scrollResult.getScrollId();
      } while (scrollId != null && !accumulator.isBypassed());

      if (scrollId != null) {
        accumulator.markScrollIncomplete();
      }

      return !accumulator.getEdges().isEmpty();
    } catch (Exception e) {
      log.warn("Search scroll build failed for graph {}", definition.getGraphId(), e);
      return false;
    }
  }

  private boolean buildFromGraph(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nullable Collection<String> seeds,
      @Nonnull EdgeAccumulator accumulator) {

    GraphRetriever graphRetriever = opContext.getRetrieverContext().getGraphRetriever();
    opContext
        .getMetricUtils()
        .ifPresent(m -> m.incrementMicrometer("entity.graph.build.graph_scroll", 1));

    for (ResolvedGraphEdge resolved : definition.getResolvedEdges()) {
      if (accumulator.isBypassed()) {
        return false;
      }

      String sourceType = resolved.getTriplet().getSourceEntityType();
      String destType = resolved.getTriplet().getDestinationEntityType();
      String relType = resolved.getTriplet().getRelationshipType();

      RelatedEntitiesScrollResult result = null;
      do {
        result =
            graphRetriever.scrollRelatedEntities(
                Set.of(sourceType),
                QueryUtils.EMPTY_FILTER,
                Set.of(destType),
                QueryUtils.EMPTY_FILTER,
                Set.of(relType),
                QueryUtils.newRelationshipFilter(
                    QueryUtils.EMPTY_FILTER, resolved.getGraphDirection()),
                Edge.EDGE_SORT_CRITERION,
                result == null ? null : result.getScrollId(),
                GraphRetriever.DEFAULT_EDGE_FETCH_LIMIT,
                null,
                null);

        if (result == null || result.getEntities() == null) {
          if (result == null) {
            accumulator.markScrollIncomplete();
          }
          break;
        }

        result
            .getEntities()
            .forEach(
                related -> {
                  if (accumulator.isBypassed()) {
                    return;
                  }
                  addRelatedEdge(accumulator, related, relType, definition, null);
                });
      } while (result != null && result.getScrollId() != null && !accumulator.isBypassed());

      if (result != null && result.getScrollId() != null) {
        accumulator.markScrollIncomplete();
      }
    }

    return !accumulator.getEdges().isEmpty();
  }

  @Nonnull
  private BuildResult buildFailure(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nullable String reason) {
    recordBuildFailure(opContext, definition, reason);
    return BuildResult.builder()
        .status(GraphBuildFailure.statusForFailedBuild(reason))
        .failureReason(reason)
        .build();
  }

  private static void recordBuildFailure(
      @Nonnull OperationContext opContext,
      @Nonnull EntityGraphDefinition definition,
      @Nullable String reason) {
    String metric = GraphBuildFailure.failureMetric(reason);
    opContext
        .getMetricUtils()
        .ifPresent(
            m ->
                m.incrementMicrometer(
                    metric, 1, "graphId", definition.getGraphId(), "reason", reason));
  }

  @Nonnull
  private static SearchFlags searchBuildFlags(
      @Nonnull Collection<ResolvedGraphEdge> resolvedEdges) {
    SearchFlags flags =
        new SearchFlags()
            .setFulltext(false)
            .setSkipCache(true)
            .setSkipAggregates(true)
            .setSkipHighlighting(true)
            .setIncludeSoftDeleted(false)
            .setIncludeRestricted(true);
    List<String> extraFields =
        resolvedEdges.stream()
            .filter(ResolvedGraphEdge::isSearchable)
            .flatMap(edge -> Stream.of(edge.getSearchField(), storedFieldPath(edge)))
            .filter(field -> field != null && !field.isBlank())
            .distinct()
            .collect(Collectors.toList());
    if (!extraFields.isEmpty()) {
      flags.setFetchExtraFields(new StringArray(extraFields));
    }
    return flags;
  }

  /**
   * The URNs a search hit holds for {@code resolved}: the search field, else the copy Search V3
   * keeps under {@code _aspects}.
   */
  @Nonnull
  static List<String> relatedUrns(
      @Nonnull SearchEntity entity, @Nonnull ResolvedGraphEdge resolved) {
    List<String> direct = extractRelatedUrns(entity, resolved.getSearchField());
    return direct.isEmpty() ? extractStoredRelatedUrns(entity, resolved) : direct;
  }

  /**
   * {@code _aspects.<aspect>.<field>}, where Search V3 stores the value of a field whose {@code
   * _source} root it leaves null: a relabeled field such as {@code parentDomain} (label {@code
   * parent}), or a URN label such as {@code domains}. A V2 document has no {@code _aspects}, so
   * fetching this path there returns nothing.
   */
  @Nullable
  static String storedFieldPath(@Nonnull ResolvedGraphEdge resolved) {
    String aspectName = resolved.getAspectName();
    String searchField = resolved.getSearchField();
    if (aspectName == null
        || aspectName.isBlank()
        || searchField == null
        || searchField.isBlank()) {
      return null;
    }
    return String.join(".", MappingConstants.ASPECTS_FIELD_NAME, aspectName, searchField);
  }

  /**
   * Reads the {@code _aspects} copy of the field. A search hit carries it under the requested
   * {@link #storedFieldPath} when extra fields hold only the requested keys, or inside the {@code
   * _aspects} extra field (the JSON of the fetched subtree) when they hold every fetched source
   * field.
   */
  @Nonnull
  static List<String> extractStoredRelatedUrns(
      @Nonnull SearchEntity entity, @Nonnull ResolvedGraphEdge resolved) {
    String path = storedFieldPath(resolved);
    if (path == null || entity.getExtraFields() == null) {
      return List.of();
    }
    List<String> byPath = parseUrns(entity.getExtraFields().get(path));
    if (!byPath.isEmpty()) {
      return byPath;
    }
    String aspects = entity.getExtraFields().get(MappingConstants.ASPECTS_FIELD_NAME);
    if (aspects == null || aspects.isBlank()) {
      return List.of();
    }
    try {
      return urnsOf(
          OBJECT_MAPPER
              .readTree(aspects)
              .path(resolved.getAspectName())
              .path(resolved.getSearchField()));
    } catch (JsonProcessingException e) {
      log.debug("Skipping unparsable _aspects extra field on {}", entity.getEntity(), e);
      return List.of();
    }
  }

  /**
   * URNs a search hit holds in {@code searchField}, read from its extra fields under the full field
   * name, then the leaf name, then the leaf keyword name. An array-typed field such as {@code
   * domains} yields one URN per element.
   */
  @Nonnull
  static List<String> extractRelatedUrns(
      @Nonnull SearchEntity entity, @Nullable String searchField) {
    if (searchField == null || entity.getExtraFields() == null) {
      return List.of();
    }
    StringMap extra = entity.getExtraFields();
    String leaf = leafFieldName(searchField);
    for (String key : List.of(searchField, leaf, leaf + ".keyword")) {
      List<String> parsed = parseUrns(extra.get(key));
      if (!parsed.isEmpty()) {
        return parsed;
      }
    }
    return List.of();
  }

  /**
   * An extra field value is the JSON of the {@code _source} value: a quoted string for a single
   * URN, an array for an array-typed field. Both are decoded as JSON so escaped characters in a URN
   * resolve to the same vertex either way; a bare value is read as a URN.
   */
  @Nonnull
  private static List<String> parseUrns(@Nullable String raw) {
    if (raw == null || raw.isBlank()) {
      return List.of();
    }
    String trimmed = raw.trim();
    if (!trimmed.startsWith("[") && !trimmed.startsWith("\"")) {
      String parsed = EntityGraphEndpoints.parse(trimmed);
      return parsed == null ? List.of() : List.of(parsed);
    }
    try {
      return urnsOf(OBJECT_MAPPER.readTree(trimmed));
    } catch (JsonProcessingException e) {
      log.debug("Skipping unparsable entity graph endpoint {}", trimmed, e);
      return List.of();
    }
  }

  /**
   * The URNs of a string or an array of strings; other elements and unparsable URNs are skipped.
   */
  @Nonnull
  private static List<String> urnsOf(@Nonnull JsonNode value) {
    if (value.isTextual()) {
      String parsed = EntityGraphEndpoints.parse(value.asText());
      return parsed == null ? List.of() : List.of(parsed);
    }
    if (!value.isArray()) {
      return List.of();
    }
    Set<String> urns = new LinkedHashSet<>();
    for (JsonNode element : value) {
      if (element.isTextual()) {
        String parsed = EntityGraphEndpoints.parse(element.asText());
        if (parsed != null) {
          urns.add(parsed);
        }
      }
    }
    return List.copyOf(urns);
  }

  private static String leafFieldName(@Nonnull String searchField) {
    int idx = searchField.lastIndexOf('.');
    return idx >= 0 ? searchField.substring(idx + 1) : searchField;
  }

  @Nonnull
  private static List<RelationshipFieldSpec> matchingRelationshipFields(
      @Nonnull ResolvedGraphEdge resolved, @Nonnull AspectSpec aspectSpec) {
    String relationshipType = resolved.getTriplet().getRelationshipType();
    String destinationType = resolved.getTriplet().getDestinationEntityType();
    return aspectSpec.getRelationshipFieldSpecs().stream()
        .filter(field -> field.getRelationshipName().equalsIgnoreCase(relationshipType))
        .filter(
            field ->
                field.getValidDestinationTypes().stream()
                    .anyMatch(dest -> dest.equalsIgnoreCase(destinationType)))
        .collect(Collectors.toList());
  }

  @Nullable
  private static String relationshipUrnToString(@Nullable Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof Urn urn) {
      return urn.toString();
    }
    return EntityGraphEndpoints.parse(value.toString());
  }

  private static boolean addRelatedEdge(
      @Nonnull EdgeAccumulator accumulator,
      @Nonnull RelatedEntities related,
      @Nonnull String relType,
      @Nonnull EntityGraphDefinition definition,
      @Nullable Set<String> neighbors) {
    String source = EntityGraphEndpoints.parse(related.getSourceUrn());
    String dest = EntityGraphEndpoints.parse(related.getDestinationUrn());
    if (source == null || dest == null) {
      return false;
    }
    accumulator.addCanonicalEdge(
        source,
        dest,
        relType,
        definition.getBounds().getMaxVertices(),
        definition.getBounds().getMaxEdges().orElse(Integer.MAX_VALUE));
    if (neighbors != null) {
      String neighbor = EntityGraphEndpoints.parse(related.asRelatedEntity().getUrn());
      if (neighbor != null) {
        neighbors.add(neighbor);
      }
    }
    return true;
  }

  @Nonnull
  public static String topologyFingerprint(@Nonnull List<DirectedEdge> edges) {
    List<String> canonical =
        edges.stream()
            .map(DirectedEdge::canonicalLine)
            .sorted(String.CASE_INSENSITIVE_ORDER)
            .collect(Collectors.toList());
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      for (String line : canonical) {
        digest.update(line.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
      }
      return HEX.formatHex(digest.digest(), 0, 16);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static final class PartialScrollResult {
    private final Set<String> neighbors;
    private final boolean scrollIncomplete;

    PartialScrollResult(Set<String> neighbors, boolean scrollIncomplete) {
      this.neighbors = neighbors;
      this.scrollIncomplete = scrollIncomplete;
    }

    Set<String> getNeighbors() {
      return neighbors;
    }

    boolean isScrollIncomplete() {
      return scrollIncomplete;
    }
  }

  private static final class EdgeAccumulator {
    private final EntityGraphDefinition definition;
    private final Map<String, DirectedEdge> edgesByLine = new LinkedHashMap<>();
    private final Set<String> vertices = new LinkedHashSet<>();
    private boolean bypassed;
    private boolean scrollIncomplete;
    private String bypassReason;

    EdgeAccumulator(EntityGraphDefinition definition) {
      this.definition = definition;
    }

    void addEdge(String sourceUrn, String destUrn, String relType, int maxVertices, int maxEdges) {
      addCanonicalEdge(
          EntityGraphEndpoints.parse(sourceUrn),
          EntityGraphEndpoints.parse(destUrn),
          relType,
          maxVertices,
          maxEdges);
    }

    void addCanonicalEdge(
        String source, String dest, String relType, int maxVertices, int maxEdges) {
      if (bypassed || source == null || dest == null || source.equals(dest)) {
        return;
      }
      vertices.add(source);
      vertices.add(dest);
      if (vertices.size() > maxVertices) {
        bypass("vertex_limit");
        return;
      }
      DirectedEdge edge =
          DirectedEdge.builder()
              .sourceUrn(source)
              .destinationUrn(dest)
              .relationshipType(relType)
              .build();
      edgesByLine.putIfAbsent(edge.canonicalLine(), edge);
      if (edgesByLine.size() > maxEdges) {
        bypass("edge_limit");
      }
    }

    private void bypass(String reason) {
      bypassed = true;
      bypassReason = reason;
      int maxVertices = definition.getBounds().getMaxVertices();
      int maxEdges = definition.getBounds().getMaxEdges().orElse(Integer.MAX_VALUE);
      log.warn(
          "Entity graph cache exceeded bounds: graphId={} buildSource={} reason={} vertices={} maxVertices={} edges={} maxEdges={}",
          definition.getGraphId(),
          definition.getBuildSource(),
          reason,
          vertices.size(),
          maxVertices,
          edgesByLine.size(),
          maxEdges);
    }

    boolean isBypassed() {
      return bypassed;
    }

    void markScrollIncomplete() {
      scrollIncomplete = true;
    }

    boolean isScrollIncomplete() {
      return scrollIncomplete;
    }

    String getBypassReason() {
      return bypassReason;
    }

    List<DirectedEdge> getEdges() {
      return List.copyOf(edgesByLine.values());
    }
  }
}
