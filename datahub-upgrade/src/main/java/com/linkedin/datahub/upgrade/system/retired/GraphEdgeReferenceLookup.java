package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.data.schema.PathSpec;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.SearchClients;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;

/**
 * Finds the graph edges into a retired entity type from entities of other types. Each such edge
 * comes from a {@code @Relationship} field of the other entity, which still holds a urn of the
 * type.
 *
 * <p>Edges out of the type, including those between two entities of the type, are the type's own
 * data, deleted with it. They aren't references: the lookup counts them under {@code
 * count.outgoingEdges.found} and they never stop the tombstone.
 *
 * <p>The entity registry no longer knows the type, so the lookup reads the graph store directly
 * rather than through the graph service's edge queries, which need the type's spec. On
 * Elasticsearch or OpenSearch it queries the graph index on the edge documents' {@code
 * source.entityType} and {@code destination.entityType} keyword fields, ignoring case; on Neo4j it
 * matches the nodes whose label is the type name, ignoring case:
 *
 * <ul>
 *   <li>references: {@code destination.entityType} is the type and {@code source.entityType} is
 *       not. The total is exact, and the first {@value RetiredRecordKeys#MAX_SAMPLES} edges, in
 *       order of source urn, are sampled as the source urn and, when the source type has exactly
 *       one field for the edge's relationship, {@code <aspect>.<field>};
 *   <li>own edges: {@code source.entityType} is the type; counted only.
 * </ul>
 *
 * <p>Edges of soft-deleted entities count too: the reference is still stored.
 *
 * <p>Edges that a {@link RetiredRecordLookup} decides aren't counted: an edge is left out when its
 * {@code source.entityType} is a record lookup's {@link RetiredRecordLookup#recordEntityName()} and
 * its {@code relationshipType} is one of that lookup's {@link
 * RetiredRecordLookup#decidedRelationships()}, such as {@code IncidentOn} from an incident. That
 * lookup reads each such record and either deletes it or keeps it as a Stop reference. Every other
 * edge into the type still counts, including other relationships from the same source type, such as
 * a schema field's {@code BusinessAttributeOf}, which no record lookup reads.
 *
 * <p>With any other graph backend, it doesn't look, and the tombstone is skipped, rather than
 * guess.
 */
public class GraphEdgeReferenceLookup implements RetiredReferenceLookup {

  static final String ID = "incomingEdges";
  static final String OUTGOING_STORE = "outgoingEdges";

  static final String SOURCE_URN = Edge.EDGE_SOURCE_URN_FIELD;
  static final String SOURCE_ENTITY_TYPE = Edge.EDGE_FIELD_SOURCE + ".entityType";
  static final String DESTINATION_ENTITY_TYPE = Edge.EDGE_FIELD_DESTINATION + ".entityType";
  static final String RELATIONSHIP_TYPE = Edge.EDGE_FIELD_RELNSHIP_TYPE;

  static final String UNSUPPORTED_GRAPH_REASON =
      "the graph isn't stored in Elasticsearch, OpenSearch or Neo4j, which this lookup reads";

  /** Runs one search on the graph index; {@link #searchGraphIndex} outside tests. */
  @FunctionalInterface
  public interface GraphIndexSearch {
    @Nonnull
    SearchResponse search(@Nonnull OperationContext opContext, @Nonnull SearchSourceBuilder source)
        throws IOException;
  }

  @Nullable private final GraphIndexSearch graphIndexSearch;
  @Nullable private final Neo4jGraphService neo4jGraph;
  private final Map<String, Set<String>> decidedEdges;

  /**
   * @param graphIndexSearch searches the graph index; null when the graph service doesn't store
   *     edges in the search index
   * @param neo4jGraph the graph service when the graph is stored in Neo4j, otherwise null; read
   *     only when {@code graphIndexSearch} is null. With both null, the lookup doesn't look
   * @param recordLookups the lookups whose edges aren't counted; see the class description
   */
  public GraphEdgeReferenceLookup(
      @Nullable final GraphIndexSearch graphIndexSearch,
      @Nullable final Neo4jGraphService neo4jGraph,
      @Nonnull final List<RetiredRecordLookup> recordLookups) {
    this.graphIndexSearch = graphIndexSearch;
    this.neo4jGraph = neo4jGraph;
    final Map<String, Set<String>> decided = new TreeMap<>();
    for (RetiredRecordLookup lookup : recordLookups) {
      if (!lookup.decidedRelationships().isEmpty()) {
        decided
            .computeIfAbsent(lookup.recordEntityName(), type -> new TreeSet<>())
            .addAll(lookup.decidedRelationships());
      }
    }
    this.decidedEdges = Collections.unmodifiableMap(decided);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "graph edges into the type from other entities' @Relationship fields";
  }

  /**
   * {@link Level#WARN}, the level of an optional {@code @Relationship} field. A required single
   * field or a key aspect is {@link Level#STOP} without {@code cascade}; telling them apart needs
   * the referring field's schema, which this lookup doesn't read.
   */
  @Nonnull
  @Override
  public Level level() {
    return Level.WARN;
  }

  /**
   * @throws UncheckedIOException or a search client exception if the graph index can't be read
   */
  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    final OperationContext opContext = run.getOpContext();
    final String entityType = run.getTombstone().entityType();
    if (graphIndexSearch == null) {
      return neo4jGraph == null
          ? RetiredReferenceFindings.notLooked(UNSUPPORTED_GRAPH_REASON)
          : findInNeo4j(run, neo4jGraph, entityType);
    }

    final SearchHits incoming = search(opContext, incomingQuery(entityType, decidedEdges));
    final List<RetiredReferenceFindings.Sample> samples =
        samples(opContext.getEntityRegistry(), incoming);
    run.renewLock();
    final long outgoing = total(search(opContext, outgoingQuery(entityType)));
    run.report(
        RetiredRecordKeys.count(OUTGOING_STORE, RetiredRecordKeys.Outcome.FOUND),
        String.valueOf(outgoing));
    return new RetiredReferenceFindings(total(incoming), 0, 0, samples, null, null);
  }

  @Nonnull
  private RetiredReferenceFindings findInNeo4j(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Neo4jGraphService graph,
      @Nonnull final String entityType) {
    final Neo4jGraphService.LabelRelationships relationships =
        graph.findRelationshipsOfLabels(
            graph.findLabelsIgnoringCase(entityType), decidedEdges, RetiredRecordKeys.MAX_SAMPLES);
    final EntityRegistry registry = run.getOpContext().getEntityRegistry();
    final Set<RetiredReferenceFindings.Sample> samples = new LinkedHashSet<>();
    final Map<String, Optional<String>> fieldsByEdge = new HashMap<>();
    for (Neo4jGraphService.LabelRelationship relationship : relationships.incomingSamples()) {
      if (relationship.sourceUrn() != null) {
        samples.add(
            new RetiredReferenceFindings.Sample(
                relationship.sourceUrn(),
                where(registry, fieldsByEdge, relationship.sourceLabel(), relationship.type())));
      }
    }
    run.report(
        RetiredRecordKeys.count(OUTGOING_STORE, RetiredRecordKeys.Outcome.FOUND),
        String.valueOf(relationships.outgoing()));
    return new RetiredReferenceFindings(
        relationships.incoming(), 0, 0, new ArrayList<>(samples), null, null);
  }

  /**
   * Edges into {@code entityType} from other types, sampled in order of source urn, without those
   * {@code decidedEdges} names: source entity type to relationship types.
   */
  @Nonnull
  static SearchSourceBuilder incomingQuery(
      @Nonnull final String entityType, @Nonnull final Map<String, Set<String>> decidedEdges) {
    final BoolQueryBuilder query =
        QueryBuilders.boolQuery()
            .filter(
                QueryBuilders.termQuery(DESTINATION_ENTITY_TYPE, entityType).caseInsensitive(true))
            .mustNot(QueryBuilders.termQuery(SOURCE_ENTITY_TYPE, entityType).caseInsensitive(true));
    decidedEdges.forEach(
        (sourceType, relationships) ->
            query.mustNot(
                QueryBuilders.boolQuery()
                    .filter(QueryBuilders.termQuery(SOURCE_ENTITY_TYPE, sourceType))
                    .filter(QueryBuilders.termsQuery(RELATIONSHIP_TYPE, relationships))));
    return new SearchSourceBuilder()
        .query(query)
        .trackTotalHits(true)
        .size(RetiredRecordKeys.MAX_SAMPLES)
        .fetchSource(new String[] {SOURCE_URN, SOURCE_ENTITY_TYPE, RELATIONSHIP_TYPE}, null)
        .sort(SOURCE_URN, SortOrder.ASC)
        .sort(RELATIONSHIP_TYPE, SortOrder.ASC);
  }

  /** Edges out of {@code entityType}, its own data; counted only. */
  @Nonnull
  static SearchSourceBuilder outgoingQuery(@Nonnull final String entityType) {
    return new SearchSourceBuilder()
        .query(
            QueryBuilders.boolQuery()
                .filter(
                    QueryBuilders.termQuery(SOURCE_ENTITY_TYPE, entityType).caseInsensitive(true)))
        .trackTotalHits(true)
        .size(0);
  }

  /** Searches the graph index through the client of the graph's search cluster. */
  @Nonnull
  public static SearchResponse searchGraphIndex(
      @Nonnull OperationContext opContext, @Nonnull final SearchSourceBuilder source)
      throws IOException {
    final IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    final String index =
        indexConvention.getIndexName(
            opContext, SearchComponent.GRAPH, ElasticSearchGraphService.INDEX_NAME);
    return SearchClients.forComponent(opContext, SearchComponent.GRAPH)
        .search(opContext, new SearchRequest(index).source(source), RequestOptions.DEFAULT);
  }

  @Nonnull
  private SearchHits search(
      @Nonnull OperationContext opContext, @Nonnull final SearchSourceBuilder source) {
    try {
      return Objects.requireNonNull(graphIndexSearch).search(opContext, source).getHits();
    } catch (IOException e) {
      throw new UncheckedIOException("Couldn't search the graph index", e);
    }
  }

  private static long total(@Nonnull final SearchHits hits) {
    if (hits.getTotalHits() == null) {
      throw new IllegalStateException("The graph index returned no total for an exact count");
    }
    return hits.getTotalHits().value;
  }

  @Nonnull
  private static List<RetiredReferenceFindings.Sample> samples(
      @Nonnull final EntityRegistry registry, @Nonnull final SearchHits hits) {
    final Set<RetiredReferenceFindings.Sample> samples = new LinkedHashSet<>();
    final Map<String, Optional<String>> fieldsByEdge = new HashMap<>();
    for (SearchHit hit : hits.getHits()) {
      final Map<String, Object> document = hit.getSourceAsMap();
      if (document == null
          || !(document.get(Edge.EDGE_FIELD_SOURCE) instanceof Map<?, ?> source)
          || !(source.get("urn") instanceof String urn)) {
        continue;
      }
      samples.add(
          new RetiredReferenceFindings.Sample(
              urn,
              where(
                  registry,
                  fieldsByEdge,
                  source.get("entityType") instanceof String sourceType ? sourceType : null,
                  document.get(RELATIONSHIP_TYPE) instanceof String type ? type : null)));
    }
    return new ArrayList<>(samples);
  }

  /** {@link #field}, remembered per source type and relationship; null when either is unknown. */
  @Nullable
  private static String where(
      @Nonnull final EntityRegistry registry,
      @Nonnull final Map<String, Optional<String>> fieldsByEdge,
      @Nullable final String sourceType,
      @Nullable final String relationshipType) {
    if (sourceType == null || relationshipType == null) {
      return null;
    }
    return fieldsByEdge
        .computeIfAbsent(
            sourceType + " " + relationshipType,
            key -> Optional.ofNullable(field(registry, sourceType, relationshipType)))
        .orElse(null);
  }

  /**
   * The one {@code <aspect>.<field>} of {@code entityType} that makes {@code relationshipType}
   * edges, or null when there is none or more than one.
   */
  @Nullable
  static String field(
      @Nonnull final EntityRegistry registry,
      @Nonnull final String entityType,
      @Nonnull final String relationshipType) {
    final EntitySpec spec;
    try {
      spec = registry.getEntitySpec(entityType);
    } catch (RuntimeException e) {
      return null;
    }
    if (spec == null) {
      return null;
    }
    final Set<String> fields = new LinkedHashSet<>();
    for (AspectSpec aspect : spec.getAspectSpecs()) {
      aspect.getRelationshipFieldSpecs().stream()
          .filter(relationship -> relationshipType.equals(relationship.getRelationshipName()))
          .forEach(
              relationship -> fields.add(aspect.getName() + "." + dotted(relationship.getPath())));
    }
    return fields.size() == 1 ? fields.iterator().next() : null;
  }

  /** {@code path} as {@code a.b.c}, without its {@code *} components. */
  @Nonnull
  static String dotted(@Nonnull final PathSpec path) {
    return path.getPathComponents().stream()
        .filter(component -> !PathSpec.WILDCARD.equals(component))
        .collect(Collectors.joining("."));
  }
}
