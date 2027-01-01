package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.search.elasticsearch.SearchClients;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.Aggregations;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregation;
import org.opensearch.search.aggregations.bucket.composite.CompositeAggregationBuilder;
import org.opensearch.search.aggregations.bucket.composite.TermsValuesSourceBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;

/**
 * Reads the graph edges into a retired entity type from entities of other types. Each such edge
 * comes from a {@code @Relationship} field of the other entity, which still holds a urn of the
 * type.
 *
 * <p>The entity registry no longer knows the type, so it reads the graph store directly rather than
 * through the graph service's edge queries, which need the type's spec. On Elasticsearch or
 * OpenSearch it queries the graph index on the edge documents' keyword fields: an edge comes in
 * when its {@code destination.entityType} is the type and its {@code source.entityType} is not,
 * ignoring case. On Neo4j it matches the relationships into the nodes whose label is the type name,
 * ignoring case, from nodes without such a label, and reads a source's type from its label (see
 * {@link Neo4jGraphService#countIncomingByLabelAndType}). Edges of soft-deleted entities count too:
 * the reference is still stored.
 *
 * <p>Edges that a {@link RetiredRecordLookup} decides are left out: an edge is left out when its
 * {@code source.entityType} is a record lookup's {@link RetiredRecordLookup#recordEntityName()} and
 * its {@code relationshipType} is one of that lookup's {@link
 * RetiredRecordLookup#decidedRelationships()}, such as {@code IncidentOn} from an incident. That
 * lookup reads each such record and either deletes it or keeps it as a Stop reference. Every other
 * edge into the type still comes in, including other relationships from the same source type, such
 * as a schema field's {@code BusinessAttributeOf}, which no record lookup reads.
 *
 * <p>An edge into a urn that nests one of the type in its key, such as {@code
 * urn:li:schemaField:(urn:li:<type>:x,col)}, comes from a field that holds a reference to the type
 * too; {@link #countNested} and {@link #sampleNested} read those (see {@link #nestingPrefixes}).
 */
public class IncomingEdgeIndex {

  static final String SOURCE_URN = Edge.EDGE_SOURCE_URN_FIELD;
  static final String SOURCE_ENTITY_TYPE = Edge.EDGE_FIELD_SOURCE + ".entityType";
  static final String DESTINATION_URN = Edge.EDGE_DESTINATION_URN_FIELD;
  static final String DESTINATION_ENTITY_TYPE = Edge.EDGE_FIELD_DESTINATION + ".entityType";
  static final String RELATIONSHIP_TYPE = Edge.EDGE_FIELD_RELNSHIP_TYPE;
  static final String LIFECYCLE_OWNER = Edge.EDGE_FIELD_LIFECYCLE_OWNER;

  static final String PAIRS_AGGREGATION = "pairs";
  private static final String SOURCE_TYPE_KEY = "sourceType";
  private static final String RELATIONSHIP_TYPE_KEY = "relationshipType";

  /** Pairs read per aggregation page; a deployment has a few dozen. */
  static final int AGGREGATION_PAGE_SIZE = 1000;

  /** Why a lookup that reads this index doesn't look, when it can't read the graph store. */
  static final String UNSUPPORTED_GRAPH_REASON =
      "the graph isn't stored in Elasticsearch, OpenSearch or Neo4j, which this lookup reads";

  /** Runs one search on the graph index; {@link #searchGraphIndex} outside tests. */
  @FunctionalInterface
  public interface GraphIndexSearch {
    @Nonnull
    SearchResponse search(@Nonnull OperationContext opContext, @Nonnull SearchSourceBuilder source)
        throws IOException;
  }

  /** The edges of one relationship from one source entity type. */
  public record Pair(@Nonnull String sourceType, @Nonnull String relationshipType) {
    public Pair {
      Objects.requireNonNull(sourceType, "sourceType");
      Objects.requireNonNull(relationshipType, "relationshipType");
    }
  }

  /** One edge into the type. */
  public record IncomingEdge(
      @Nonnull String sourceUrn, @Nonnull String sourceType, @Nonnull String relationshipType) {
    public IncomingEdge {
      Objects.requireNonNull(sourceUrn, "sourceUrn");
      Objects.requireNonNull(sourceType, "sourceType");
      Objects.requireNonNull(relationshipType, "relationshipType");
    }
  }

  /**
   * The edges into a type, counted.
   *
   * @param total every edge into the type, exactly
   * @param byPair the edges of each pair; edges without a source type or relationship are in the
   *     total only
   */
  public record Counts(long total, @Nonnull Map<Pair, Long> byPair) {
    public Counts {
      byPair = Collections.unmodifiableMap(new LinkedHashMap<>(byPair));
    }

    /** How many edges the given pairs, source type to relationship types, have. */
    public long of(@Nonnull final Map<String, Set<String>> pairs) {
      return byPair.entrySet().stream()
          .filter(
              entry ->
                  pairs
                      .getOrDefault(entry.getKey().sourceType(), Set.of())
                      .contains(entry.getKey().relationshipType()))
          .mapToLong(Map.Entry::getValue)
          .sum();
    }
  }

  @Nullable private final GraphIndexSearch graphIndexSearch;
  @Nullable private final Neo4jGraphService neo4jGraph;
  private final Map<String, Set<String>> decidedEdges;

  /** The last run's counts, which every lookup of that run shares. */
  private final AtomicReference<RunCounts> lastCounts = new AtomicReference<>();

  private record RunCounts(@Nonnull RetiredTombstoneRun run, @Nonnull Counts counts) {}

  /**
   * @param graphIndexSearch searches the graph index; null when the graph service doesn't store
   *     edges in the search index
   * @param neo4jGraph the graph service when the graph is stored in Neo4j, otherwise null; read
   *     only when {@code graphIndexSearch} is null. With both null, the lookups and places that
   *     read this index don't look
   * @param recordLookups the lookups whose edges are left out; see the class description
   */
  public IncomingEdgeIndex(
      @Nullable final GraphIndexSearch graphIndexSearch,
      @Nullable final Neo4jGraphService neo4jGraph,
      @Nonnull final List<RetiredRecordLookup> recordLookups) {
    this.graphIndexSearch = graphIndexSearch;
    this.neo4jGraph = graphIndexSearch == null ? neo4jGraph : null;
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

  /** Whether it can read the graph store: the search index or Neo4j. */
  public boolean canRead() {
    return graphIndexSearch != null || neo4jGraph != null;
  }

  /**
   * {@link #count}, once per run: the lookups of one tombstone share the counts, so they classify
   * the same edges, read at one moment, with one aggregation.
   *
   * @throws UncheckedIOException or a search client exception if the graph index can't be read
   */
  @Nonnull
  public Counts countOnce(@Nonnull final RetiredTombstoneRun run) {
    final RunCounts last = lastCounts.get();
    if (last != null && last.run() == run) {
      return last.counts();
    }
    final Counts counts = count(run);
    lastCounts.set(new RunCounts(run, counts));
    return counts;
  }

  /**
   * Counts every edge into the run's type by source type and relationship, with an aggregation read
   * a page at a time. Renews the lock between pages.
   *
   * @throws UncheckedIOException or a search client exception if the graph index can't be read
   */
  @Nonnull
  public Counts count(@Nonnull final RetiredTombstoneRun run) {
    final String entityType = run.getTombstone().entityType();
    if (neo4jGraph != null) {
      final Map<Pair, Long> byPair = new LinkedHashMap<>();
      long total = 0;
      for (Neo4jGraphService.PairCount pair :
          neo4jGraph.countIncomingByLabelAndType(labels(entityType), decidedEdges)) {
        total += pair.count();
        if (pair.sourceLabel() != null) {
          byPair.merge(new Pair(pair.sourceLabel(), pair.type()), pair.count(), Long::sum);
        }
      }
      return new Counts(total, byPair);
    }
    final Map<Pair, Long> byPair = new LinkedHashMap<>();
    long total = -1;
    Map<String, Object> after = null;
    do {
      if (total >= 0) {
        run.renewLock();
      }
      final SearchResponse response = search(run.getOpContext(), countQuery(entityType, after));
      if (total < 0) {
        total = total(response.getHits());
      }
      final Aggregations aggregations = response.getAggregations();
      final CompositeAggregation pairs =
          aggregations == null ? null : aggregations.get(PAIRS_AGGREGATION);
      if (pairs == null) {
        throw new IllegalStateException("The graph index returned no " + PAIRS_AGGREGATION);
      }
      for (CompositeAggregation.Bucket bucket : pairs.getBuckets()) {
        if (bucket.getKey().get(SOURCE_TYPE_KEY) instanceof String sourceType
            && bucket.getKey().get(RELATIONSHIP_TYPE_KEY) instanceof String relationshipType) {
          byPair.merge(new Pair(sourceType, relationshipType), bucket.getDocCount(), Long::sum);
        }
      }
      after = pairs.getBuckets().size() < AGGREGATION_PAGE_SIZE ? null : pairs.afterKey();
    } while (after != null);
    return new Counts(total, byPair);
  }

  /**
   * The first {@value RetiredRecordKeys#MAX_SAMPLES} edges into the run's type, in order of source
   * urn: those of {@code pairs} when {@code inPairs}, and every other one when not.
   *
   * @param pairs source entity type to relationship types
   */
  @Nonnull
  public List<IncomingEdge> sample(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Map<String, Set<String>> pairs,
      final boolean inPairs) {
    if (inPairs && pairs.isEmpty()) {
      return List.of();
    }
    if (neo4jGraph != null) {
      return edges(
          neo4jGraph.findIncoming(
              labels(run.getTombstone().entityType()),
              decidedEdges,
              pairs,
              inPairs,
              null,
              RetiredRecordKeys.MAX_SAMPLES));
    }
    final SearchSourceBuilder source =
        edgesQuery(run.getTombstone().entityType(), pairs, inPairs)
            .size(RetiredRecordKeys.MAX_SAMPLES);
    return edges(search(run.getOpContext(), source));
  }

  /**
   * Passes every edge of {@code pairs} into the run's type to {@code consumer}, a page at a time,
   * in order of source urn, so all edges of one source are next to each other. Pages with {@code
   * search_after}, so what the consumer removes doesn't move later pages. Renews the lock between
   * pages.
   *
   * @param pairs source entity type to relationship types
   */
  public void forEachPage(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Map<String, Set<String>> pairs,
      final int pageSize,
      @Nonnull final Consumer<List<IncomingEdge>> consumer) {
    if (pairs.isEmpty()) {
      return;
    }
    final String entityType = run.getTombstone().entityType();
    if (neo4jGraph != null) {
      final List<String> labels = labels(entityType);
      Neo4jGraphService.LabelRelationship after = null;
      while (true) {
        if (after != null) {
          run.renewLock();
        }
        final List<Neo4jGraphService.LabelRelationship> page =
            neo4jGraph.findIncoming(labels, decidedEdges, pairs, true, after, pageSize);
        if (page.isEmpty()) {
          return;
        }
        consumer.accept(edges(page));
        if (page.size() < pageSize) {
          return;
        }
        after = page.get(page.size() - 1);
      }
    }
    forEachHitPage(
        run,
        () ->
            edgesQuery(entityType, pairs, true)
                .sort(DESTINATION_URN, SortOrder.ASC)
                .sort(LIFECYCLE_OWNER, SortOrder.ASC),
        pageSize,
        consumer);
  }

  /** Pages through {@code query} with {@code search_after}, renewing the lock between pages. */
  private void forEachHitPage(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Supplier<SearchSourceBuilder> query,
      final int pageSize,
      @Nonnull final Consumer<List<IncomingEdge>> consumer) {
    Object[] after = null;
    while (true) {
      if (after != null) {
        run.renewLock();
      }
      final SearchSourceBuilder source = query.get().size(pageSize);
      if (after != null) {
        source.searchAfter(after);
      }
      final SearchHit[] hits = search(run.getOpContext(), source).getHits().getHits();
      if (hits.length == 0) {
        return;
      }
      consumer.accept(edges(hits));
      if (hits.length < pageSize) {
        return;
      }
      after = hits[hits.length - 1].getSortValues();
    }
  }

  /** Counts the edges out of the run's type, its own data. */
  public long countOutgoing(@Nonnull final RetiredTombstoneRun run) {
    if (neo4jGraph != null) {
      return neo4jGraph.countOutgoing(labels(run.getTombstone().entityType()));
    }
    return total(
        search(run.getOpContext(), outgoingQuery(run.getTombstone().entityType())).getHits());
  }

  /**
   * Counts the edges into urns that nest one of the run's type in their key, from entities that are
   * neither of the type nor nest it themselves. No place removes these references.
   *
   * @throws UncheckedIOException or a search client exception if the graph index can't be read
   */
  public long countNested(@Nonnull final RetiredTombstoneRun run) {
    final List<String> prefixes = nestingPrefixes(run);
    if (prefixes.isEmpty()) {
      return 0;
    }
    if (neo4jGraph != null) {
      return neo4jGraph.countIncomingByUrnPrefix(nestedMatch(run, prefixes));
    }
    return total(
        search(
                run.getOpContext(),
                new SearchSourceBuilder()
                    .query(nestedQuery(run.getTombstone().entityType(), prefixes))
                    .trackTotalHits(true)
                    .size(0))
            .getHits());
  }

  /**
   * The first {@value RetiredRecordKeys#MAX_SAMPLES} edges {@link #countNested} counts, in order of
   * source urn.
   */
  @Nonnull
  public List<IncomingEdge> sampleNested(@Nonnull final RetiredTombstoneRun run) {
    final List<String> prefixes = nestingPrefixes(run);
    if (prefixes.isEmpty()) {
      return List.of();
    }
    if (neo4jGraph != null) {
      return edges(
          neo4jGraph.findIncomingByUrnPrefix(
              nestedMatch(run, prefixes), RetiredRecordKeys.MAX_SAMPLES));
    }
    return edges(
        search(
            run.getOpContext(),
            new SearchSourceBuilder()
                .query(nestedQuery(run.getTombstone().entityType(), prefixes))
                .trackTotalHits(false)
                .fetchSource(new String[] {SOURCE_URN, SOURCE_ENTITY_TYPE, RELATIONSHIP_TYPE}, null)
                .sort(SOURCE_URN, SortOrder.ASC)
                .sort(RELATIONSHIP_TYPE, SortOrder.ASC)
                .size(RetiredRecordKeys.MAX_SAMPLES)));
  }

  /**
   * {@code urn:li:<nesting type>:(urn:li:<type>:} for each registered entity type whose key can
   * nest a urn, as the write check reads keys (see {@link RegistryKnowledge#keyCanNestUrn}): the
   * start of a urn whose first key part, where every such key holds its urn, is one of the type.
   */
  @Nonnull
  static List<String> nestingPrefixes(
      @Nonnull final EntityRegistry registry, @Nonnull final String entityType) {
    return registry.getEntitySpecs().values().stream()
        .filter(RegistryKnowledge::keyCanNestUrn)
        .map(EntitySpec::getName)
        .sorted()
        .map(
            nesting ->
                RetiredRecordLookup.urnPrefix(nesting)
                    + "("
                    + RetiredRecordLookup.urnPrefix(entityType))
        .toList();
  }

  @Nonnull
  private static List<String> nestingPrefixes(@Nonnull final RetiredTombstoneRun run) {
    return nestingPrefixes(run.getOpContext().getEntityRegistry(), run.getTombstone().entityType());
  }

  /**
   * Edges into a urn that starts with one of {@code prefixes}, from neither {@code entityType} nor
   * such a urn, without the edges a record lookup decides into the type's schema fields: those
   * lookups read edges into the type and into its schema fields.
   */
  @Nonnull
  BoolQueryBuilder nestedQuery(
      @Nonnull final String entityType, @Nonnull final List<String> prefixes) {
    final BoolQueryBuilder into = QueryBuilders.boolQuery().minimumShouldMatch(1);
    final BoolQueryBuilder query =
        QueryBuilders.boolQuery()
            .filter(into)
            .mustNot(QueryBuilders.termQuery(SOURCE_ENTITY_TYPE, entityType).caseInsensitive(true));
    for (String prefix : prefixes) {
      into.should(QueryBuilders.prefixQuery(DESTINATION_URN, prefix).caseInsensitive(true));
      query.mustNot(QueryBuilders.prefixQuery(SOURCE_URN, prefix).caseInsensitive(true));
    }
    if (!decidedEdges.isEmpty()) {
      query.mustNot(
          QueryBuilders.boolQuery()
              .filter(
                  QueryBuilders.prefixQuery(
                          DESTINATION_URN, RetiredRecordLookup.schemaFieldUrnPrefix(entityType))
                      .caseInsensitive(true))
              .filter(pairsQuery(decidedEdges)));
    }
    return query;
  }

  @Nonnull
  private Neo4jGraphService.UrnPrefixMatch nestedMatch(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final List<String> prefixes) {
    final String entityType = run.getTombstone().entityType();
    return new Neo4jGraphService.UrnPrefixMatch(
        prefixes,
        labels(entityType),
        RetiredRecordLookup.schemaFieldUrnPrefix(entityType),
        decidedEdges);
  }

  /** One page of the pair counts of the edges into {@code entityType}, with the exact total. */
  @Nonnull
  SearchSourceBuilder countQuery(
      @Nonnull final String entityType, @Nullable final Map<String, Object> after) {
    final CompositeAggregationBuilder pairs =
        new CompositeAggregationBuilder(
                PAIRS_AGGREGATION,
                List.of(
                    new TermsValuesSourceBuilder(SOURCE_TYPE_KEY).field(SOURCE_ENTITY_TYPE),
                    new TermsValuesSourceBuilder(RELATIONSHIP_TYPE_KEY).field(RELATIONSHIP_TYPE)))
            .size(AGGREGATION_PAGE_SIZE);
    if (after != null) {
      pairs.aggregateAfter(after);
    }
    return new SearchSourceBuilder()
        .query(incomingQuery(entityType))
        .trackTotalHits(true)
        .size(0)
        .aggregation(pairs);
  }

  /**
   * The edges into {@code entityType}, in order of source urn: those of {@code pairs} when {@code
   * inPairs}, and every other one when not.
   */
  @Nonnull
  SearchSourceBuilder edgesQuery(
      @Nonnull final String entityType,
      @Nonnull final Map<String, Set<String>> pairs,
      final boolean inPairs) {
    final BoolQueryBuilder query = incomingQuery(entityType);
    if (!pairs.isEmpty()) {
      final QueryBuilder pairsQuery = pairsQuery(pairs);
      if (inPairs) {
        query.filter(pairsQuery);
      } else {
        query.mustNot(pairsQuery);
      }
    }
    return new SearchSourceBuilder()
        .query(query)
        .trackTotalHits(false)
        .fetchSource(new String[] {SOURCE_URN, SOURCE_ENTITY_TYPE, RELATIONSHIP_TYPE}, null)
        .sort(SOURCE_URN, SortOrder.ASC)
        .sort(RELATIONSHIP_TYPE, SortOrder.ASC);
  }

  /** Edges into {@code entityType} from other types, without the decided ones. */
  @Nonnull
  BoolQueryBuilder incomingQuery(@Nonnull final String entityType) {
    final BoolQueryBuilder query =
        QueryBuilders.boolQuery()
            .filter(
                QueryBuilders.termQuery(DESTINATION_ENTITY_TYPE, entityType).caseInsensitive(true))
            .mustNot(QueryBuilders.termQuery(SOURCE_ENTITY_TYPE, entityType).caseInsensitive(true));
    if (!decidedEdges.isEmpty()) {
      query.mustNot(pairsQuery(decidedEdges));
    }
    return query;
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

  /** Edges of any of {@code pairs}: source entity type to relationship types. */
  @Nonnull
  private static QueryBuilder pairsQuery(@Nonnull final Map<String, Set<String>> pairs) {
    final BoolQueryBuilder query = QueryBuilders.boolQuery().minimumShouldMatch(1);
    pairs.forEach(
        (sourceType, relationships) ->
            query.should(
                QueryBuilders.boolQuery()
                    .filter(QueryBuilders.termQuery(SOURCE_ENTITY_TYPE, sourceType))
                    .filter(QueryBuilders.termsQuery(RELATIONSHIP_TYPE, relationships))));
    return query;
  }

  /** The Neo4j labels of {@code entityType}, ignoring case. */
  @Nonnull
  private List<String> labels(@Nonnull final String entityType) {
    return Objects.requireNonNull(neo4jGraph).findLabelsIgnoringCase(entityType);
  }

  @Nonnull
  private static List<IncomingEdge> edges(
      @Nonnull final List<Neo4jGraphService.LabelRelationship> relationships) {
    final List<IncomingEdge> edges = new ArrayList<>(relationships.size());
    for (Neo4jGraphService.LabelRelationship relationship : relationships) {
      if (relationship.sourceUrn() != null && relationship.sourceLabel() != null) {
        edges.add(
            new IncomingEdge(
                relationship.sourceUrn(), relationship.sourceLabel(), relationship.type()));
      }
    }
    return edges;
  }

  /**
   * @throws IllegalStateException if the graph isn't stored in the search index
   */
  @Nonnull
  private SearchResponse search(
      @Nonnull OperationContext opContext, @Nonnull final SearchSourceBuilder source) {
    if (graphIndexSearch == null) {
      throw new IllegalStateException("The graph isn't stored in the search index");
    }
    try {
      return graphIndexSearch.search(opContext, source);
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
  private static List<IncomingEdge> edges(@Nonnull final SearchResponse response) {
    return edges(response.getHits().getHits());
  }

  @Nonnull
  private static List<IncomingEdge> edges(@Nonnull final SearchHit[] hits) {
    final List<IncomingEdge> edges = new ArrayList<>(hits.length);
    for (SearchHit hit : hits) {
      final Map<String, Object> document = hit.getSourceAsMap();
      if (document != null
          && document.get(Edge.EDGE_FIELD_SOURCE) instanceof Map<?, ?> source
          && source.get("urn") instanceof String urn
          && source.get("entityType") instanceof String sourceType
          && document.get(RELATIONSHIP_TYPE) instanceof String relationshipType) {
        edges.add(new IncomingEdge(urn, sourceType, relationshipType));
      }
    }
    return edges;
  }
}
