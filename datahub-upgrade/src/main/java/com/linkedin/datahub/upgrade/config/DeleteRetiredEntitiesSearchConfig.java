package com.linkedin.datahub.upgrade.config;

import static com.linkedin.datahub.upgrade.config.DeleteRetiredEntitiesConfig.SETTINGS;
import static com.linkedin.datahub.upgrade.config.DeleteRetiredEntitiesConfig.atLeast;

import com.linkedin.datahub.upgrade.conditions.PreUpgradeCleanupAnalysisCondition;
import com.linkedin.datahub.upgrade.system.retired.RetiredAspectStoreHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredIndicesHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredNeo4jGraphHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys;
import com.linkedin.datahub.upgrade.system.retired.RetiredSearchStoreHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredStoreSkippedHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryJob;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredAspectSearchTargets;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices;
import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeSearchTargets;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;

/**
 * The retired-entity cleanup's search handlers. For a retired entity type they delete its documents
 * from the indices it shares with other types, clear it from the graph edges that stay, then drop
 * the indices it owns. For a retired aspect they clear its fields from the type's search documents,
 * delete its graph edges and system metadata, then drop its timeseries index. Each handler passes
 * over the other kind of tombstone, except the index drop, which handles both. Their {@code @Order}
 * places them among the cleanup's other handlers: 100 Search V3 documents, 101 an aspect's search
 * fields, 300 graph edges (and, in Neo4j, the type's nodes), 301 an aspect's graph edges, 305
 * {@code via} on the graph edges that stay, 310 system metadata, 311 an aspect's system metadata,
 * 900 the type's or the aspect's own indices, which go last.
 */
@Slf4j
@Configuration
@Conditional(PreUpgradeCleanupAnalysisCondition.RetiredCleanupBeansCondition.class)
public class DeleteRetiredEntitiesSearchConfig {

  /** The graph store the ES graph service uses. */
  private static final String ELASTICSEARCH_GRAPH = "elasticsearch";

  /** The Neo4j graph store; any backend other than these two leaves its edges alone. */
  private static final String NEO4J_GRAPH = "neo4j";

  /** Slices per delete-by-query task: the engine picks them. */
  static final int SEARCH_DELETE_SLICES = AbstractBulkByScrollRequest.AUTO_SLICES;

  /** How often a running task is polled; the lock is renewed between polls. */
  static final long SEARCH_DELETE_POLL_MS = TimeUnit.SECONDS.toMillis(5);

  /**
   * A task still running after this long is cancelled and the tombstone fails until the next run.
   */
  static final long SEARCH_DELETE_TIMEOUT_MS = TimeUnit.HOURS.toMillis(1);

  /** More tasks run while documents still match, up to this many. */
  static final int SEARCH_DELETE_RETRIES = 3;

  /** Neo4j nodes deleted, with their relationships, per transaction. */
  static final int NEO4J_DELETE_BATCH_SIZE = 1000;

  /** Pause after each Neo4j batch; the lock is renewed between batches. */
  static final long NEO4J_DELETE_PAUSE_MS = 1000;

  static final String GRAPH_SKIP_REASON =
      "graph edges are kept in %s, which this cleanup can't delete from";

  static final String NO_NEO4J_GRAPH_SERVICE_REASON =
      "graphService.type is neo4j, but the graph service isn't the Neo4j one";

  static final String GRAPH_VIA_SKIP_REASON =
      "graph edges are kept in %s; Neo4j edges have no via, so there is none to clear";

  @Bean
  public ThrottledDeleteByQuery retiredEntitiesDeleteByQuery(
      @Value("${" + SETTINGS + "searchDeleteBatchSize}") final int batchSize,
      @Value("${" + SETTINGS + "searchDeleteRequestsPerSecond}") final float requestsPerSecond) {

    // Correct out-of-range values rather than fail the whole job for a step that never fails it.
    return new ThrottledDeleteByQuery(
        new ThrottledDeleteByQuery.Settings(
            (int) atLeast("searchDeleteBatchSize", batchSize, 1, 1000),
            SEARCH_DELETE_SLICES,
            requestsPerSecond,
            SEARCH_DELETE_POLL_MS,
            SEARCH_DELETE_TIMEOUT_MS,
            SEARCH_DELETE_RETRIES),
        System::currentTimeMillis,
        Thread::sleep);
  }

  @Bean
  @Order(100)
  public RetiredTombstoneHandler retiredSearchDocumentsHandler(
      final ThrottledDeleteByQuery retiredEntitiesDeleteByQuery,
      final RolloutFinishedCheck rolloutFinishedCheck) {
    return new RetiredSearchStoreHandler(
        "deleteSearchDocuments",
        RetiredSearchRecordKeys.SEARCH_DOCUMENTS,
        RetiredEntityTypeSearchTargets::v3Documents,
        ByQueryChange.DELETE,
        retiredEntitiesDeleteByQuery,
        rolloutFinishedCheck::requireStillFinished);
  }

  /**
   * Clears a retired aspect's fields from the type's Search V2 and V3 documents, in place, and from
   * the copies of those indices kept for a swap-back. A field another aspect of the type still
   * declares stays.
   */
  @Bean
  @Order(101)
  public RetiredTombstoneHandler retiredAspectSearchFieldsHandler(
      final ThrottledDeleteByQuery retiredEntitiesDeleteByQuery,
      final RolloutFinishedCheck rolloutFinishedCheck) {
    return new RetiredAspectStoreHandler(
        "clearSearchFields",
        RetiredSearchRecordKeys.SEARCH_FIELDS,
        RetiredAspectStoreHandler.Names.SEARCH_FIELDS,
        (opContext, tombstone, names) ->
            RetiredAspectSearchTargets.searchFields(
                opContext, tombstone.entityType(), tombstone.aspectName(), names),
        retiredEntitiesDeleteByQuery,
        rolloutFinishedCheck::requireStillFinished);
  }

  /**
   * The graph handler for the configured backend: delete-by-query on the Elasticsearch/OpenSearch
   * graph index, node and relationship deletes in Neo4j, and a stand-in that records the skip on
   * any other backend. Exactly one, so every backend gets an {@code @Order(300)} handler.
   */
  @Bean
  @Order(300)
  public RetiredTombstoneHandler retiredGraphEdgesHandler(
      final ThrottledDeleteByQuery retiredEntitiesDeleteByQuery,
      final RolloutFinishedCheck rolloutFinishedCheck,
      final ObjectProvider<GraphService> graphService,
      @Value("${graphService.type:" + ELASTICSEARCH_GRAPH + "}") final String graphServiceType) {
    if (NEO4J_GRAPH.equalsIgnoreCase(graphServiceType)) {
      // Looked up as a GraphService and checked here: the factory declares the bean as one, so a
      // lookup by the Neo4j class can miss it until it's created.
      if (graphService.getIfAvailable() instanceof Neo4jGraphService neo4jGraphService) {
        return new RetiredNeo4jGraphHandler(
            neo4jGraphService,
            NEO4J_DELETE_BATCH_SIZE,
            NEO4J_DELETE_PAUSE_MS,
            Thread::sleep,
            rolloutFinishedCheck::requireStillFinished);
      }
      return new RetiredStoreSkippedHandler(
          "deleteGraphEdges", RetiredSearchRecordKeys.GRAPH_EDGES, NO_NEO4J_GRAPH_SERVICE_REASON);
    }
    if (!ELASTICSEARCH_GRAPH.equalsIgnoreCase(graphServiceType)) {
      return new RetiredStoreSkippedHandler(
          "deleteGraphEdges",
          RetiredSearchRecordKeys.GRAPH_EDGES,
          String.format(GRAPH_SKIP_REASON, graphServiceType));
    }
    return new RetiredSearchStoreHandler(
        "deleteGraphEdges",
        RetiredSearchRecordKeys.GRAPH_EDGES,
        RetiredEntityTypeSearchTargets::graphEdges,
        ByQueryChange.DELETE,
        retiredEntitiesDeleteByQuery,
        rolloutFinishedCheck::requireStillFinished);
  }

  /**
   * Deletes the graph edges a retired aspect wrote, with one of its relationships that no other
   * aspect of the type declares: from an entity of the type and owned by no one, or owned by an
   * entity of the type, such as its column-level lineage (see {@link
   * RetiredAspectSearchTargets#graphEdges}). With another graph backend it records why, like {@code
   * deleteGraphEdges}.
   */
  @Bean
  @Order(301)
  public RetiredTombstoneHandler retiredAspectGraphEdgesHandler(
      final ThrottledDeleteByQuery retiredEntitiesDeleteByQuery,
      final RolloutFinishedCheck rolloutFinishedCheck,
      @Value("${graphService.type:" + ELASTICSEARCH_GRAPH + "}") final String graphServiceType) {
    if (!ELASTICSEARCH_GRAPH.equalsIgnoreCase(graphServiceType)) {
      return new RetiredStoreSkippedHandler(
          "deleteAspectGraphEdges",
          RetiredSearchRecordKeys.GRAPH_EDGES,
          String.format(GRAPH_SKIP_REASON, graphServiceType));
    }
    return new RetiredAspectStoreHandler(
        "deleteAspectGraphEdges",
        RetiredSearchRecordKeys.GRAPH_EDGES,
        RetiredAspectStoreHandler.Names.RELATIONSHIPS,
        (opContext, tombstone, names) ->
            List.of(
                new ByQueryJob(
                    RetiredAspectSearchTargets.graphEdges(
                        opContext, tombstone.entityType(), tombstone.aspectName(), names),
                    ByQueryChange.DELETE)),
        retiredEntitiesDeleteByQuery,
        rolloutFinishedCheck::requireStillFinished);
  }

  /**
   * Clears {@code via} and its status on the graph edges that stay but pass through an entity of
   * the retired type: lineage between two other entities, which stays. It runs after the edge
   * delete, so it only touches edges that stay. In a deleting run, {@code count.graphVia.deleted}
   * is the number of edges whose {@code via} was cleared, not of edges deleted.
   */
  @Bean
  @Order(305)
  public RetiredTombstoneHandler retiredGraphViaHandler(
      final ThrottledDeleteByQuery retiredEntitiesDeleteByQuery,
      final RolloutFinishedCheck rolloutFinishedCheck,
      @Value("${graphService.type:" + ELASTICSEARCH_GRAPH + "}") final String graphServiceType) {
    if (!ELASTICSEARCH_GRAPH.equalsIgnoreCase(graphServiceType)) {
      return new RetiredStoreSkippedHandler(
          "clearGraphVia",
          RetiredSearchRecordKeys.GRAPH_VIA,
          String.format(GRAPH_VIA_SKIP_REASON, graphServiceType));
    }
    return new RetiredSearchStoreHandler(
        "clearGraphVia",
        RetiredSearchRecordKeys.GRAPH_VIA,
        RetiredEntityTypeSearchTargets::graphVia,
        RetiredEntityTypeSearchTargets.CLEAR_GRAPH_VIA,
        retiredEntitiesDeleteByQuery,
        rolloutFinishedCheck::requireStillFinished);
  }

  @Bean
  @Order(310)
  public RetiredTombstoneHandler retiredSystemMetadataHandler(
      final ThrottledDeleteByQuery retiredEntitiesDeleteByQuery,
      final RolloutFinishedCheck rolloutFinishedCheck) {
    return new RetiredSearchStoreHandler(
        "deleteSystemMetadata",
        RetiredSearchRecordKeys.SYSTEM_METADATA,
        RetiredEntityTypeSearchTargets::systemMetadata,
        ByQueryChange.DELETE,
        retiredEntitiesDeleteByQuery,
        rolloutFinishedCheck::requireStillFinished);
  }

  @Bean
  @Order(311)
  public RetiredTombstoneHandler retiredAspectSystemMetadataHandler(
      final ThrottledDeleteByQuery retiredEntitiesDeleteByQuery,
      final RolloutFinishedCheck rolloutFinishedCheck) {
    return new RetiredAspectStoreHandler(
        "deleteAspectSystemMetadata",
        RetiredSearchRecordKeys.SYSTEM_METADATA,
        RetiredAspectStoreHandler.Names.NONE,
        (opContext, tombstone, names) ->
            List.of(
                new ByQueryJob(
                    RetiredAspectSearchTargets.systemMetadata(
                        opContext, tombstone.entityType(), tombstone.aspectName()),
                    ByQueryChange.DELETE)),
        retiredEntitiesDeleteByQuery,
        rolloutFinishedCheck::requireStillFinished);
  }

  @Bean
  @Order(900)
  public RetiredTombstoneHandler retiredIndicesHandler(
      final RolloutFinishedCheck rolloutFinishedCheck) {
    return new RetiredIndicesHandler(new RetiredEntityTypeIndices(), rolloutFinishedCheck);
  }
}
