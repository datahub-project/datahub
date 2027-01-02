package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.DELETED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FAILED;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome.FOUND;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.SKIP_REASON;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.count;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.detail;
import static com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys.ASPECT_SKIP_REASON;
import static com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys.GRAPH_EDGES;
import static com.linkedin.datahub.upgrade.system.retired.RetiredSearchRecordKeys.GRAPH_NODES;

import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService.LabelCounts;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * Deletes a retired entity type's nodes from the Neo4j graph, with every relationship into or out
 * of them, so no node or edge of the type is left. Neo4j labels each node with its entity type, and
 * the type's name can appear as a label in another case, so every label equal to it ignoring case
 * is deleted. Nodes go in batches, with a pause and a lock renewal between batches. The handler
 * counts again at the end and fails if anything of the type is left, so the next run tries again.
 * An aspect tombstone leaves the graph alone.
 *
 * <p>Record keys: {@code count.graphNodes.found} and {@code count.graphEdges.found} (what was
 * there, or what report-only would delete), then in a deleting run {@code .deleted} and {@code
 * .failed} (what's still there after the delete) for both, {@code graphNodes.labels} (the labels
 * deleted, or {@code none}), and {@code graphEdges.skipReason} and {@code graphNodes.skipReason}
 * for an aspect tombstone.
 */
public class RetiredNeo4jGraphHandler implements RetiredTombstoneHandler {

  private final Neo4jGraphService graphService;
  private final int batchSize;
  private final long pauseMillis;
  private final RolloutFinishedCheck.Sleeper sleeper;
  private final Consumer<RetiredTombstoneRun> rolloutRecheck;

  /**
   * @param batchSize nodes deleted per transaction
   * @param pauseMillis pause after each batch; 0 for none
   * @param rolloutRecheck throws {@link RetiredTombstoneSkippedException} if the rollout changed
   *     since the check passed; called right before a deleting run deletes from the graph
   */
  public RetiredNeo4jGraphHandler(
      @Nonnull final Neo4jGraphService graphService,
      final int batchSize,
      final long pauseMillis,
      @Nonnull final RolloutFinishedCheck.Sleeper sleeper,
      @Nonnull final Consumer<RetiredTombstoneRun> rolloutRecheck) {
    if (batchSize <= 0) {
      throw new IllegalArgumentException("The batch size must be positive, got " + batchSize);
    }
    if (pauseMillis < 0) {
      throw new IllegalArgumentException("The pause can't be negative, got " + pauseMillis);
    }
    this.graphService = Objects.requireNonNull(graphService, "graphService");
    this.batchSize = batchSize;
    this.pauseMillis = pauseMillis;
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
    this.rolloutRecheck = Objects.requireNonNull(rolloutRecheck, "rolloutRecheck");
  }

  @Nonnull
  @Override
  public String id() {
    return "deleteGraphEdges";
  }

  @Override
  public void handle(@Nonnull final RetiredTombstoneRun run) {
    final RetiredTombstone tombstone = run.getTombstone();
    if (tombstone.isAspect()) {
      run.report(detail(GRAPH_EDGES, SKIP_REASON), ASPECT_SKIP_REASON);
      run.report(detail(GRAPH_NODES, SKIP_REASON), ASPECT_SKIP_REASON);
      return;
    }
    final String entityType = tombstone.entityType();
    final List<String> labels = graphService.findLabelsIgnoringCase(entityType);
    run.report(detail(GRAPH_NODES, "labels"), labels.isEmpty() ? "none" : String.join(",", labels));
    final LabelCounts found = graphService.countNodesWithLabels(labels);
    run.report(count(GRAPH_NODES, FOUND), String.valueOf(found.nodes()));
    run.report(count(GRAPH_EDGES, FOUND), String.valueOf(found.relationships()));
    if (run.isReportOnly()) {
      return;
    }
    rolloutRecheck.accept(run);
    long nodesDeleted = 0;
    long edgesDeleted = 0;
    for (final String label : labels) {
      final LabelCounts deleted =
          graphService.deleteNodesWithLabel(label, batchSize, () -> pauseThenRenewLock(run));
      nodesDeleted += deleted.nodes();
      edgesDeleted += deleted.relationships();
    }
    run.report(count(GRAPH_NODES, DELETED), String.valueOf(nodesDeleted));
    run.report(count(GRAPH_EDGES, DELETED), String.valueOf(edgesDeleted));
    // Looks the labels up again, so a label written in another case during the run is counted.
    final LabelCounts left =
        graphService.countNodesWithLabels(graphService.findLabelsIgnoringCase(entityType));
    run.report(count(GRAPH_NODES, FAILED), String.valueOf(left.nodes()));
    run.report(count(GRAPH_EDGES, FAILED), String.valueOf(left.relationships()));
    if (left.nodes() > 0 || left.relationships() > 0) {
      throw new IllegalStateException(
          left.nodes()
              + " node(s) and "
              + left.relationships()
              + " relationship(s) of "
              + entityType
              + " are still in Neo4j after the delete");
    }
  }

  private void pauseThenRenewLock(@Nonnull final RetiredTombstoneRun run) {
    if (pauseMillis > 0) {
      try {
        sleeper.sleep(pauseMillis);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted between Neo4j delete batches", e);
      }
    }
    // Renewed right before the next batch, so a run that lost the lock deletes nothing more.
    run.renewLock();
  }
}
