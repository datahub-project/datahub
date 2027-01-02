package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Counts;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.IncomingEdge;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Pair;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Finds the graph edges into a retired entity type from entities of other types whose references
 * the cleanup leaves (see {@link RelationshipFields}). They are reported, with samples, and don't
 * block the delete: a urn in a required single field or a key aspect when the tombstone doesn't set
 * {@code cascade}, a urn in a field where an empty value means "all", and an edge that no known
 * field makes. The edges whose references the cleanup removes are counted by {@link
 * RelationshipReferenceLookup} instead.
 *
 * <p>It also counts the edges into urns that nest one of the type in their key, such as a schema
 * field of an entity of the type (see {@link IncomingEdgeIndex#countNested}): no place removes a
 * nested urn, so each one is left. They are sampled after the other edges, and recorded as the
 * reason {@value #NESTED_PAIR}.
 *
 * <p>Every edge into the type is classified, not only the samples: {@link
 * IncomingEdgeIndex#countOnce} counts them by source entity type and relationship, and this lookup
 * counts every edge that isn't of a pair the cleanup removes. The first {@value
 * RetiredRecordKeys#MAX_SAMPLES} of them, in order of source urn, are sampled as the source urn
 * and, when one field makes the edge's relationship, {@code <aspect>.<field>}. Each pair the
 * cleanup leaves is recorded as {@code incomingEdges.stopReason.<i>}: {@code <source type>
 * <relationship> (<edges>): <why>}.
 *
 * <p>Edges out of the type, including those between two entities of the type, are the type's own
 * data, deleted with it. They aren't references: the lookup counts them under {@code
 * count.outgoingEdges.found} and they never stop the tombstone.
 *
 * <p>With a graph backend other than Elasticsearch, OpenSearch or Neo4j, it doesn't look, and the
 * tombstone is skipped, rather than guess.
 */
public class GraphEdgeReferenceLookup implements RetiredReferenceLookup {

  static final String ID = "incomingEdges";
  static final String OUTGOING_STORE = "outgoingEdges";
  static final String STOP_REASON = "stopReason";
  static final String NESTED_PAIR = "edges into urns that nest the type";
  static final String NESTED_REASON = "no place removes a urn nested in another urn's key";

  private final IncomingEdgeIndex index;
  private final RelationshipFields fields;

  public GraphEdgeReferenceLookup(
      @Nonnull final IncomingEdgeIndex index, @Nonnull final RelationshipFields fields) {
    this.index = Objects.requireNonNull(index, "index");
    this.fields = Objects.requireNonNull(fields, "fields");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "graph edges into the type from other entities' @Relationship fields the cleanup can't"
        + " change";
  }

  /** No: edges point at entities. A retired aspect's own edges are its data, not references. */
  @Override
  public boolean looksUpAspects() {
    return false;
  }

  /**
   * Support: an edge comes from a field of another entity that the cleanup can't change, and no
   * page in the UI removes it, so support removes the source record or field through the API.
   */
  @Nonnull
  @Override
  public Level level() {
    return Level.SUPPORT;
  }

  /**
   * @throws UncheckedIOException or a search client exception if the graph index can't be read
   */
  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    if (!index.canRead()) {
      return RetiredReferenceFindings.notLooked(IncomingEdgeIndex.UNSUPPORTED_GRAPH_REASON);
    }
    final boolean cascade = run.getTombstone().cascade();
    final Counts counts = index.countOnce(run);
    final Map<String, Set<String>> removed = fields.warnPairs(counts.byPair(), cascade);
    final long direct = Math.max(0, counts.total() - counts.of(removed));
    run.renewLock();
    final long nested = index.countNested(run);
    final List<RetiredReferenceFindings.Sample> samples = new ArrayList<>();
    final int reasons = direct > 0 ? reportStopReasons(run, counts, cascade) : 0;
    if (direct > 0) {
      run.renewLock();
      samples.addAll(samples(fields, index.sample(run, removed, false), cascade));
    }
    if (nested > 0) {
      if (reasons < RetiredRecordKeys.MAX_SAMPLES) {
        run.report(
            RetiredRecordKeys.detail(ID, STOP_REASON + "." + reasons),
            NESTED_PAIR + " (" + nested + "): " + NESTED_REASON);
      }
      run.renewLock();
      for (RetiredReferenceFindings.Sample sample :
          samples(fields, index.sampleNested(run), cascade)) {
        if (!samples.contains(sample)) {
          samples.add(sample);
        }
      }
    }
    run.renewLock();
    run.report(
        RetiredRecordKeys.count(OUTGOING_STORE, RetiredRecordKeys.Outcome.FOUND),
        String.valueOf(index.countOutgoing(run)));
    return new RetiredReferenceFindings(direct + nested, 0, 0, samples, null, null);
  }

  /**
   * One sample per source urn and field: the source urn, and the field when one field makes the
   * edge's relationship.
   */
  @Nonnull
  static List<RetiredReferenceFindings.Sample> samples(
      @Nonnull final RelationshipFields fields,
      @Nonnull final List<IncomingEdge> edges,
      final boolean cascade) {
    final Set<RetiredReferenceFindings.Sample> samples = new LinkedHashSet<>();
    for (IncomingEdge edge : edges) {
      samples.add(
          new RetiredReferenceFindings.Sample(
              edge.sourceUrn(),
              fields.classify(edge.sourceType(), edge.relationshipType(), cascade).field()));
    }
    return List.copyOf(samples);
  }

  /** Records why the cleanup leaves each pair it leaves; returns how many it recorded. */
  private int reportStopReasons(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Counts counts, final boolean cascade) {
    int i = 0;
    for (Map.Entry<Pair, Long> entry : counts.byPair().entrySet()) {
      if (i == RetiredRecordKeys.MAX_SAMPLES) {
        return i;
      }
      final Pair pair = entry.getKey();
      final String reason =
          fields.classify(pair.sourceType(), pair.relationshipType(), cascade).stopReason();
      if (reason != null) {
        run.report(
            RetiredRecordKeys.detail(ID, STOP_REASON + "." + i++),
            RetiredRecordKeys.cut(
                pair.sourceType()
                    + " "
                    + pair.relationshipType()
                    + " ("
                    + entry.getValue()
                    + "): "
                    + reason));
      }
    }
    return i;
  }

  /** Graph edge fields, which the catalog lookup leaves to the graph edge lookups. */
  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of();
  }
}
