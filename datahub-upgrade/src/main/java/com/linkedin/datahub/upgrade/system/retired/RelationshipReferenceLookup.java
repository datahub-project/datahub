package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Counts;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Counts the references to a retired entity type in other entities' {@code @Relationship} fields
 * that the cleanup removes (see {@link RelationshipFields}): a urn in a list or an optional field,
 * and, when the tombstone sets {@code cascade}, a urn in a required single field or a key aspect.
 * {@link RelationshipReferencePlace}, with the same id, removes them. Every other edge into the
 * type is counted by {@link GraphEdgeReferenceLookup}.
 *
 * <p>Counts edges, from {@link IncomingEdgeIndex#countOnce}, which it shares with {@link
 * GraphEdgeReferenceLookup}, and samples the first {@value RetiredRecordKeys#MAX_SAMPLES} in order
 * of source urn, as {@link GraphEdgeReferenceLookup} does. Adds the referrers the last run that
 * deleted couldn't remove (see {@link PlaceReferrers}): one that still holds the type's urns counts
 * once more, on top of its edges, and one the place now leaves is kept and stops the tombstone.
 *
 * <p>With a graph backend other than Elasticsearch, OpenSearch or Neo4j, it doesn't look, and the
 * tombstone is skipped.
 */
public class RelationshipReferenceLookup implements RetiredReferenceLookup {

  static final String ID = "relationships";

  private final IncomingEdgeIndex index;
  private final RelationshipFields fields;
  private final RetiredReferencePlace place;

  /**
   * @param place the place that removes the references, which reads the pending referrers back; its
   *     id must be this lookup's
   * @throws IllegalArgumentException if the place's id isn't this lookup's
   */
  public RelationshipReferenceLookup(
      @Nonnull final IncomingEdgeIndex index,
      @Nonnull final RelationshipFields fields,
      @Nonnull final RetiredReferencePlace place) {
    this.index = Objects.requireNonNull(index, "index");
    this.fields = Objects.requireNonNull(fields, "fields");
    this.place = Objects.requireNonNull(place, "place");
    if (!ID.equals(place.id())) {
      throw new IllegalArgumentException(
          "The place's id must be '" + ID + "', got '" + place.id() + "'");
    }
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "other entities' @Relationship fields the cleanup removes the type's urns from";
  }

  /** No: edges point at entities. A retired aspect's own edges are its data, not references. */
  @Override
  public boolean looksUpAspects() {
    return false;
  }

  @Nonnull
  @Override
  public Level level() {
    return Level.WARN;
  }

  /**
   * @throws UncheckedIOException or a search client exception if the graph index can't be read
   * @throws RuntimeException if a pending referrer's aspect can't be read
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
    final long edges = counts.of(removed);
    final List<RetiredReferenceFindings.Sample> samples = new ArrayList<>();
    if (edges > 0) {
      run.renewLock();
      samples.addAll(
          GraphEdgeReferenceLookup.samples(fields, index.sample(run, removed, true), cascade));
    }
    final PlaceReferrers pending = new PlaceReferrers(run, place);
    pending.addPending();
    final RetiredReferenceFindings fromRecord = pending.found();
    samples.addAll(fromRecord.samples());
    return new RetiredReferenceFindings(
        edges + fromRecord.found(), 0, 0, samples, null, pending.kept());
  }

  /** Graph edge fields, which the catalog lookup leaves to the graph edge lookups. */
  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of();
  }
}
