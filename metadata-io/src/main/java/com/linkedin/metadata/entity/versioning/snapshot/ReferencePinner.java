package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.PinnedReference;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Decides which URN references of a snapshot are pinned and builds the pin report.
 *
 * <p>Rules: a reference to the entity being snapshotted becomes a reference to the new snapshot; a
 * reference to HEAD of another version set becomes a reference to that set's latest snapshot (when
 * it has one). Everything else stays as it is.
 *
 * <p>Columns are the special case: a column reference points into its dataset, so it follows the
 * dataset's pin and is rewritten to the matching column copy ({@link SnapshotColumns}). A snapshot
 * copies only the columns named by its dataset's {@code schemaMetadata}, so a reference to a column
 * that has no copy keeps pointing at the live column (and is reported LIVE) rather than at a copy
 * that does not exist.
 */
final class ReferencePinner {

  /**
   * @param rewrites old URN string to new URN string, for every reference to rewrite
   * @param liveVersionable referenced entities of versionable types that stay live: HEAD of a set
   *     with no snapshot yet, an unversioned entity, or a column of a pinned dataset that has no
   *     copy. They are reported as LIVE.
   */
  record Plan(@Nonnull Map<String, String> rewrites, @Nonnull Set<Urn> liveVersionable) {}

  private ReferencePinner() {}

  /**
   * Plans the rewrites of one snapshot with one batched read of the referenced entities.
   *
   * @param primary system context reading primary storage
   * @param liveUrn HEAD being snapshotted
   * @param snapshotUrn the new snapshot
   * @param copiedColumns HEAD's columns that the new snapshot copies
   * @param referenced every URN string referenced by the copied aspects
   * @return the rewrites and the referenced entities that stay live
   */
  @Nonnull
  static Plan plan(
      @Nonnull OperationContext primary,
      @Nonnull Urn liveUrn,
      @Nonnull Urn snapshotUrn,
      @Nonnull Set<Urn> copiedColumns,
      @Nonnull Set<String> referenced) {
    final Map<String, Urn> parsed = new HashMap<>();
    for (String s : referenced) {
      final Urn urn = parseUrnOrNull(s);
      if (urn != null) {
        parsed.put(s, urn);
      }
    }
    final Set<Urn> owners =
        parsed.values().stream().map(ReferencePinner::ownerOf).collect(Collectors.toSet());

    final Map<Urn, Urn> pinned = new HashMap<>();
    pinned.put(liveUrn, snapshotUrn);
    final Set<Urn> live = new HashSet<>();
    pinOtherHeads(primary, versionable(primary, owners, liveUrn), pinned, live);

    final Set<Urn> existingCopies =
        existingColumnCopies(primary, parsed.values(), pinned, liveUrn, snapshotUrn, copiedColumns);
    final Map<String, String> rewrites = new HashMap<>();
    parsed.forEach(
        (reference, urn) -> {
          final Urn rewritten = rewrite(urn, pinned);
          if (rewritten == null) {
            return;
          }
          if (SnapshotColumns.parentOf(urn) != null && !existingCopies.contains(rewritten)) {
            live.add(urn);
            return;
          }
          rewrites.put(reference, rewritten.toString());
        });
    return new Plan(rewrites, live);
  }

  /**
   * The column copies that column references would be rewritten to and that exist: for HEAD being
   * snapshotted, the columns this snapshot copies; for another pinned dataset, the copies its
   * latest snapshot holds (one batched existence check).
   */
  @Nonnull
  private static Set<Urn> existingColumnCopies(
      @Nonnull OperationContext primary,
      @Nonnull Collection<Urn> references,
      @Nonnull Map<Urn, Urn> pinned,
      @Nonnull Urn liveUrn,
      @Nonnull Urn snapshotUrn,
      @Nonnull Set<Urn> copiedColumns) {
    final Set<Urn> existing = new HashSet<>();
    copiedColumns.forEach(column -> existing.add(SnapshotColumns.copyUrn(snapshotUrn, column)));
    final Set<Urn> toCheck = new HashSet<>();
    for (Urn urn : references) {
      final Urn dataset = SnapshotColumns.parentOf(urn);
      if (dataset != null && !dataset.equals(liveUrn) && pinned.containsKey(dataset)) {
        toCheck.add(SnapshotColumns.copyUrn(pinned.get(dataset), urn));
      }
    }
    if (!toCheck.isEmpty()) {
      primary
          .getAspectRetriever()
          .entityExists(primary, toCheck)
          .forEach(
              (copy, exists) -> {
                if (Boolean.TRUE.equals(exists)) {
                  existing.add(copy);
                }
              });
    }
    return existing;
  }

  /** Referenced entities, other than HEAD itself, whose type can be versioned. */
  @Nonnull
  private static Set<Urn> versionable(
      @Nonnull OperationContext primary, @Nonnull Set<Urn> owners, @Nonnull Urn liveUrn) {
    return owners.stream()
        .filter(u -> !u.equals(liveUrn))
        .filter(
            u ->
                primary
                    .getEntityRegistry()
                    .findEntitySpec(u.getEntityType())
                    .map(es -> es.hasAspect(VERSION_PROPERTIES_ASPECT_NAME))
                    .orElse(false))
        .collect(Collectors.toSet());
  }

  /**
   * Pins each HEAD among {@code versionable} to its set's latest snapshot, and records the ones
   * that stay live: HEADs with no snapshot yet, and entities that aren't versioned. Members of
   * append-only sets are neither pinned nor reported.
   */
  private static void pinOtherHeads(
      @Nonnull OperationContext primary,
      @Nonnull Set<Urn> versionable,
      @Nonnull Map<Urn, Urn> pinned,
      @Nonnull Set<Urn> live) {
    if (versionable.isEmpty()) {
      return;
    }
    final Map<Urn, Map<String, Aspect>> props =
        primary
            .getAspectRetriever()
            .getLatestAspectObjects(primary, versionable, Set.of(VERSION_PROPERTIES_ASPECT_NAME));
    final Map<Urn, Urn> setOfHead = new HashMap<>();
    for (Urn urn : versionable) {
      final Aspect aspect = props.getOrDefault(urn, Map.of()).get(VERSION_PROPERTIES_ASPECT_NAME);
      final VersionProperties vp = aspect == null ? null : new VersionProperties(aspect.data());
      if (vp == null) {
        live.add(urn);
      } else if (VersionSnapshotMarker.hasHeadLabel(vp)) {
        setOfHead.put(urn, vp.getVersionSet());
      }
    }
    if (setOfHead.isEmpty()) {
      return;
    }
    final Map<Urn, Map<String, Aspect>> sets =
        primary
            .getAspectRetriever()
            .getLatestAspectObjects(
                primary,
                new HashSet<>(setOfHead.values()),
                Set.of(VERSION_SET_PROPERTIES_ASPECT_NAME));
    final Map<Urn, Urn> latestOfHead = new HashMap<>();
    setOfHead.forEach(
        (head, set) -> {
          final Aspect aspect =
              sets.getOrDefault(set, Map.of()).get(VERSION_SET_PROPERTIES_ASPECT_NAME);
          final VersionSetProperties setProperties =
              aspect == null ? null : new VersionSetProperties(aspect.data());
          // A HEAD label in a set without snapshots is an ordinary member: neither pinned nor live.
          final boolean ordinaryMember =
              setProperties != null && !VersionSnapshotMarker.isHead(head, setProperties);
          if (ordinaryMember) {
            return;
          }
          final Urn latest = setProperties == null ? null : setProperties.getLatest();
          if (latest != null && !latest.equals(head)) {
            latestOfHead.put(head, latest);
          } else {
            live.add(head);
          }
        });
    if (latestOfHead.isEmpty()) {
      return;
    }
    // Only a snapshot is pinned to, as when resolving "latest": a regular version that is the
    // set's latest can still change, so HEAD stays live.
    final Map<Urn, Map<String, Aspect>> latestProps =
        primary
            .getAspectRetriever()
            .getLatestAspectObjects(
                primary,
                new HashSet<>(latestOfHead.values()),
                Set.of(VERSION_PROPERTIES_ASPECT_NAME));
    latestOfHead.forEach(
        (head, latest) -> {
          final Aspect aspect =
              latestProps.getOrDefault(latest, Map.of()).get(VERSION_PROPERTIES_ASPECT_NAME);
          if (aspect != null
              && VersioningSideEffectSupport.isSnapshot(new VersionProperties(aspect.data()))) {
            pinned.put(head, latest);
          } else {
            live.add(head);
          }
        });
  }

  /** Where a reference points after pinning; null when it stays as it is. */
  @Nullable
  private static Urn rewrite(@Nonnull Urn urn, @Nonnull Map<Urn, Urn> pinned) {
    final Urn dataset = SnapshotColumns.parentOf(urn);
    if (dataset != null) {
      final Urn pinnedDataset = pinned.get(dataset);
      return pinnedDataset == null ? null : SnapshotColumns.copyUrn(pinnedDataset, urn);
    }
    return pinned.get(urn);
  }

  /** The entity a reference points into: a column's dataset, or the referenced entity itself. */
  @Nonnull
  private static Urn ownerOf(@Nonnull Urn urn) {
    final Urn dataset = SnapshotColumns.parentOf(urn);
    return dataset != null ? dataset : urn;
  }

  /**
   * The pin report entries of one aspect, read from its data before it is rewritten. References to
   * the snapshotted entity itself (or its columns) are not reported, as they are internal;
   * references to versionable entities are PINNED (rewritten) or LIVE. References to entities that
   * can't be versioned (users, tags, platforms) are not reported, since pinning never changes them.
   *
   * @param aspectName the aspect the references are in
   * @param data the aspect's data, not yet rewritten
   * @param schema the aspect's schema
   * @param liveUrn HEAD being snapshotted
   * @param plan the snapshot's plan
   * @return the report entries, in the order the references appear
   */
  @Nonnull
  static List<PinnedReference> report(
      @Nonnull String aspectName,
      @Nonnull DataMap data,
      @Nonnull DataSchema schema,
      @Nonnull Urn liveUrn,
      @Nonnull Plan plan) {
    final Set<String> refs = new LinkedHashSet<>();
    UrnReferenceRewriter.collect(data, schema, refs);
    final List<PinnedReference> report = new ArrayList<>();
    for (String ref : refs) {
      final Urn from = parseUrnOrNull(ref);
      if (from == null) {
        continue;
      }
      final Urn owner = ownerOf(from);
      if (owner.equals(liveUrn)) {
        continue;
      }
      final String rewritten = plan.rewrites().get(ref);
      if (rewritten != null) {
        report.add(
            new PinnedReference(
                aspectName, from, parseUrnOrNull(rewritten), PinnedReference.Status.PINNED));
      } else if (plan.liveVersionable().contains(owner) || plan.liveVersionable().contains(from)) {
        report.add(new PinnedReference(aspectName, from, from, PinnedReference.Status.LIVE));
      }
    }
    return report;
  }

  @Nullable
  private static Urn parseUrnOrNull(@Nonnull String value) {
    try {
      return Urn.createFromString(value);
    } catch (URISyntaxException e) {
      return null;
    }
  }
}
