package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_LABEL_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.BatchResolveItem;
import com.linkedin.metadata.entity.versioning.BatchResolveResult;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException.Code;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Resolves entities at versions (HEAD, latest or a label), many at a time. Primary storage is read
 * in at most three calls whatever the number of items (the first one per entity type): the live
 * entities' key, versionProperties and status, the version sets, then the versionProperties and
 * status of the versions to compare against (latest members and labelled snapshot candidates). Only
 * a label in an append-only set needs a search per item; it runs as the caller, so the caller's
 * view restrictions apply.
 *
 * <p>A version never resolves to a soft-deleted entity (status.removed): it resolves as not found.
 * There is no fallback: when the latest snapshot is soft-deleted, latest is not found until the
 * set's stored latest pointer is moved, which is not done here.
 */
final class VersionResolver {

  private final VersionSnapshotRules snapshotRules;
  private final VersionSnapshotSupport support;

  /**
   * @param snapshotRules the per-type snapshot rules, for sets that store no naming rule
   * @param support shared reads and naming
   */
  VersionResolver(
      @Nonnull VersionSnapshotRules snapshotRules, @Nonnull VersionSnapshotSupport support) {
    this.snapshotRules = snapshotRules;
    this.support = support;
  }

  /** What a resolve asks for. */
  private enum Requested {
    HEAD,
    LATEST,
    LABEL;

    /**
     * @param version {@code HEAD} or {@code latest} (case-insensitive), or a label
     */
    static Requested of(@Nonnull String version) {
      if (VersionSnapshotMarker.HEAD_LABEL.equalsIgnoreCase(version)) {
        return HEAD;
      }
      return VersionSnapshotMarker.LATEST_LABEL.equalsIgnoreCase(version) ? LATEST : LABEL;
    }
  }

  /**
   * One item on its way through the reads. Each read fills in what it read; an item is settled once
   * it has a result or a versioning-rule failure, and later reads skip it.
   */
  private static final class Resolve {
    private final BatchResolveItem item;
    private final Requested requested;
    @Nullable EntitySpec spec;
    @Nullable VersionProperties properties;
    @Nullable VersionSetProperties set;
    boolean inSnapshotSet;
    @Nullable Urn toCompare;
    private final Set<Urn> removed = new HashSet<>();
    @Nullable private ResolvedVersion resolved;
    @Nullable private VersionSnapshotException failure;

    Resolve(@Nonnull BatchResolveItem item) {
      this.item = item;
      this.requested = Requested.of(item.version());
    }

    Urn liveUrn() {
      return item.liveUrn();
    }

    boolean isOpen() {
      return resolved == null && failure == null;
    }

    void markRemoved(@Nonnull Urn urn) {
      removed.add(urn);
    }

    /** Settles on {@code entityUrn}, or on not found when that entity is soft-deleted. */
    void settle(@Nullable String label, @Nullable Urn entityUrn) {
      final boolean softDeleted = entityUrn != null && removed.contains(entityUrn);
      resolved = new ResolvedVersion(item.liveUrn(), label, softDeleted ? null : entityUrn);
    }

    void fail(@Nonnull VersionSnapshotException e) {
      failure = e;
    }

    @Nonnull
    BatchResolveResult toResult() {
      return failure == null
          ? BatchResolveResult.ok(item, settled())
          : BatchResolveResult.error(item, failure.getCode(), failure.getMessage());
    }

    @Nonnull
    ResolvedVersion orThrow() {
      if (failure != null) {
        throw failure;
      }
      return settled();
    }

    @Nonnull
    private ResolvedVersion settled() {
      if (resolved == null) {
        throw new IllegalStateException(item.liveUrn() + " was left unresolved");
      }
      return resolved;
    }
  }

  /**
   * Each item's entity at its version, in order. A versioning-rule failure (an unknown type, a
   * snapshot URN, a broken naming rule) belongs to its item; any other failure fails the call.
   *
   * @param callerContext the caller's context, for the searches a label lookup needs
   * @param items live URNs with {@code HEAD}, {@code latest} (any case) or a label
   * @return one result per item
   */
  @Nonnull
  List<BatchResolveResult> resolveVersions(
      @Nonnull OperationContext callerContext, @Nonnull List<BatchResolveItem> items) {
    return resolveAll(callerContext, items).stream().map(Resolve::toResult).toList();
  }

  /**
   * The entity at a version: a batch of one.
   *
   * @param callerContext the caller's context, for the search a label lookup needs
   * @param liveUrn the entity as callers know it (HEAD, or a member of an append-only set)
   * @param version {@code HEAD}, {@code latest} (any case) or a label
   * @return the resolved label and URN; a null URN when the version doesn't exist
   * @throws VersionSnapshotException for a versioning-rule failure, e.g. NOT_LIVE for a snapshot
   */
  @Nonnull
  ResolvedVersion resolveVersion(
      @Nonnull OperationContext callerContext, @Nonnull Urn liveUrn, @Nonnull String version) {
    return resolveAll(callerContext, List.of(new BatchResolveItem(liveUrn, version)))
        .get(0)
        .orThrow();
  }

  @Nonnull
  private List<Resolve> resolveAll(
      @Nonnull OperationContext callerContext, @Nonnull List<BatchResolveItem> items) {
    final OperationContext primary = support.primary();
    final List<Resolve> resolves = items.stream().map(this::start).toList();
    readLiveEntities(primary, open(resolves));
    resolveUnversioned(open(resolves));
    readSetsAndPlan(callerContext, primary, open(resolves));
    compareVersions(primary, open(resolves));
    return resolves;
  }

  @Nonnull
  private static List<Resolve> open(@Nonnull List<Resolve> resolves) {
    return resolves.stream().filter(Resolve::isOpen).toList();
  }

  @Nonnull
  private Resolve start(@Nonnull BatchResolveItem item) {
    final Resolve resolve = new Resolve(item);
    try {
      resolve.spec = support.entitySpec(item.liveUrn());
    } catch (VersionSnapshotException e) {
      resolve.fail(e);
    }
    return resolve;
  }

  /**
   * Read 1 (one read per entity type): the key and status of every live entity, with its
   * versionProperties when the type is versioned. A missing key means the entity doesn't exist; a
   * key with the snapshot marker is NOT_LIVE. Every type's key is read: a snapshot's column copies
   * are schemaField entities, which carry the marker but have no versionProperties.
   */
  private void readLiveEntities(@Nonnull OperationContext primary, @Nonnull List<Resolve> open) {
    if (open.isEmpty()) {
      return;
    }
    // One read per entity type: the retriever reads every URN of a request as the first one's type.
    final Map<String, Map<Urn, Set<String>>> requestByType = new HashMap<>();
    for (Resolve resolve : open) {
      requestByType
          .computeIfAbsent(resolve.liveUrn().getEntityType(), type -> new HashMap<>())
          .put(resolve.liveUrn(), aspectsToRead(resolve.spec));
    }
    final Map<Urn, Map<String, SystemAspect>> read = new HashMap<>();
    for (Map<Urn, Set<String>> request : requestByType.values()) {
      read.putAll(primary.getAspectRetriever().getLatestSystemAspects(primary, request));
    }
    for (Resolve resolve : open) {
      applyLiveEntity(resolve, read.getOrDefault(resolve.liveUrn(), Map.of()));
    }
  }

  @Nonnull
  private static Set<String> aspectsToRead(@Nonnull EntitySpec spec) {
    final Set<String> names = new HashSet<>();
    names.add(spec.getKeyAspectName());
    if (spec.hasAspect(VERSION_PROPERTIES_ASPECT_NAME)) {
      names.add(VERSION_PROPERTIES_ASPECT_NAME);
    }
    if (spec.hasAspect(STATUS_ASPECT_NAME)) {
      names.add(STATUS_ASPECT_NAME);
    }
    return names;
  }

  private static void applyLiveEntity(
      @Nonnull Resolve resolve, @Nonnull Map<String, SystemAspect> aspects) {
    final SystemAspect key = aspects.get(resolve.spec.getKeyAspectName());
    final SystemAspect vpAspect = aspects.get(VERSION_PROPERTIES_ASPECT_NAME);
    final SystemAspect status = aspects.get(STATUS_ASPECT_NAME);
    if (status != null && isRemoved(status.getRecordTemplate().data())) {
      resolve.markRemoved(resolve.liveUrn());
    }
    if (key == null) {
      resolve.settle(null, null);
    } else if (VersionSnapshotSupport.isSnapshotKey(key)) {
      resolve.fail(
          new VersionSnapshotException(
              Code.NOT_LIVE, resolve.liveUrn() + " is a version snapshot"));
    } else if (vpAspect != null) {
      resolve.properties = new VersionProperties(vpAspect.getRecordTemplate().data());
    }
  }

  private static boolean isRemoved(@Nonnull DataMap statusData) {
    return Boolean.TRUE.equals(new Status(statusData).isRemoved());
  }

  /**
   * Entities with no versions (an unversioned type, or no versionProperties), needing no further
   * read: read 1 found their key. HEAD and latest are the entity itself unless it is soft-deleted.
   */
  private static void resolveUnversioned(@Nonnull List<Resolve> open) {
    open.stream()
        .filter(r -> r.properties == null)
        .forEach(r -> r.settle(null, r.requested == Requested.LABEL ? null : r.liveUrn()));
  }

  /**
   * Read 2: the version sets, then what each item still has to compare against. A HEAD-labelled
   * entity always needs its set to tell HEAD of a snapshot set from an ordinary version; a member
   * of an append-only set needs it only for latest.
   */
  private void readSetsAndPlan(
      @Nonnull OperationContext callerContext,
      @Nonnull OperationContext primary,
      @Nonnull List<Resolve> open) {
    final List<Urn> setUrns =
        open.stream()
            .filter(VersionResolver::needsSet)
            .map(r -> r.properties.getVersionSet())
            .toList();
    final Map<Urn, VersionSetProperties> sets =
        VersionSnapshotSupport.readAspects(
            primary, setUrns, VERSION_SET_PROPERTIES_ASPECT_NAME, VersionSetProperties::new);
    for (Resolve resolve : open) {
      resolve.set = needsSet(resolve) ? sets.get(resolve.properties.getVersionSet()) : null;
      // The label only pre-filters: a HEAD label in a set without snapshots is an ordinary version.
      final VersionSetProperties headSet =
          VersionSnapshotMarker.hasHeadLabel(resolve.properties) ? resolve.set : null;
      resolve.inSnapshotSet = VersionSnapshotMarker.isHead(resolve.liveUrn(), headSet);
      try {
        if (resolve.inSnapshotSet) {
          planInSnapshotSet(resolve);
        } else {
          planInAppendOnlySet(callerContext, resolve);
        }
      } catch (VersionSnapshotException e) {
        resolve.fail(e);
      }
    }
  }

  private static boolean needsSet(@Nonnull Resolve resolve) {
    return VersionSnapshotMarker.hasHeadLabel(resolve.properties)
        || resolve.requested == Requested.LATEST;
  }

  /**
   * HEAD of a snapshot set: HEAD is itself, latest is the newest snapshot (HEAD while there is
   * none), and a label names a snapshot whose URN is derived with the set's naming rule.
   */
  private void planInSnapshotSet(@Nonnull Resolve resolve) {
    final Urn liveUrn = resolve.liveUrn();
    switch (resolve.requested) {
      case HEAD -> resolve.settle(VersionSnapshotMarker.HEAD_LABEL, liveUrn);
      case LATEST -> {
        final VersionSetProperties set = resolve.set;
        final boolean hasOtherLatest = set.hasLatest() && !set.getLatest().equals(liveUrn);
        if (hasOtherLatest) {
          resolve.toCompare = set.getLatest();
        } else {
          resolve.settle(VersionSnapshotMarker.HEAD_LABEL, liveUrn);
        }
      }
      case LABEL -> {
        final Urn candidate = snapshotCandidate(resolve);
        if (candidate == null) {
          resolve.settle(resolve.item.version(), null);
        } else {
          resolve.toCompare = candidate;
        }
      }
    }
  }

  /**
   * The URN HEAD's snapshot labelled with the requested label would have, or null when the label is
   * malformed or there is no naming rule. The URN is derived with the naming rule stored on the
   * set, never parsed; a set without one (written before it was stored) falls back to the policy.
   */
  @Nullable
  private Urn snapshotCandidate(@Nonnull Resolve resolve) {
    final String label = resolve.item.version();
    if (!VersionSnapshotSupport.LABEL_PATTERN.matcher(label).matches()) {
      return null;
    }
    final Optional<String> urnKeyField =
        resolve.set.hasUrnKeyField()
            ? Optional.of(resolve.set.getUrnKeyField())
            : snapshotRules.rule(resolve.spec.getName()).map(SnapshotRule::urnKeyField);
    return urnKeyField
        .map(
            field ->
                VersionSnapshotSupport.snapshotUrnFor(
                    resolve.liveUrn(), resolve.spec, field, label))
        .orElse(null);
  }

  /**
   * A member of an append-only set (no HEAD): HEAD doesn't exist, latest comes from the set, and a
   * label is looked up through search.
   */
  private void planInAppendOnlySet(
      @Nonnull OperationContext callerContext, @Nonnull Resolve resolve) {
    switch (resolve.requested) {
      case HEAD -> resolve.settle(VersionSnapshotMarker.HEAD_LABEL, null);
      case LATEST -> {
        if (resolve.set == null) {
          resolve.settle(null, null);
        } else {
          resolve.toCompare = resolve.set.getLatest();
        }
      }
      case LABEL ->
          resolve.settle(
              resolve.item.version(),
              searchLabel(
                  callerContext,
                  resolve.spec,
                  resolve.properties.getVersionSet(),
                  resolve.item.version()));
    }
  }

  /**
   * Label lookup in an append-only set; goes through search, so it lags the index. It runs as the
   * caller, so a version the caller's view restrictions hide is not found.
   */
  @Nullable
  private Urn searchLabel(
      @Nonnull OperationContext callerContext,
      @Nonnull EntitySpec spec,
      @Nonnull Urn versionSetUrn,
      @Nonnull String label) {
    final ScrollResult result =
        support.scrollAsCaller(
            callerContext,
            spec.getName(),
            QueryUtils.newConjunctiveFilter(
                CriterionUtils.buildCriterion(
                    VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSetUrn.toString()),
                CriterionUtils.buildCriterion(VERSION_LABEL_FIELD_NAME, Condition.EQUAL, label)),
            null,
            1);
    return result.getEntities().isEmpty() ? null : result.getEntities().get(0).getEntity();
  }

  /**
   * Read 3: versionProperties and status of the latest members and labelled candidates, then each
   * item's answer from them. A soft- or hard-deleted candidate is not found; HEAD is not used in
   * its place.
   */
  private static void compareVersions(
      @Nonnull OperationContext primary, @Nonnull List<Resolve> open) {
    // One read per entity type: the retriever reads every URN of a request as the first one's type.
    final Map<String, Set<Urn>> candidatesByType =
        open.stream()
            .map(r -> r.toCompare)
            .filter(Objects::nonNull)
            .collect(Collectors.groupingBy(Urn::getEntityType, Collectors.toSet()));
    final Map<Urn, Map<String, Aspect>> read = new HashMap<>();
    for (Set<Urn> candidates : candidatesByType.values()) {
      read.putAll(
          primary
              .getAspectRetriever()
              .getLatestAspectObjects(
                  primary, candidates, Set.of(VERSION_PROPERTIES_ASPECT_NAME, STATUS_ASPECT_NAME)));
    }
    for (Resolve resolve : open) {
      final Map<String, Aspect> aspects = read.getOrDefault(resolve.toCompare, Map.of());
      final Aspect status = aspects.get(STATUS_ASPECT_NAME);
      if (status != null && isRemoved(status.data())) {
        resolve.markRemoved(resolve.toCompare);
      }
      final Aspect vpAspect = aspects.get(VERSION_PROPERTIES_ASPECT_NAME);
      if (vpAspect == null) {
        // Hard-deleted (or never written): not found, and HEAD is not used in its place.
        final String label = resolve.requested == Requested.LABEL ? resolve.item.version() : null;
        resolve.settle(label, null);
      } else if (resolve.inSnapshotSet) {
        settleInSnapshotSet(resolve, new VersionProperties(vpAspect.data()));
      } else {
        // Latest of an append-only set is whatever the set names, snapshot or not.
        final VersionProperties compared = new VersionProperties(vpAspect.data());
        resolve.settle(compared.getVersion().getVersionTag(), resolve.toCompare);
      }
    }
  }

  private static void settleInSnapshotSet(
      @Nonnull Resolve resolve, @Nonnull VersionProperties compared) {
    final Urn liveUrn = resolve.liveUrn();
    final boolean isSnapshot = VersioningSideEffectSupport.isSnapshot(compared);
    if (resolve.requested == Requested.LATEST) {
      // Only a snapshot counts as latest: a regular version written into the set is not one.
      if (isSnapshot) {
        resolve.settle(compared.getVersion().getVersionTag(), resolve.toCompare);
      } else {
        resolve.settle(VersionSnapshotMarker.HEAD_LABEL, liveUrn);
      }
      return;
    }
    final String label = resolve.item.version();
    final boolean isThisSetsSnapshot =
        isSnapshot
            && resolve.properties.getVersionSet().equals(compared.getVersionSet())
            && label.equals(compared.getVersion().getVersionTag());
    resolve.settle(label, isThisSetsSnapshot ? resolve.toCompare : null);
  }
}
