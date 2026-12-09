package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.VERSION_LABEL_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException.Code;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotSupport.Snapshot;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchServiceSearchRetriever;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Reads of version snapshots: resolving an entity at a version, listing HEADs with their latest
 * snapshot, and a snapshot's as-of time. Labels and links come from primary storage; only the
 * candidate lists come from search.
 */
final class VersionSnapshotReader {

  private final VersionSnapshotRules snapshotRules;
  private final VersionSnapshotSupport support;

  /**
   * @param snapshotRules the per-type snapshot rules, for sets that store no naming rule
   * @param support shared reads and naming
   */
  VersionSnapshotReader(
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
   * The entity at a version: HEAD, latest, or a label.
   *
   * @param liveUrn the entity as callers know it (HEAD, or a member of an append-only set)
   * @param version {@code HEAD}, {@code latest} (any case) or a label
   * @return the resolved label and URN; a null URN when the version doesn't exist
   */
  @Nonnull
  ResolvedVersion resolveVersion(@Nonnull Urn liveUrn, @Nonnull String version) {
    final OperationContext primary = support.primary();
    final EntitySpec spec = support.entitySpec(liveUrn);
    final Requested requested = Requested.of(version);
    if (!spec.hasAspect(VERSION_PROPERTIES_ASPECT_NAME)) {
      return resolveUnversioned(primary, liveUrn, requested);
    }
    final Map<String, SystemAspect> aspects =
        support.systemAspects(
            primary, liveUrn, Set.of(spec.getKeyAspectName(), VERSION_PROPERTIES_ASPECT_NAME));
    final SystemAspect key = aspects.get(spec.getKeyAspectName());
    if (key == null) {
      return new ResolvedVersion(liveUrn, null, null);
    }
    if (VersionSnapshotSupport.isSnapshotKey(key)) {
      throw new VersionSnapshotException(Code.NOT_LIVE, liveUrn + " is a version snapshot");
    }
    final SystemAspect vpAspect = aspects.get(VERSION_PROPERTIES_ASPECT_NAME);
    if (vpAspect == null) {
      return resolveUnversioned(primary, liveUrn, requested);
    }
    final VersionProperties vp = new VersionProperties(vpAspect.getRecordTemplate().data());
    // The label pre-filters, so members of append-only sets don't read their set here.
    final VersionSetProperties headSet =
        VersionSnapshotMarker.hasHeadLabel(vp)
            ? support.versionSetProperties(primary, vp.getVersionSet())
            : null;
    return VersionSnapshotMarker.isHead(liveUrn, headSet)
        ? resolveInSnapshotSet(primary, spec, liveUrn, vp, headSet, requested, version)
        : resolveInAppendOnlySet(primary, spec, liveUrn, vp, requested, version);
  }

  /** An entity with no versions: HEAD and latest are the entity itself, when it exists. */
  @Nonnull
  private static ResolvedVersion resolveUnversioned(
      @Nonnull OperationContext primary, @Nonnull Urn liveUrn, @Nonnull Requested requested) {
    final boolean exists =
        Boolean.TRUE.equals(
            primary.getAspectRetriever().entityExists(primary, Set.of(liveUrn)).get(liveUrn));
    final boolean itself = exists && requested != Requested.LABEL;
    return new ResolvedVersion(liveUrn, null, itself ? liveUrn : null);
  }

  /**
   * HEAD of a snapshot set: HEAD is itself, latest is the newest snapshot (HEAD while there is
   * none), and a label names a snapshot whose URN is derived with the set's naming rule.
   */
  @Nonnull
  private ResolvedVersion resolveInSnapshotSet(
      @Nonnull OperationContext primary,
      @Nonnull EntitySpec spec,
      @Nonnull Urn liveUrn,
      @Nonnull VersionProperties headProperties,
      @Nonnull VersionSetProperties set,
      @Nonnull Requested requested,
      @Nonnull String version) {
    return switch (requested) {
      case HEAD -> new ResolvedVersion(liveUrn, VersionSnapshotMarker.HEAD_LABEL, liveUrn);
      case LATEST -> {
        final Snapshot latest =
            VersionSnapshotSupport.snapshotOnly(support.latestMember(primary, liveUrn, set));
        // Only a snapshot counts as latest: a regular version written into the set is not one.
        yield latest == null
            ? new ResolvedVersion(liveUrn, VersionSnapshotMarker.HEAD_LABEL, liveUrn)
            : new ResolvedVersion(
                liveUrn, latest.properties().getVersion().getVersionTag(), latest.urn());
      }
      case LABEL ->
          new ResolvedVersion(
              liveUrn,
              version,
              snapshotLabelled(primary, spec, liveUrn, headProperties, set, version));
    };
  }

  /**
   * The snapshot of HEAD's set labelled {@code label}, or null. The URN is derived with the naming
   * rule stored on the set, never parsed; a set without one (written before it was stored) falls
   * back to the policy.
   */
  @Nullable
  private Urn snapshotLabelled(
      @Nonnull OperationContext primary,
      @Nonnull EntitySpec spec,
      @Nonnull Urn liveUrn,
      @Nonnull VersionProperties headProperties,
      @Nonnull VersionSetProperties set,
      @Nonnull String label) {
    if (!VersionSnapshotSupport.LABEL_PATTERN.matcher(label).matches()) {
      return null;
    }
    final Urn versionSetUrn = headProperties.getVersionSet();
    final Optional<String> urnKeyField =
        set.hasUrnKeyField()
            ? Optional.of(set.getUrnKeyField())
            : snapshotRules.rule(spec.getName()).map(SnapshotRule::urnKeyField);
    if (urnKeyField.isEmpty()) {
      return null;
    }
    final Urn candidate =
        VersionSnapshotSupport.snapshotUrnFor(liveUrn, spec, urnKeyField.get(), label);
    final VersionProperties vp = support.versionProperties(primary, candidate);
    final boolean isThisSetsSnapshot =
        VersioningSideEffectSupport.isSnapshot(vp)
            && versionSetUrn.equals(vp.getVersionSet())
            && label.equals(vp.getVersion().getVersionTag());
    return isThisSetsSnapshot ? candidate : null;
  }

  /**
   * A member of an append-only set (no HEAD): HEAD doesn't exist, latest comes from the set, and a
   * label is looked up through search.
   */
  @Nonnull
  private ResolvedVersion resolveInAppendOnlySet(
      @Nonnull OperationContext primary,
      @Nonnull EntitySpec spec,
      @Nonnull Urn liveUrn,
      @Nonnull VersionProperties memberProperties,
      @Nonnull Requested requested,
      @Nonnull String version) {
    return switch (requested) {
      case HEAD -> new ResolvedVersion(liveUrn, VersionSnapshotMarker.HEAD_LABEL, null);
      case LATEST -> {
        final VersionSetProperties set =
            support.versionSetProperties(primary, memberProperties.getVersionSet());
        if (set == null) {
          yield new ResolvedVersion(liveUrn, null, null);
        }
        final VersionProperties latest = support.versionProperties(primary, set.getLatest());
        yield new ResolvedVersion(
            liveUrn, latest == null ? null : latest.getVersion().getVersionTag(), set.getLatest());
      }
      case LABEL ->
          new ResolvedVersion(
              liveUrn, version, searchLabel(spec, memberProperties.getVersionSet(), version));
    };
  }

  /** Label lookup in an append-only set; goes through search, so it lags the index. */
  @Nullable
  private Urn searchLabel(
      @Nonnull EntitySpec spec, @Nonnull Urn versionSetUrn, @Nonnull String label) {
    final ScrollResult result =
        support
            .system()
            .getRetrieverContext()
            .getSearchRetriever()
            .scroll(
                List.of(spec.getName()),
                QueryUtils.newConjunctiveFilter(
                    CriterionUtils.buildCriterion(
                        VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSetUrn.toString()),
                    CriterionUtils.buildCriterion(
                        VERSION_LABEL_FIELD_NAME, Condition.EQUAL, label)),
                null,
                1,
                List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
                SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS);
    return result.getEntities().isEmpty() ? null : result.getEntities().get(0).getEntity();
  }

  /**
   * Pages through HEADs of a type, with their latest snapshot. The scan runs with the caller's
   * context, so view restrictions apply.
   *
   * @param callerContext the caller's context
   * @param entityType the type to list
   * @param count page size, clamped to 1..{@link
   *     EntityVersioningService#MAX_LIST_CURRENT_VERSIONS_COUNT}
   * @param scrollId where the previous page ended, or null for the first page
   * @return the page and the scroll id of the next one
   */
  @Nonnull
  CurrentVersionsPage listCurrentVersions(
      @Nonnull OperationContext callerContext,
      @Nonnull String entityType,
      int count,
      @Nullable String scrollId) {
    final int pageSize =
        Math.max(1, Math.min(count, EntityVersioningService.MAX_LIST_CURRENT_VERSIONS_COUNT));
    final Filter filter =
        QueryUtils.newConjunctiveFilter(
            CriterionUtils.buildCriterion(
                VERSION_LABEL_FIELD_NAME, Condition.EQUAL, VersionSnapshotMarker.HEAD_LABEL));
    final List<SortCriterion> sort =
        List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING));
    final SearchRetriever retriever = support.system().getRetrieverContext().getSearchRetriever();
    final SearchFlags flags = SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS;
    // Only the search service applies the caller's view restrictions; the retriever's own scroll
    // runs as the system and would list HEADs the caller can't view.
    if (!(retriever instanceof SearchServiceSearchRetriever searchRetriever)) {
      throw new IllegalStateException(
          "listCurrentVersions needs a search service to apply the caller's view restrictions");
    }
    final ScrollResult result =
        searchRetriever
            .getSearchService()
            .scrollAcrossEntities(
                callerContext.withSkipTemplateExecution(true).withSearchFlags(f -> flags),
                List.of(entityType),
                "*",
                filter,
                sort,
                scrollId,
                null,
                pageSize);
    final List<Urn> hits = result.getEntities().stream().map(SearchEntity::getEntity).toList();
    return new CurrentVersionsPage(currentVersions(support.primary(), hits), result.getScrollId());
  }

  /**
   * Each of {@code hits} that is HEAD, with its set's latest snapshot (HEAD itself when there is
   * none), in order. HEAD is re-checked from primary storage, since the index can lag.
   */
  @Nonnull
  private static List<ResolvedVersion> currentVersions(
      @Nonnull OperationContext primary, @Nonnull List<Urn> hits) {
    if (hits.isEmpty()) {
      return List.of();
    }
    final AspectRetriever retriever = primary.getAspectRetriever();
    final Map<Urn, VersionProperties> heads = new HashMap<>();
    readAspects(retriever, primary, hits, VERSION_PROPERTIES_ASPECT_NAME, VersionProperties::new)
        .forEach(
            (urn, vp) -> {
              if (VersionSnapshotMarker.hasHeadLabel(vp)) {
                heads.put(urn, vp);
              }
            });
    final Map<Urn, VersionSetProperties> sets =
        readAspects(
            retriever,
            primary,
            heads.values().stream().map(VersionProperties::getVersionSet).toList(),
            VERSION_SET_PROPERTIES_ASPECT_NAME,
            VersionSetProperties::new);
    // The label only pre-filters: a HEAD label in a set without snapshots is an ordinary version.
    heads
        .entrySet()
        .removeIf(
            e -> !VersionSnapshotMarker.isHead(e.getKey(), sets.get(e.getValue().getVersionSet())));
    final Map<Urn, Urn> latestOf = new HashMap<>();
    heads.forEach(
        (head, vp) -> {
          final VersionSetProperties set = sets.get(vp.getVersionSet());
          if (set != null && set.hasLatest() && !head.equals(set.getLatest())) {
            latestOf.put(head, set.getLatest());
          }
        });
    final Map<Urn, VersionProperties> latestProperties =
        readAspects(
            retriever,
            primary,
            latestOf.values(),
            VERSION_PROPERTIES_ASPECT_NAME,
            VersionProperties::new);

    final List<ResolvedVersion> rows = new ArrayList<>();
    for (Urn hit : hits) {
      if (!heads.containsKey(hit)) {
        continue;
      }
      final Urn latest = latestOf.get(hit);
      final VersionProperties candidate = latest == null ? null : latestProperties.get(latest);
      // Same rule as resolving "latest": only a snapshot counts, otherwise HEAD is current.
      final VersionProperties latestVp =
          candidate != null && VersioningSideEffectSupport.isSnapshot(candidate) ? candidate : null;
      rows.add(
          latestVp == null
              ? new ResolvedVersion(hit, VersionSnapshotMarker.HEAD_LABEL, hit)
              : new ResolvedVersion(hit, latestVp.getVersion().getVersionTag(), latest));
    }
    return rows;
  }

  @Nonnull
  private static <T> Map<Urn, T> readAspects(
      @Nonnull AspectRetriever retriever,
      @Nonnull OperationContext primary,
      @Nonnull Collection<Urn> urns,
      @Nonnull String aspectName,
      @Nonnull Function<DataMap, T> wrap) {
    if (urns.isEmpty()) {
      return Map.of();
    }
    final Map<Urn, T> result = new HashMap<>();
    retriever
        .getLatestAspectObjects(primary, new HashSet<>(urns), Set.of(aspectName))
        .forEach(
            (urn, aspects) -> {
              final Aspect aspect = aspects.get(aspectName);
              if (aspect != null) {
                result.put(urn, wrap.apply(aspect.data()));
              }
            });
    return result;
  }

  /**
   * The time a snapshot was taken ("as of"): profiles and other timeseries of HEAD at or before it
   * are what the snapshot saw.
   *
   * @param snapshotUrn any URN
   * @return the time, or empty when {@code snapshotUrn} isn't a snapshot
   */
  @Nonnull
  Optional<Long> asOfTimestamp(@Nonnull Urn snapshotUrn) {
    final VersionProperties vp = support.versionProperties(support.primary(), snapshotUrn);
    if (!VersioningSideEffectSupport.isSnapshot(vp) || !vp.hasMetadataCreatedTimestamp()) {
      return Optional.empty();
    }
    return Optional.of(vp.getMetadataCreatedTimestamp().getTime());
  }
}
