package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.VERSION_LABEL_FIELD_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Reads of version snapshots other than resolves ({@link VersionResolver}): listing HEADs with
 * their latest snapshot, and a snapshot's as-of time. Labels and links come from primary storage;
 * only the candidate lists come from search.
 */
final class VersionSnapshotReader {

  private final VersionSnapshotSupport support;

  /**
   * @param support shared reads
   */
  VersionSnapshotReader(@Nonnull VersionSnapshotSupport support) {
    this.support = support;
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
    final Map<Urn, VersionProperties> heads = new HashMap<>();
    VersionSnapshotSupport.readAspects(
            primary, hits, VERSION_PROPERTIES_ASPECT_NAME, VersionProperties::new)
        .forEach(
            (urn, vp) -> {
              if (VersionSnapshotMarker.hasHeadLabel(vp)) {
                heads.put(urn, vp);
              }
            });
    final Map<Urn, VersionSetProperties> sets =
        VersionSnapshotSupport.readAspects(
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
        VersionSnapshotSupport.readAspects(
            primary, latestOf.values(), VERSION_PROPERTIES_ASPECT_NAME, VersionProperties::new);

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
