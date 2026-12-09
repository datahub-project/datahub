package com.linkedin.metadata.entity.versioning.snapshot;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.versioning.BatchResolveItem;
import com.linkedin.metadata.entity.versioning.BatchResolveResult;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRequest;
import com.linkedin.metadata.entity.versioning.VersionSnapshotResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Snapshot versioning: one live entity (HEAD) edited in place, plus read-only, inert snapshots with
 * their own URN, grouped in a version set. Creates go to {@link VersionSnapshotCreator}, resolves
 * to {@link VersionResolver}, and lists and other reads to {@link VersionSnapshotReader}.
 */
public class VersionSnapshotManager {

  private final VersionSnapshotCreator creator;
  private final VersionResolver resolver;
  private final VersionSnapshotReader reader;

  /**
   * @param entityService reads HEAD and writes snapshots
   * @param systemOperationContext system context; may be a lazy proxy, as the context is built
   *     after the versioning service
   * @param snapshotRules the per-type snapshot rules
   * @param limits size and load limits of snapshot creation
   */
  public VersionSnapshotManager(
      @Nonnull EntityService<?> entityService,
      @Nonnull OperationContext systemOperationContext,
      @Nonnull VersionSnapshotRules snapshotRules,
      @Nonnull VersionSnapshotLimits limits) {
    final VersionSnapshotSupport support = new VersionSnapshotSupport(systemOperationContext);
    this.creator = new VersionSnapshotCreator(entityService, snapshotRules, limits, support);
    this.resolver = new VersionResolver(snapshotRules, support);
    this.reader = new VersionSnapshotReader(support);
  }

  /**
   * Creates a snapshot of HEAD.
   *
   * @param userContext the caller's context; the caller has authorized the create
   * @param liveUrn HEAD
   * @param request label, sortId and preconditions
   * @return the new snapshot, or the existing one when a caller-labelled create is retried
   */
  @Nonnull
  public VersionSnapshotResult createVersionSnapshot(
      @Nonnull OperationContext userContext,
      @Nonnull Urn liveUrn,
      @Nonnull VersionSnapshotRequest request) {
    return creator.create(userContext, liveUrn, request);
  }

  /**
   * The entity at a version.
   *
   * @param callerContext the caller's context, so view restrictions apply to label lookups
   * @param liveUrn the entity as callers know it
   * @param version {@code HEAD}, {@code latest} or a label
   * @return the resolved label and URN; a null URN when the version doesn't exist
   */
  @Nonnull
  public ResolvedVersion resolveVersion(
      @Nonnull OperationContext callerContext, @Nonnull Urn liveUrn, @Nonnull String version) {
    return resolver.resolveVersion(callerContext, liveUrn, version);
  }

  /**
   * The entity at a version for each item, reading primary storage in a fixed number of calls
   * rather than per item.
   *
   * @param callerContext the caller's context, so view restrictions apply to label lookups
   * @param items live URNs with {@code HEAD}, {@code latest} or a label
   * @return one result per item, in order; a versioning-rule failure is the item's error
   */
  @Nonnull
  public List<BatchResolveResult> resolveVersions(
      @Nonnull OperationContext callerContext, @Nonnull List<BatchResolveItem> items) {
    return resolver.resolveVersions(callerContext, items);
  }

  /**
   * HEADs of a type with their latest snapshot.
   *
   * @param callerContext the caller's context, so view restrictions apply
   * @param entityType the type to list
   * @param count page size
   * @param scrollId where the previous page ended, or null for the first page
   * @return the page and the scroll id of the next one
   */
  @Nonnull
  public CurrentVersionsPage listCurrentVersions(
      @Nonnull OperationContext callerContext,
      @Nonnull String entityType,
      int count,
      @Nullable String scrollId) {
    return reader.listCurrentVersions(callerContext, entityType, count, scrollId);
  }

  /**
   * The time a snapshot was taken.
   *
   * @param snapshotUrn any URN
   * @return the time, or empty when {@code snapshotUrn} isn't a snapshot
   */
  @Nonnull
  public Optional<Long> asOfTimestamp(@Nonnull Urn snapshotUrn) {
    return reader.asOfTimestamp(snapshotUrn);
  }
}
