package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.RollbackResult;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

public interface EntityVersioningService {

  /**
   * Generates a new set of VersionProperties for the latest version and links it to the specified
   * version set. If the specified version set does not yet exist, will create it. Order of
   * operations here is important: 1. Create initial Version Set if necessary, do not generate
   * Version Set Properties 2. Create Version Properties for specified entity. 3. Generate version
   * properties with the properly set latest version Will eventually want to add in the scheme here
   * as a parameter
   *
   * @return ingestResult -> the results of the ingested linked version
   */
  List<IngestResult> linkLatestVersion(
      OperationContext opContext,
      Urn versionSet,
      Urn newLatestVersion,
      VersionPropertiesInput inputProperties);

  /**
   * Unlinks the latest version from a version set. Will attempt to set up the previous version as
   * the new latest. This fully removes the version properties and unversions the specified entity.
   *
   * @param opContext operational context containing various information about the current execution
   * @param currentLatest the currently linked latest versioned entity urn
   * @return the deletion result
   */
  List<RollbackResult> unlinkVersion(OperationContext opContext, Urn versionSet, Urn currentLatest);

  /** Largest number of items batchResolveVersions accepts in one call. */
  int MAX_BATCH_RESOLVE_ITEMS = 1000;

  /** Largest page listCurrentVersions returns; a larger {@code count} is clamped to this. */
  int MAX_LIST_CURRENT_VERSIONS_COUNT = 1000;

  /**
   * Copies the live entity into a new read-only, inert snapshot with its own URN and label, in one
   * synchronous batch (one transaction). On the first snapshot it also creates the version set and
   * labels the live entity HEAD. The caller must already be authorized to edit {@code liveUrn} (and
   * the version set, authorized as HEAD). Success means every row landed; a non-retryable failure
   * means none did; see {@link VersionSnapshotException#isRetryable()}.
   *
   * <p>The copies are point-in-time per aspect, not across aspects: HEAD is read aspect by aspect
   * while it may still be edited, so two aspects of one snapshot can reflect slightly different
   * moments. {@code ifUnmodifiedSince} on the request is the opt-in guard that fails the create
   * when any copied aspect changed after the given time.
   *
   * <p>A large snapshot is one long transaction. A client that times out may not know the outcome:
   * the commit can still go through. Retry with the same caller label, or check with {@link
   * #resolveVersion} before creating again with a server label.
   *
   * @return the snapshot, its label and set, whether it already existed (caller-supplied label
   *     retried) and the pin report of rewritten references
   * @throws VersionSnapshotException when a versioning rule is broken
   */
  @Nonnull
  VersionSnapshotResult createVersionSnapshot(
      @Nonnull OperationContext opContext,
      @Nonnull Urn liveUrn,
      @Nonnull VersionSnapshotRequest request);

  /**
   * Resolves a live URN and a label (HEAD, latest or any snapshot label) to an entity, reading
   * primary storage only. Returns a result with a null {@code entityUrn} when the label doesn't
   * exist. For an unversioned entity, HEAD and latest return the entity itself.
   *
   * <p>The answer is an identifier, not the entity: HEAD, the set and its latest are read as the
   * system, and only a label lookup in an append-only set searches as the caller. An API that
   * returns the answer must check that the caller may read the resolved entity.
   *
   * @throws VersionSnapshotException for a malformed request (e.g. NOT_SNAPSHOTTABLE type)
   */
  @Nonnull
  ResolvedVersion resolveVersion(
      @Nonnull OperationContext opContext, @Nonnull Urn liveUrn, @Nonnull String version);

  /**
   * Resolves many (urn, label) pairs. Never throws for a bad item: each result carries either the
   * resolved version or an error code and message, in request order. As with {@link
   * #resolveVersion}, an API that returns the answers must check the caller may read each one.
   *
   * @throws IllegalArgumentException when more than {@link #MAX_BATCH_RESOLVE_ITEMS} items are sent
   */
  @Nonnull
  List<BatchResolveResult> batchResolveVersions(
      @Nonnull OperationContext opContext, @Nonnull List<BatchResolveItem> items);

  /**
   * Pages through live entities of a type that are HEAD of a version set, with their latest
   * snapshot. The scan runs with the caller's view permissions. {@code count} is clamped to 1..
   * {@link #MAX_LIST_CURRENT_VERSIONS_COUNT}.
   */
  @Nonnull
  CurrentVersionsPage listCurrentVersions(
      @Nonnull OperationContext opContext,
      @Nonnull String entityType,
      int count,
      @Nullable String scrollId);

  /**
   * Deletes a version set, its snapshots and the assertion snapshots taken of them, with the
   * snapshots' column copies when {@code hardDelete.delete-columns-enabled} is on. HEAD becomes an
   * ordinary unversioned entity, or is deleted too when {@code deleteHead}. The caller must be
   * authorized to delete the set and its HEAD, whether or not HEAD is deleted. Safe to call again
   * after a failure part-way. Works whatever the version snapshot flags say: a set with a HEAD
   * can't be deleted any other way.
   *
   * <p>A deployment may run it later in another process; the result then says {@code queued}.
   *
   * @param authorizedHead the HEAD the caller was authorized to delete, or null when the set had
   *     none that still existed. No other HEAD is changed or deleted.
   * @throws VersionSnapshotException NOT_FOUND when the set does not exist, NOT_SNAPSHOT_SET when
   *     it has no HEAD, HEAD_MODIFIED (retryable) when its HEAD is not {@code authorizedHead} or
   *     snapshots keep being added to it
   */
  @Nonnull
  VersionSetDeleteResult deleteVersionSet(
      @Nonnull OperationContext opContext,
      @Nonnull Urn versionSetUrn,
      boolean deleteHead,
      @Nullable Urn authorizedHead);

  /**
   * The time a snapshot was taken, for "as of" reads of HEAD's timeseries (profiles): read at or
   * before this instant. Empty when {@code snapshotUrn} isn't a snapshot, or when snapshots are
   * disabled.
   */
  @Nonnull
  Optional<Long> snapshotAsOfTimestamp(@Nonnull Urn snapshotUrn);

  /**
   * True when {@code urn} is a version snapshot or a snapshot's column copy (marker on its key).
   */
  boolean isSnapshot(@Nonnull OperationContext opContext, @Nonnull Urn urn);
}
