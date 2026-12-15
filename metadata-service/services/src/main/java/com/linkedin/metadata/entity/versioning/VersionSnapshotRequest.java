package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import javax.annotation.Nullable;
import lombok.Builder;

/**
 * Optional inputs of createVersionSnapshot.
 *
 * @param label caller-supplied label, or null for a server-assigned integer label
 * @param sortId caller-supplied sortId, required with {@code label}
 * @param expectedLatest optional: the set's latest label the caller based this call on ({@code
 *     HEAD} before the first snapshot); fails with STALE_LATEST if latest has moved.
 *     Server-assigned labels are not idempotent, so a retry of a create that succeeded without the
 *     caller seeing it makes a second snapshot unless the retry passes expectedLatest (it then gets
 *     STALE_LATEST and can reconcile by reading latest). Caller-supplied labels are the idempotency
 *     key instead. It is checked before HEAD is copied, not in the write itself: if another create
 *     commits in between, this one still fails when its sortId no longer sorts above the new
 *     latest, but with a higher sortId it becomes latest although expectedLatest is now stale.
 * @param ifUnmodifiedSince epoch ms; fails with HEAD_MODIFIED if any copied aspect of HEAD or its
 *     columns was written after it. Pass the created time of your own last write (server time).
 *     Best effort: a write is stamped when it starts, so one in flight at this time can slip in. It
 *     guards against snapshotting an unexpected HEAD, not against a duplicate on retry: HEAD is
 *     unchanged when a successful create is retried.
 * @param authorizedVersionSet the version set HEAD was in when the API authorized the create; fails
 *     with HEAD_MODIFIED if HEAD's set is no longer that one, so the create never extends a set the
 *     caller was not checked against. Null skips the check (internal callers).
 */
@Builder
public record VersionSnapshotRequest(
    @Nullable String label,
    @Nullable String sortId,
    @Nullable String expectedLatest,
    @Nullable Long ifUnmodifiedSince,
    @Nullable AuthorizedVersionSet authorizedVersionSet) {

  /**
   * The version set a create was authorized against.
   *
   * @param urn the set, or null when HEAD had none yet (the create starts it)
   */
  public record AuthorizedVersionSet(@Nullable Urn urn) {}
}
