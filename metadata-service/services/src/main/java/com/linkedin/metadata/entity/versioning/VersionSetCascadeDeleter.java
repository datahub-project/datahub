package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;

/**
 * Deletes a version set together with its snapshots, the assertion snapshots taken of them, and
 * their column copies when {@code hardDelete.delete-columns-enabled} is on. Implemented in
 * metadata-io; {@code EntityVersioningService.deleteVersionSet} delegates here.
 *
 * <p>Contract: the snapshots are removed first; then HEAD's {@code versionProperties} is stripped,
 * so HEAD becomes an ordinary entity again; the set goes last, and only if no snapshot was added to
 * it meanwhile. Safe to re-run after a crash part-way (a second call finishes the job). Deletes run
 * as the caller, so the change log names them, except those of assertion snapshots, which run as
 * the system. Authorization is the caller's job. Throws {@link VersionSnapshotException} NOT_FOUND
 * when the set does not exist, NOT_SNAPSHOT_SET when it has no HEAD, and HEAD_MODIFIED (retryable)
 * when the set keeps changing.
 *
 * <p>With a hard delete dispatcher the checks run first, then the cascade is offered to it; when it
 * is queued, nothing is deleted here and the result says {@code queued}.
 */
public interface VersionSetCascadeDeleter {

  @Nonnull
  VersionSetDeleteResult delete(@Nonnull OperationContext opContext, @Nonnull Urn versionSetUrn);
}
