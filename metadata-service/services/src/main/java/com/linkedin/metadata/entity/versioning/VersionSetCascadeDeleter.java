package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;

/**
 * Deletes a version set together with its snapshots and their column copies. Implemented in
 * metadata-io; {@code EntityVersioningService.deleteVersionSet} authorizes the caller and delegates
 * here, so a direct delete of a versionSet entity and the service call share one implementation.
 *
 * <p>Contract: members (snapshots, with their column copies) are removed before the set; then
 * HEAD's {@code versionProperties} is stripped so HEAD becomes an ordinary entity again, unless
 * {@code deleteHead}, in which case HEAD is deleted last. Safe to re-run after a crash part-way (a
 * second call finishes the job). Runs as the system actor with the caller's audit identity.
 * Authorization is the caller's job.
 */
public interface VersionSetCascadeDeleter {

  @Nonnull
  VersionSetDeleteResult delete(
      @Nonnull OperationContext opContext, @Nonnull Urn versionSetUrn, boolean deleteHead);
}
