package com.linkedin.metadata.service;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.DeleteCeiling;
import javax.annotation.Nullable;

/**
 * How a {@link DeleteKind#VERSION_SET} delete treats the set's HEAD.
 *
 * @param authorizedHead the HEAD the caller was authorized on, or null when it no longer existed;
 *     no other HEAD may be changed or deleted
 * @param headVersions the versions HEAD had when its delete was requested, which bound it as {@link
 *     HardDeleteRequest#versions()} bound the set's; null when HEAD is only unversioned
 */
public record VersionSetArgs(@Nullable Urn authorizedHead, @Nullable DeleteCeiling headVersions)
    implements KindSpecificArgs {

  public VersionSetArgs {
    if (headVersions != null && authorizedHead == null) {
      throw new IllegalArgumentException("headVersions need the authorizedHead they belong to");
    }
  }
}
