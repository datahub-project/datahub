package com.linkedin.metadata.entity.versioning;

import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** A page of versioned live entities with their latest version, from listCurrentVersions. */
public record CurrentVersionsPage(
    @Nonnull List<ResolvedVersion> results, @Nullable String nextScrollId) {

  public CurrentVersionsPage {
    results = List.copyOf(results);
  }
}
