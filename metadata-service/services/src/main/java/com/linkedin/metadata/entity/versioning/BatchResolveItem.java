package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import javax.annotation.Nonnull;

/**
 * One request of batchResolveVersions: a live URN and a label (HEAD, latest, or a snapshot label).
 */
public record BatchResolveItem(@Nonnull Urn liveUrn, @Nonnull String version) {}
