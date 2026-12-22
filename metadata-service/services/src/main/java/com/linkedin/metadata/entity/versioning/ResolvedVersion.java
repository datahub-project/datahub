package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * One live entity resolved to a version. {@code label} is null for an unversioned entity; {@code
 * entityUrn} is null when the requested label doesn't exist.
 */
public record ResolvedVersion(
    @Nonnull Urn liveUrn, @Nullable String label, @Nullable Urn entityUrn) {}
