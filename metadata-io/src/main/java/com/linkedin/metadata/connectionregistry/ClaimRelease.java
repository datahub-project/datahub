package com.linkedin.metadata.connectionregistry;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** A claim a run released or retired, or could not release, and why when that is known. */
public record ClaimRelease(
    @Nonnull String urn, @Nullable String namespace, @Nullable String reason) {}
