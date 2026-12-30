package com.linkedin.metadata.entity.versioning;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The outcome of one {@link BatchResolveItem}: exactly one of {@code resolved} or {@code errorCode}
 * is set. A bad item (unknown entity type, not snapshottable, malformed label) fails only itself;
 * it never fails the batch.
 *
 * @param item the request this answers (results are returned in request order)
 * @param resolved the resolved version; its {@code entityUrn} is null when the label doesn't exist
 * @param errorCode why the item failed
 * @param errorMessage human-readable detail for {@code errorCode}
 */
public record BatchResolveResult(
    @Nonnull BatchResolveItem item,
    @Nullable ResolvedVersion resolved,
    @Nullable VersionSnapshotException.Code errorCode,
    @Nullable String errorMessage) {

  public BatchResolveResult {
    if ((resolved == null) == (errorCode == null)) {
      throw new IllegalArgumentException("Exactly one of resolved or errorCode must be set");
    }
    if (errorCode != null && errorMessage == null) {
      throw new IllegalArgumentException("An error result needs an errorMessage");
    }
  }

  public static BatchResolveResult ok(
      @Nonnull BatchResolveItem item, @Nonnull ResolvedVersion resolved) {
    return new BatchResolveResult(item, resolved, null, null);
  }

  public static BatchResolveResult error(
      @Nonnull BatchResolveItem item,
      @Nonnull VersionSnapshotException.Code code,
      @Nonnull String message) {
    return new BatchResolveResult(item, null, code, message);
  }
}
