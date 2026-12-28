package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * The snapshot createVersionSnapshot wrote, its label and its version set. {@code alreadyExisted}
 * is true when a caller-supplied label already named this snapshot, e.g. on a retry.
 *
 * @param pins the pin report: each reference to a versionable entity in the copied aspects and
 *     whether it was rewritten to a snapshot (PINNED) or left live. Empty when {@code
 *     alreadyExisted}.
 */
public record VersionSnapshotResult(
    @Nonnull Urn snapshotUrn,
    @Nonnull String label,
    @Nonnull Urn versionSetUrn,
    boolean alreadyExisted,
    @Nonnull List<PinnedReference> pins) {

  public VersionSnapshotResult {
    pins = List.copyOf(pins);
  }
}
