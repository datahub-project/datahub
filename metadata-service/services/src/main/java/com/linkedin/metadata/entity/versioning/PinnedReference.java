package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import javax.annotation.Nonnull;

/**
 * One entry of the pin report returned by createVersionSnapshot: a reference, found in a copied
 * aspect, to an entity whose type can be versioned, and what the copy did with it. References to
 * types that can't be versioned (users, tags, platforms) are not reported, since pinning never
 * changes them; neither are references to the snapshotted entity itself.
 *
 * @param aspect the aspect (on the snapshot or one of its column copies) holding the reference
 * @param from the reference as it was on HEAD
 * @param to the reference as written on the snapshot (the latest snapshot when PINNED; equal to
 *     {@code from} when LIVE)
 * @param status what happened to it
 */
public record PinnedReference(
    @Nonnull String aspect, @Nonnull Urn from, @Nonnull Urn to, @Nonnull Status status) {

  public enum Status {
    /** The target was HEAD of a version set and was rewritten to that set's latest snapshot. */
    PINNED,
    /**
     * Left pointing at a live entity: the target is not in a version set, is HEAD of a set with no
     * snapshot yet, or is a column the pinned snapshot has no copy of. It may later change or
     * dangle.
     */
    LIVE
  }
}
