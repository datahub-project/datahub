package com.linkedin.metadata.entity.versioning;

import com.linkedin.common.urn.Urn;
import javax.annotation.Nonnull;

/**
 * One entry of the pin report returned by createVersionSnapshot: a URN reference found in a copied
 * aspect and what the copy did with it.
 *
 * @param aspect the aspect (on the snapshot or one of its column copies) holding the reference
 * @param from the reference as it was on HEAD
 * @param to the reference as written on the snapshot (the latest snapshot when PINNED or STALE;
 *     equal to {@code from} when LIVE)
 * @param status what happened to it
 */
public record PinnedReference(
    @Nonnull String aspect, @Nonnull Urn from, @Nonnull Urn to, @Nonnull Status status) {

  public enum Status {
    /** The target was HEAD of a version set and was rewritten to that set's latest snapshot. */
    PINNED,
    /**
     * Rewritten like PINNED, but the pinned snapshot is older than its HEAD's last change, so the
     * snapshot refers to content that has since moved on in HEAD.
     */
    STALE,
    /**
     * Left pointing at a live entity: the target is not in a version set, or is HEAD of a set with
     * no snapshot yet. It may later change or dangle.
     */
    LIVE
  }
}
