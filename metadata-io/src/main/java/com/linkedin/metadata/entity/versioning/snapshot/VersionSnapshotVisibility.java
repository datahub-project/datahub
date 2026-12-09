package com.linkedin.metadata.entity.versioning.snapshot;

import static com.datahub.authorization.AuthUtil.isViewRestrictedEntityType;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Who may see a (live URN, version) pair in resolve, batch resolve and list. Both the GraphQL and
 * the REST API use these rules, so a caller learns nothing from a denied item that it would not
 * learn from one that does not exist.
 */
public final class VersionSnapshotVisibility {

  private VersionSnapshotVisibility() {}

  /** View authorization applies only when it is on and the entity type is restricted. */
  public static boolean canView(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    final var config = opContext.getOperationContextConfig().getViewAuthorizationConfiguration();
    if (config.isEnabled()
        && !opContext.isSystemAuth()
        && isViewRestrictedEntityType(config, urn.getEntityType())) {
      return EntityAuthorizationUtils.canViewEntity(opContext, urn);
    }
    return true;
  }

  /** The caller may see the live entity and, when there is one, the version it resolved to. */
  public static boolean canSee(
      @Nonnull OperationContext opContext, @Nonnull Urn liveUrn, @Nullable Urn target) {
    return canView(opContext, liveUrn)
        && (target == null || target.equals(liveUrn) || canView(opContext, target));
  }

  /** What the service reports for a live URN that does not exist: no label and no entity. */
  @Nonnull
  public static ResolvedVersion absent(@Nonnull Urn liveUrn) {
    return new ResolvedVersion(liveUrn, null, null);
  }

  /**
   * The answer for a version the caller may not see, chosen to match what a caller would get if
   * that version had never been created. A label is echoed with no entity (a label that does not
   * exist). For {@code latest}: when the hidden version is a snapshot of {@code liveUrn}, HEAD
   * itself (a snapshot set with no snapshot yet); otherwise, in an append-only set, no latest at
   * all, since answering with {@code liveUrn} would name the wrong entity.
   *
   * @param opContext reads the hidden version's snapshot marker
   * @param liveUrn the URN the caller asked about
   * @param requestedVersion the version the caller asked for
   * @param hiddenVersion the entity the version resolved to, which the caller may not see
   */
  @Nonnull
  public static ResolvedVersion hiddenVersion(
      @Nonnull OperationContext opContext,
      @Nonnull Urn liveUrn,
      @Nonnull String requestedVersion,
      @Nonnull Urn hiddenVersion) {
    if (!VersionSnapshotMarker.isReservedLabel(requestedVersion)) {
      return new ResolvedVersion(liveUrn, requestedVersion, null);
    }
    final boolean isSnapshotOfLiveUrn =
        VersionSnapshotMarkers.headOf(opContext, hiddenVersion).map(liveUrn::equals).orElse(false);
    return isSnapshotOfLiveUrn
        ? new ResolvedVersion(liveUrn, VersionSnapshotMarker.HEAD_LABEL, liveUrn)
        : absent(liveUrn);
  }

  /**
   * The resolution itself when the caller may see it; otherwise what a missing live URN, or a
   * missing version of a visible one, would have returned.
   */
  @Nonnull
  public static ResolvedVersion visibleOrAbsent(
      @Nonnull OperationContext opContext,
      @Nonnull ResolvedVersion resolved,
      @Nonnull String requestedVersion) {
    if (!canView(opContext, resolved.liveUrn())) {
      return absent(resolved.liveUrn());
    }
    return canSee(opContext, resolved.liveUrn(), resolved.entityUrn())
        ? resolved
        : hiddenVersion(opContext, resolved.liveUrn(), requestedVersion, resolved.entityUrn());
  }
}
