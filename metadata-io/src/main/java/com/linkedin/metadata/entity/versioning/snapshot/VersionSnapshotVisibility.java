package com.linkedin.metadata.entity.versioning.snapshot;

import static com.datahub.authorization.AuthUtil.isViewRestrictedEntityType;

import com.linkedin.common.urn.Urn;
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

  /** The resolution itself when the caller may see it, otherwise the same as a missing URN. */
  @Nonnull
  public static ResolvedVersion visibleOrAbsent(
      @Nonnull OperationContext opContext, @Nonnull ResolvedVersion resolved) {
    return canSee(opContext, resolved.liveUrn(), resolved.entityUrn())
        ? resolved
        : absent(resolved.liveUrn());
  }
}
