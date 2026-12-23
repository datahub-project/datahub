package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;

import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.exception.OperationContextException;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The named-writer exemption from snapshot immutability.
 *
 * <p>Non-system writes to a version snapshot (or column copy) are rejected by the write validator.
 * A small set of server components must still write snapshot rows: the snapshot create service, the
 * versioning side effects it triggers, the version-set cascade delete. Each such component calls
 * {@link #markExempt(OperationContext, String)}, which returns a context whose {@code
 * ValidationContext} carries the writer name, and passes that context to the entity service calls.
 * It reaches validators (they receive the same context as their {@code OperationFingerprint}) for
 * the whole batch, including side-effect writes generated inside it. Validators ask {@link
 * #isExempt(OperationFingerprint)}.
 *
 * <p>The exemption lifts the snapshot immutability and server-field rules only. It is not an
 * authorization grant: the caller authorizes the request before it marks the context, and the rule
 * that markers may only be set by system actors still applies.
 *
 * <p>Only server code may call these; there is no request path that sets the flag.
 */
public final class VersionSnapshotWriters {

  /** The writer name of the snapshot create service. */
  public static final String CREATE_SNAPSHOT_WRITER = "createVersionSnapshot";

  /**
   * The writer name of the version set cascade delete: the only writer that may delete a set with a
   * HEAD.
   */
  public static final String DELETE_VERSION_SET_WRITER = "deleteVersionSet";

  /** The writer name of the delete of a snapshot's column copies, which follows the snapshot's. */
  public static final String DELETE_SNAPSHOT_COLUMNS_WRITER = "deleteSnapshotColumns";

  private VersionSnapshotWriters() {}

  /**
   * Returns {@code ctx} carrying the exemption for {@code writerName}; {@code ctx} is unchanged.
   */
  @Nonnull
  public static OperationContext markExempt(
      @Nonnull OperationContext ctx, @Nonnull String writerName) {
    try {
      return ctx.toBuilder()
          .validationContext(
              ctx.getValidationContext().toBuilder().snapshotWriterExemption(writerName).build())
          .build(ctx.getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new IllegalStateException(e);
    }
  }

  /** True when the current operation was marked exempt with {@link #markExempt}. */
  public static boolean isExempt(@Nullable OperationFingerprint ctx) {
    return exemptWriter(ctx) != null;
  }

  /** The exempt writer's name, or null when the operation is not exempt. */
  @Nullable
  public static String exemptWriter(@Nullable OperationFingerprint ctx) {
    if (ctx instanceof OperationContext opContext) {
      return opContext.getValidationContext().getSnapshotWriterExemption();
    }
    return null;
  }

  /**
   * True for a system-update (model migration) rewrite of a snapshot row: the operation is the
   * system actor, the item's system metadata carries {@code appSource=systemUpdate}, and the
   * snapshot's stored KEY row is marked. The write validator admits such a write; the marker
   * mutator then copies the key row's marker onto the row. Note this takes the context as well as
   * the item (system actor is a property of the operation, not of the item).
   *
   * @param keyRowSystemMetadata system metadata of the stored key row of the item's URN, or null
   */
  public static boolean isSystemUpdateWriteToSnapshot(
      @Nonnull OperationFingerprint ctx,
      @Nonnull BatchItem item,
      @Nullable SystemMetadata keyRowSystemMetadata) {
    return VersionSnapshotMarker.hasMarker(keyRowSystemMetadata) && isSystemUpdate(ctx, item);
  }

  /**
   * True for a system-update rewrite (an upgrade step or restore replaying stored rows): the
   * operation is the system actor and the item's system metadata carries {@code
   * appSource=systemUpdate}. Such a write puts server-managed fields back as they were stored.
   */
  public static boolean isSystemUpdate(
      @Nullable OperationFingerprint ctx, @Nonnull BatchItem item) {
    if (ctx == null || !ctx.isSystemAuth()) {
      return false;
    }
    final SystemMetadata sm = item.getSystemMetadata();
    return sm != null
        && sm.hasProperties()
        && SYSTEM_UPDATE_SOURCE.equals(sm.getProperties().get(APP_SOURCE));
  }

  /**
   * True when this delete may unlink a snapshot set: remove HEAD's versionProperties or the set's
   * versionSetProperties on their own. Only an exempt writer (the snapshot service, the version-set
   * delete) or a system-update rewrite may. Ingestion rollback and remediation deletes may not, as
   * either would leave a key-only set with orphaned snapshots; such a set is deleted as a whole.
   */
  public static boolean mayUnlinkSnapshotSet(
      @Nullable OperationFingerprint ctx, @Nonnull BatchItem item) {
    return isExempt(ctx) || isSystemUpdate(ctx, item);
  }
}
