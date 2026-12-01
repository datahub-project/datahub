package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;

import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.exception.OperationContextException;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The named-writer exemption from snapshot immutability.
 *
 * <p>Non-system writes to a version snapshot (or column copy) are rejected by the write validator.
 * A small set of server components must still write snapshot rows: the snapshot create service, the
 * versioning side effects it triggers, the version-set cascade delete. Each such component declares
 * itself with one of two equivalent mechanisms, and the validator asks {@link
 * #isExempt(OperationFingerprint)}:
 *
 * <ul>
 *   <li>{@link #markExempt(OperationContext, String)}: returns a context whose {@code
 *       ValidationContext} carries the writer name. Pass that context to the entity service calls.
 *       It reaches validators (they receive the same context as their {@code OperationFingerprint})
 *       for the whole batch, including side-effect writes generated inside it.
 *   <li>{@link #runExempt(String, Supplier)}: sets a thread-local for the duration of the call, for
 *       code paths that cannot thread a context through (e.g. a side effect writing through a
 *       shared retriever). Validation runs synchronously on the calling thread, so every write made
 *       in the supplier is covered. It does not follow work handed to another thread.
 * </ul>
 *
 * <p>How a validator checks: {@code if (VersionSnapshotWriters.isExempt(operationContext)) { skip
 * the immutability rule }} where {@code operationContext} is the {@code OperationFingerprint}
 * argument of {@code validateProposedAspects} / {@code validatePreCommitAspects}. The exemption
 * lifts the "snapshot is read-only" rule only; the rule that markers may only be set by system
 * actors still applies, so exempt writers must also run as the system actor.
 *
 * <p>Only server code may call these; there is no request path that sets the flag.
 */
public final class VersionSnapshotWriters {

  private static final ThreadLocal<String> SCOPED_WRITER = new ThreadLocal<>();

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

  /** Runs {@code action} with the thread-scoped exemption for {@code writerName}. */
  public static <T> T runExempt(@Nonnull String writerName, @Nonnull Supplier<T> action) {
    final String previous = SCOPED_WRITER.get();
    SCOPED_WRITER.set(writerName);
    try {
      return action.get();
    } finally {
      if (previous == null) {
        SCOPED_WRITER.remove();
      } else {
        SCOPED_WRITER.set(previous);
      }
    }
  }

  /** True when the current operation was marked exempt by either mechanism. */
  public static boolean isExempt(@Nullable OperationFingerprint ctx) {
    return exemptWriter(ctx) != null;
  }

  /** The exempt writer's name, or null when the operation is not exempt. */
  @Nullable
  public static String exemptWriter(@Nullable OperationFingerprint ctx) {
    if (SCOPED_WRITER.get() != null) {
      return SCOPED_WRITER.get();
    }
    if (ctx instanceof OperationContext opContext) {
      return opContext.getValidationContext().getSnapshotWriterExemption();
    }
    return null;
  }

  /**
   * True for a system-update (model migration) rewrite of a snapshot row: the operation is the
   * system actor, the item's system metadata carries {@code appSource=systemUpdate}, and the
   * snapshot's stored KEY row is marked. Used in two places: the write validator admits such a
   * write, and the marker mutator copies the key row's marker onto the row (see {@link
   * VersionSnapshotMarker#copyFrom}). Note this takes the context as well as the item (system actor
   * is a property of the operation, not of the item).
   *
   * @param keyRowSystemMetadata system metadata of the stored key row of the item's URN, or null
   */
  public static boolean isSystemUpdateWriteToSnapshot(
      @Nonnull OperationFingerprint ctx,
      @Nonnull BatchItem item,
      @Nullable SystemMetadata keyRowSystemMetadata) {
    if (!ctx.isSystemAuth() || !VersionSnapshotMarker.hasMarker(keyRowSystemMetadata)) {
      return false;
    }
    final SystemMetadata sm = item.getSystemMetadata();
    return sm != null
        && sm.hasProperties()
        && SYSTEM_UPDATE_SOURCE.equals(sm.getProperties().get(APP_SOURCE));
  }
}
