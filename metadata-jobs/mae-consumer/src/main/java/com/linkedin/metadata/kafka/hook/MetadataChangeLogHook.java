package com.linkedin.metadata.kafka.hook;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.kafka.listener.EventHook;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.mxe.MetadataChangeLog;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/**
 * Custom hook which is invoked on receiving a new {@link MetadataChangeLog} event.
 *
 * <p>The semantics of this hook are currently "at most once". That is, the hook will not be called
 * with the same message. In the future, we intend to migrate to "at least once" semantics, meaning
 * that the hook will be responsible for implementing idempotency.
 */
public interface MetadataChangeLogHook extends EventHook<MetadataChangeLog> {

  /** Initialize the hook */
  default MetadataChangeLogHook init(@Nonnull OperationContext systemOperationContext) {
    return this;
  }

  /**
   * Version snapshots are inert: hooks don't see their writes unless they return true here. Search
   * indexing does, since snapshots stay searchable; the versioning side effects do through {@code
   * MCPSideEffect}, not through this interface.
   */
  default boolean appliesToVersionSnapshots() {
    return false;
  }

  /**
   * True when {@code event} concerns a version snapshot and {@code hook} did not opt in. Hard
   * deletes carry the marker only on the previous system metadata, which is why both sides are
   * checked.
   */
  static boolean isVersionSnapshotEventSkippedBy(
      @Nonnull MetadataChangeLogHook hook, @Nonnull MetadataChangeLog event) {
    if (hook.appliesToVersionSnapshots()) {
      return false;
    }
    // A malformed URN must not fail the whole batch for this hook; such an event is not a
    // snapshot event.
    final Urn urn = UnknownDataGuard.urnOrNull(event::getEntityUrn);
    return urn != null
        && VersionSnapshotMarker.isSnapshotEvent(
            urn, event.getSystemMetadata(), event.getPreviousSystemMetadata());
  }

  /**
   * The events {@code hook} may see. Returns {@code events} itself when none is skipped, which is
   * every batch that holds no snapshot event.
   */
  @Nonnull
  static List<MetadataChangeLog> visibleTo(
      @Nonnull MetadataChangeLogHook hook, @Nonnull List<MetadataChangeLog> events) {
    if (hook.appliesToVersionSnapshots()
        || events.stream().noneMatch(e -> isVersionSnapshotEventSkippedBy(hook, e))) {
      return events;
    }
    return events.stream()
        .filter(e -> !isVersionSnapshotEventSkippedBy(hook, e))
        .collect(Collectors.toList());
  }

  /**
   * Invoke the hook when a MetadataChangeLog is received.
   *
   * @param operationContext per-event operation context. In OSS this is currently the system
   *     context; downstream callers may swap it for a tenant-scoped per-event context later.
   * @param event the MCL payload
   */
  void invoke(@Nonnull OperationContext operationContext, @Nonnull MetadataChangeLog event)
      throws Exception;

  /**
   * Invoke the hook on a batch of MCL events under the batch-level / system context. Default
   * implementation falls back to individual {@link #invoke} calls for backward compatibility. Hooks
   * that benefit from true batch processing should override.
   *
   * @param systemOperationContext batch-level operation context
   * @param events the MCL events to process
   * @throws Exception if processing fails
   */
  default void invokeBatch(
      @Nonnull OperationContext systemOperationContext,
      @Nonnull Collection<MetadataChangeLog> events)
      throws Exception {
    for (MetadataChangeLog event : events) {
      invoke(systemOperationContext, event);
    }
  }
}
