package com.linkedin.metadata.kafka.hook;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.mxe.MetadataChangeLog;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.List;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class HookUtils {

  // TODO: Don't need this, just use from EntityKeyUtils
  /**
   * Extracts and returns an {@link Urn} from a {@link MetadataChangeLog}. Extracts from either an
   * entityUrn or entityKey field, depending on which is present.
   */
  public static Urn getUrnFromEvent(
      @Nonnull final MetadataChangeLog event, @Nonnull final EntityRegistry entityRegistry) {
    EntitySpec entitySpec;
    try {
      entitySpec = entityRegistry.getEntitySpec(event.getEntityType());
    } catch (IllegalArgumentException e) {
      log.error("Error while processing entity type {}: {}", event.getEntityType(), e.toString());
      throw new RuntimeException(
          "Failed to get urn from MetadataChangeLog event. Skipping processing.", e);
    }
    // Extract an URN from the Log Event.
    return EntityKeyUtils.getUrnFromLog(event, entitySpec.getKeyAspectSpec());
  }

  /**
   * For a hook that writes to the entities a record names: false, after counting and logging the
   * skip through {@code guard}, when {@code target}'s entity type is retired (see {@link
   * UnknownDataGuard#admitTarget}). The hook skips that target and handles the others.
   */
  public static boolean admitsTarget(
      @Nonnull OperationContext opContext,
      @Nonnull final UnknownDataGuard guard,
      @Nonnull final Urn target) {
    return guard.admitTarget(opContext.getEntityRegistry(), opContext.getMetricUtils(), target);
  }

  /** The targets {@link #admitsTarget} admits, in their order. */
  @Nonnull
  public static List<Urn> admittedTargets(
      @Nonnull OperationContext opContext,
      @Nonnull final UnknownDataGuard guard,
      @Nonnull final Collection<Urn> targets) {
    return targets.stream().filter(target -> admitsTarget(opContext, guard, target)).toList();
  }

  private HookUtils() {}
}
