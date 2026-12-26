package io.datahubproject.openapi.openlineage.config;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;

import com.linkedin.common.urn.Urn;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Predicate;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The registry as one OpenLineage sender may use it: a claim applies only when the sender can read
 * every connection it {@linkplain PlatformInstanceRegistry#requiredReads comes from}. The registry
 * itself is read as the system, so this is the only check. Made per request, so it remembers each
 * decision for the event it maps.
 */
public final class ReadAuthorizedPlatformInstanceRegistry implements PlatformInstanceRegistry {

  private final PlatformInstanceRegistry registry;
  private final Predicate<Urn> canRead;
  private final Map<String, Boolean> decisions = new HashMap<>();

  public ReadAuthorizedPlatformInstanceRegistry(
      @Nonnull PlatformInstanceRegistry registry, @Nonnull Predicate<Urn> canRead) {
    this.registry = registry;
    this.canRead = canRead;
  }

  @Nullable
  @Override
  public Claim get(@Nonnull String platform, @Nonnull String connectionId) {
    Claim claim = registry.get(platform, connectionId);
    if (claim == null) {
      return null;
    }
    return readable(platform, connectionId) ? claim : null;
  }

  /** A conflict names pipelines and instances, so it is shown only to callers who can read it. */
  @Nullable
  @Override
  public String conflict(@Nonnull String platform, @Nonnull String connectionId) {
    String conflict = registry.conflict(platform, connectionId);
    return conflict != null && readable(platform, connectionId) ? conflict : null;
  }

  /** Decided by read access alone, so it is the same whether or not the connection has a claim. */
  @Override
  public boolean isKnown(@Nonnull String platform, @Nonnull String connectionId) {
    return registry.isKnown(platform, connectionId) && readable(platform, connectionId);
  }

  /** Warnings dedupe under the shared registry: this wrapper lives for one request only. */
  @Nonnull
  @Override
  public PlatformInstanceRegistry reportingScope() {
    return registry.reportingScope();
  }

  private boolean readable(String platform, String connectionId) {
    return registry.requiredReads(platform, connectionId).stream().allMatch(this::readable);
  }

  private boolean readable(String connectionId) {
    return decisions.computeIfAbsent(
        connectionId,
        id -> canRead.test(Urn.createFromTuple(DATA_PLATFORM_CONNECTION_ENTITY_NAME, id)));
  }
}
