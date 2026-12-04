package io.datahubproject.openlineage.registry;

import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.connectionregistry.ConnectionKeys.ConnectionKey;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * DataHub's platform instance registry, as a consumer sees it: the platform instance that the
 * upstream platform's own connector claimed for a connection. GMS backs it with its in-process
 * cache; Spark with a snapshot fetched once at application start.
 */
public interface PlatformInstanceRegistry {

  /** A claim. A null instance is still a hit: the connection has no platform instance. */
  record Claim(@Nullable String instance, @Nullable String env) {}

  /** The claim for one connection entity id, or null. */
  @Nullable
  Claim get(@Nonnull String platform, @Nonnull String connectionId);

  /**
   * Looks a connection up: the claim for its database first, then the one for the whole connection.
   * {@code namespace} is the OpenLineage namespace (or Glue ARN) the dataset came with; {@code
   * scope} the first segment of the dataset name.
   */
  @Nonnull
  default Optional<Claim> lookup(
      @Nonnull String namespace, @Nullable String platform, @Nullable String scope) {
    ConnectionKey key = ConnectionKeys.connectionKey(namespace, platform, scope);
    if (key == null) {
      return Optional.empty();
    }
    Claim claim = get(key.platform(), key.id());
    if (claim == null && key.scope() != null) {
      claim = get(key.platform(), key.unscoped().id());
    }
    return Optional.ofNullable(claim);
  }
}
