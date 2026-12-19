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
  record Claim(@Nullable String instance, @Nullable String env, @Nullable String disputed) {
    public Claim(@Nullable String instance, @Nullable String env) {
      this(instance, env, null);
    }
  }

  /** The claim for one connection entity id, or null. */
  @Nullable
  Claim get(@Nonnull String platform, @Nonnull String connectionId);

  /**
   * Why a connection with no claim does not resolve, when the registry knows: recipes disagree on
   * its platform instance. Names the pipelines and the instance each uses. Null otherwise.
   */
  @Nullable
  default String conflict(@Nonnull String platform, @Nonnull String connectionId) {
    return null;
  }

  /**
   * What warnings about this registry are deduplicated under. A wrapper made per request returns
   * the registry it wraps, so a connection is warned about once, not once per event.
   */
  @Nonnull
  default PlatformInstanceRegistry reportingScope() {
    return this;
  }

  /**
   * Looks a connection up by the server it addresses. {@code namespace} is the OpenLineage
   * namespace (or Glue ARN) the dataset came with; the database in the dataset name does not
   * matter, since every database on a server belongs to its platform instance.
   */
  @Nonnull
  default Optional<Claim> lookup(@Nonnull String namespace, @Nullable String platform) {
    ConnectionKey key = ConnectionKeys.connectionKey(namespace, platform);
    if (key == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(get(key.platform(), key.id()));
  }
}
