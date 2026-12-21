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
    Claim claim = get(key.platform(), key.id());
    if (claim != null) {
      return Optional.of(claim);
    }
    return lookupEachServer(key);
  }

  /**
   * A server list names one cluster, but its connector may have claimed each server on its own (a
   * Kafka source claims every broker it bootstraps from). Resolves when the servers that are
   * claimed all carry the same claim; servers nobody claimed say nothing, and a disagreement
   * resolves nothing.
   */
  private Optional<Claim> lookupEachServer(ConnectionKey key) {
    String prefix = key.platform() + "://";
    String authority = key.namespace().substring(prefix.length());
    if (authority.indexOf(',') < 0) {
      return Optional.empty();
    }
    Claim agreed = null;
    for (String server : authority.split(",")) {
      Claim claim =
          get(key.platform(), ConnectionKeys.connectionId(key.platform(), prefix + server));
      if (claim == null) {
        continue;
      }
      if (agreed != null && !agreed.equals(claim)) {
        return Optional.empty();
      }
      agreed = claim;
    }
    return Optional.ofNullable(agreed);
  }
}
