package io.datahubproject.openlineage.registry;

import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.connectionregistry.ConnectionKeys.ConnectionKey;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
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
   * Whether {@link #get} and {@link #conflict} tell all there is to know about a connection. False
   * when it may have a claim this caller is not allowed to read. That must not depend on whether
   * such a claim exists, or it would reveal it.
   */
  default boolean isKnown(@Nonnull String platform, @Nonnull String connectionId) {
    return true;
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
    return key == null ? Optional.empty() : Optional.ofNullable(claimFor(key));
  }

  /**
   * The claim a connection resolves through: its own, or for a server list, the one its claimed
   * servers agree on. A list names one cluster, but its connector may have claimed each server on
   * its own (a Kafka source claims every broker it bootstraps from). Servers nobody claimed say
   * nothing. Servers on different instances or envs resolve nothing, and neither does a list with a
   * server whose claim is off, even when the list has a claim of its own. A server recipes dispute
   * but whose claim still resolves counts, as it does alone. A list with a server that is not
   * {@linkplain #isKnown known} resolves nothing: that server's claim could be off, or on another
   * instance. The serverLists block of namespace_test_vectors.json pins this for the Python client
   * too.
   */
  @Nullable
  default Claim claimFor(@Nonnull ConnectionKey key) {
    Claim claim = get(key.platform(), key.id());
    List<String> servers = serverIds(key);
    if (servers.isEmpty()) {
      return claim;
    }
    if (conflictFor(key) != null
        || !servers.stream().allMatch(server -> isKnown(key.platform(), server))) {
      return null;
    }
    if (claim != null) {
      return claim;
    }
    Claim agreed = null;
    for (String server : servers) {
      Claim serverClaim = get(key.platform(), server);
      if (serverClaim == null) {
        continue;
      }
      if (agreed == null) {
        agreed = serverClaim;
      } else if (!Objects.equals(agreed.instance(), serverClaim.instance())
          || !Objects.equals(agreed.env(), serverClaim.env())) {
        return null;
      } else if (agreed.disputed() == null) {
        // Any one dispute is worth a note; which recipes disagree does not change the answer.
        agreed = serverClaim;
      }
    }
    return agreed;
  }

  /** Why a connection does not resolve when recipes disagree: on it, or on a server it lists. */
  @Nullable
  default String conflictFor(@Nonnull ConnectionKey key) {
    String conflict = conflict(key.platform(), key.id());
    for (String server : serverIds(key)) {
      if (conflict != null) {
        break;
      }
      conflict = conflict(key.platform(), server);
    }
    return conflict;
  }

  /** The connection ids of the servers a list names; empty for a single server. */
  private static List<String> serverIds(ConnectionKey key) {
    String prefix = key.platform() + "://";
    String authority = key.namespace().substring(prefix.length());
    if (authority.indexOf(',') < 0) {
      return List.of();
    }
    return Arrays.stream(authority.split(","))
        .map(server -> ConnectionKeys.connectionId(key.platform(), prefix + server))
        .toList();
  }

  /**
   * The connection ids a sender must be able to read before it may use what this registry says
   * about {@code connectionId}: the connection itself, and any other its answer comes from.
   */
  @Nonnull
  default List<String> requiredReads(@Nonnull String platform, @Nonnull String connectionId) {
    return Collections.singletonList(connectionId);
  }
}
