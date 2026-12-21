package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ListResult;
import com.linkedin.metadata.query.ExtraInfo;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Reads claims from primary storage as the system, so a caller must check what its user may read.
 *
 * <p>A RETIRED claim is left out of the listings once its last write, the one that retired it, is
 * older than the retired-claim TTL: a host name or IP that a new server reuses must not keep
 * resolving to a decommissioned instance. A retired claim is rewritten only when it is taken over
 * or rejoined.
 */
@Slf4j
public class ConnectionClaimStore {

  private static final int PAGE_SIZE = 1000;

  private final EntityService<?> entityService;
  private final OperationContext systemOperationContext;
  @Nullable private final Duration retiredClaimTtl;
  @Nonnull private final Clock clock;

  /**
   * @param retiredClaimTtlDays days a RETIRED claim keeps resolving after its last write; 0 or less
   *     keeps it forever.
   */
  public ConnectionClaimStore(
      @Nonnull EntityService<?> entityService,
      @Nonnull OperationContext systemOperationContext,
      int retiredClaimTtlDays,
      @Nonnull Clock clock) {
    this.entityService = entityService;
    this.systemOperationContext = systemOperationContext;
    this.retiredClaimTtl = retiredClaimTtlDays > 0 ? Duration.ofDays(retiredClaimTtlDays) : null;
    this.clock = clock;
  }

  /**
   * Every claim in use: soft-deleted connections are left out, and so are expired claims no
   * pipeline is on. An expired claim that lists pipelines is kept but no longer resolves: the
   * release of a pipeline finds its claims here, and one it cannot find would list it forever.
   */
  @Nonnull
  public List<ConnectionClaim> load() {
    return load(false);
  }

  /**
   * One connection's claim read from storage now, or null when it has none: for an operator asking
   * about it, who would otherwise see what it was at the last refresh. An expired claim resolves to
   * nothing here too. An alias comes with what its target resolves to; one whose target is gone is
   * still returned, as resolving to nothing.
   */
  @Nullable
  public ConnectionClaim load(@Nonnull Urn connection) {
    ConnectionClaim claim = loadStored(connection);
    if (claim == null || claim.getAliasOf() == null) {
      return claim;
    }
    ConnectionClaim target = loadStored(claim.getAliasOf());
    return target != null && !target.isRemoved() && canStandFor(target, claim)
        ? through(claim, target)
        : claim.toBuilder().resolution(ClaimResolution.WITHDRAWN).build();
  }

  @Nullable
  private ConnectionClaim loadStored(@Nonnull Urn connection) {
    for (EnvelopedAspect aspect : latest(Set.of(connection)).getOrDefault(connection, List.of())) {
      if (DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME.equals(aspect.getName())) {
        DataPlatformConnectionInfo info = new DataPlatformConnectionInfo(aspect.getValue().data());
        ConnectionClaim claim = asServed(connection, info, expired(info, writtenAt(aspect)));
        return entityService.exists(systemOperationContext, Set.of(connection), false).isEmpty()
            ? claim.toBuilder().removed(true).build()
            : claim;
      }
    }
    return null;
  }

  /**
   * Every stored claim, soft-deleted ones included and marked {@link ConnectionClaim#isRemoved()},
   * read from storage now: for operators listing claims, never for resolving.
   */
  @Nonnull
  public List<ConnectionClaim> loadIncludingRemoved() {
    return load(true);
  }

  @Nonnull
  private List<ConnectionClaim> load(boolean includeRemoved) {
    // Keyed by URN: offset paging can return a connection twice when a write lands mid-refresh.
    Map<Urn, ConnectionClaim> loaded = new LinkedHashMap<>();
    int start = 0;
    while (true) {
      ListResult<RecordTemplate> page =
          entityService.listLatestAspects(
              systemOperationContext,
              DATA_PLATFORM_CONNECTION_ENTITY_NAME,
              DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME,
              start,
              PAGE_SIZE);
      if (page.getValues() == null || page.getMetadata() == null) {
        break;
      }
      // The page only supplies the URNs. Its values cannot be paired with them by position: a
      // row a newer version wrote is dropped from the values but not from the metadata.
      Set<Urn> urns =
          page.getMetadata().getExtraInfos().stream()
              .map(ExtraInfo::getUrn)
              .collect(Collectors.toCollection(LinkedHashSet::new));
      // listLatestAspects reads rows as stored; a connection an operator soft-deleted must stop
      // resolving. RETIRED claims stay: a retired alias still resolves by design.
      Set<Urn> live = entityService.exists(systemOperationContext, urns, false);
      Map<Urn, List<EnvelopedAspect>> aspects =
          latest(
              urns.stream()
                  .filter(urn -> includeRemoved || live.contains(urn))
                  .collect(Collectors.toSet()));
      for (Urn urn : urns) {
        for (EnvelopedAspect aspect : aspects.getOrDefault(urn, List.of())) {
          if (!DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME.equals(aspect.getName())) {
            continue;
          }
          DataPlatformConnectionInfo info =
              new DataPlatformConnectionInfo(aspect.getValue().data());
          boolean expired = expired(info, writtenAt(aspect));
          if (!expired || !info.getParticipants().isEmpty()) {
            try {
              ConnectionClaim claim = asServed(urn, info, expired);
              loaded.put(urn, live.contains(urn) ? claim : claim.toBuilder().removed(true).build());
            } catch (RuntimeException e) {
              // A claim written before the validator checked its shape must not keep every
              // other claim from loading.
              log.warn("Skipping unreadable platform instance claim {}: {}", urn, e.toString());
            }
          }
        }
      }
      if (!page.isHasNext() || page.getNextStart() <= start) {
        break;
      }
      start = page.getNextStart();
    }
    return resolveAliases(List.copyOf(loaded.values()));
  }

  /**
   * Gives each alias the current instance and env of the claim it names, so an alias follows a
   * renamed instance. An alias whose target is missing, soft-deleted, of another platform or itself
   * an alias resolves to nothing: it is left out, as an unclaimed connection would be.
   */
  @VisibleForTesting
  @Nonnull
  static List<ConnectionClaim> resolveAliases(@Nonnull List<ConnectionClaim> claims) {
    Map<Urn, ConnectionClaim> targets =
        claims.stream()
            .filter(c -> c.getAliasOf() == null)
            .collect(Collectors.toMap(ConnectionClaim::getUrn, c -> c, (a, b) -> a));
    List<ConnectionClaim> resolved = new ArrayList<>(claims.size());
    for (ConnectionClaim claim : claims) {
      if (claim.getAliasOf() == null) {
        resolved.add(claim);
        continue;
      }
      ConnectionClaim target = targets.get(claim.getAliasOf());
      if (target == null || !canStandFor(target, claim)) {
        log.debug("Alias {} names no live claim of its platform; leaving it out", claim.getUrn());
        continue;
      }
      resolved.add(through(claim, target));
    }
    return List.copyOf(resolved);
  }

  /** An alias of an alias resolves to nothing, so there is no chain to follow. */
  private static boolean canStandFor(
      @Nonnull ConnectionClaim target, @Nonnull ConnectionClaim alias) {
    return target.getAliasOf() == null && target.getPlatform().equals(alias.getPlatform());
  }

  /** The alias resolving exactly as its target does: withdrawn, conflicted or disputed with it. */
  @Nonnull
  private static ConnectionClaim through(
      @Nonnull ConnectionClaim alias, @Nonnull ConnectionClaim target) {
    return alias.toBuilder()
        .instance(target.getInstance())
        .env(target.getEnv())
        .state(target.getState())
        .resolution(target.getResolution())
        .dispute(target.getDispute())
        .build();
  }

  private Map<Urn, List<EnvelopedAspect>> latest(Set<Urn> urns) {
    try {
      return entityService.getLatestEnvelopedAspects(
          systemOperationContext, urns, Set.of(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME), false);
    } catch (URISyntaxException e) {
      throw new IllegalStateException("Failed to read platform instance claims", e);
    }
  }

  /** The claim as consumers see it: one that has expired resolves to nothing. */
  @Nonnull
  private static ConnectionClaim asServed(
      @Nonnull Urn urn, @Nonnull DataPlatformConnectionInfo info, boolean expired) {
    ConnectionClaim claim = ConnectionClaim.of(urn, info);
    return expired && claim.resolves()
        ? claim.toBuilder().resolution(ClaimResolution.WITHDRAWN).build()
        : claim;
  }

  /**
   * When the row the claim was read from was written. Never a listing's time: a claim retired after
   * the page was listed must not take the earlier row's time and expire at once.
   */
  @Nullable
  private static Long writtenAt(@Nonnull EnvelopedAspect aspect) {
    return aspect.hasCreated() && aspect.getCreated().hasTime()
        ? aspect.getCreated().getTime()
        : null;
  }

  private boolean expired(@Nonnull DataPlatformConnectionInfo info, @Nullable Long lastWritten) {
    return retiredClaimTtl != null
        && lastWritten != null
        && info.getState() != DataPlatformConnectionClaimState.ACTIVE
        && clock.millis() - lastWritten > retiredClaimTtl.toMillis();
  }
}
