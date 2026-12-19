package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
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
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;

/**
 * Every platform instance claim, held in memory on each GMS node. The snapshot endpoint and the
 * claim lookup read it, so neither scans primary storage per request.
 *
 * <p>Refreshed on a fixed interval, like the policy cache. A stale copy is safe: a claim made since
 * the last refresh resolves on a later read, and an edge that misses it is emitted as before.
 *
 * <p>A RETIRED claim is left out once its last write, the one that retired it, is older than the
 * retired-claim TTL: a host name or IP that a new server reuses must not keep resolving to a
 * decommissioned instance. A retired claim is rewritten only when it is taken over or rejoined.
 */
@Slf4j
public class PlatformInstanceRegistryCache implements AutoCloseable {

  private static final int PAGE_SIZE = 1000;

  /** Longest wait before a lookup retries a first load that failed. */
  private static final Duration MAX_LOAD_RETRY_BACKOFF = Duration.ofSeconds(10);

  /**
   * How old the claims may be when no refresh interval is set. Without a floor, every dataset
   * lookup in an OpenLineage event would scan every claim.
   */
  @VisibleForTesting static final Duration ON_DEMAND_MAX_AGE = Duration.ofSeconds(1);

  private final EntityService<?> entityService;
  private final OperationContext systemOperationContext;
  private final int refreshIntervalSeconds;
  @Nullable private final Duration retiredClaimTtl;
  @Nonnull private final Clock clock;
  @Nullable private final ScheduledExecutorService refreshExecutor;

  @Nonnull private final Duration loadRetryBackoff;

  @Nullable private volatile List<Claim> claims;

  // Guarded by this. When the claims were last loaded on demand, with no refresh interval set.
  private long onDemandLoadedMillis;

  // Guarded by this. Set while the first load keeps failing, so lookups in between fail fast.
  @Nullable private Throwable lastLoadFailure;
  private long lastLoadFailureMillis;

  /**
   * @param refreshIntervalSeconds how often to reload; 0 or less reloads on demand instead, at most
   *     once per {@link #ON_DEMAND_MAX_AGE}.
   * @param retiredClaimTtlDays days a RETIRED claim keeps resolving after its last write; 0 or less
   *     keeps it forever.
   */
  public PlatformInstanceRegistryCache(
      @Nonnull EntityService<?> entityService,
      @Nonnull OperationContext systemOperationContext,
      int refreshIntervalSeconds,
      int retiredClaimTtlDays,
      @Nonnull Clock clock) {
    this.entityService = entityService;
    this.systemOperationContext = systemOperationContext;
    this.refreshIntervalSeconds = refreshIntervalSeconds;
    this.retiredClaimTtl = retiredClaimTtlDays > 0 ? Duration.ofDays(retiredClaimTtlDays) : null;
    this.clock = clock;
    Duration interval = Duration.ofSeconds(Math.max(refreshIntervalSeconds, 0));
    this.loadRetryBackoff =
        interval.compareTo(MAX_LOAD_RETRY_BACKOFF) < 0 ? interval : MAX_LOAD_RETRY_BACKOFF;
    if (refreshIntervalSeconds > 0) {
      refreshExecutor =
          Executors.newSingleThreadScheduledExecutor(
              runnable -> {
                Thread thread = new Thread(runnable, "platform-instance-registry-refresh");
                thread.setDaemon(true);
                return thread;
              });
      refreshExecutor.scheduleWithFixedDelay(
          this::refreshQuietly, refreshIntervalSeconds, refreshIntervalSeconds, TimeUnit.SECONDS);
    } else {
      refreshExecutor = null;
    }
  }

  /**
   * The claims as of the last refresh. The first call loads them. When that load fails, calls
   * within a short back-off rethrow the failure instead of reading storage again: every dataset
   * lookup would otherwise run a full scan while storage is unavailable. Rethrowing, rather than
   * answering with no claims, keeps an unloaded registry from looking like an empty one.
   */
  @Nonnull
  public List<Claim> getClaims() {
    if (refreshIntervalSeconds <= 0) {
      return loadOnDemand();
    }
    List<Claim> current = claims;
    if (current == null) {
      // Loaded on first use rather than at startup, so GMS starts even when storage is slow.
      synchronized (this) {
        current = claims;
        if (current == null) {
          current = loadFirst();
        }
      }
    }
    return current;
  }

  private synchronized List<Claim> loadOnDemand() {
    long now = clock.millis();
    List<Claim> current = claims;
    if (current == null || now - onDemandLoadedMillis >= ON_DEMAND_MAX_AGE.toMillis()) {
      current = load();
      claims = current;
      // Timed from before the load, so a slow load is not counted as fresh for longer.
      onDemandLoadedMillis = now;
    }
    return current;
  }

  private List<Claim> loadFirst() {
    long now = clock.millis();
    if (lastLoadFailure != null && now - lastLoadFailureMillis < loadRetryBackoff.toMillis()) {
      throw new IllegalStateException(
          "The platform instance registry is not loaded; the last load failed", lastLoadFailure);
    }
    try {
      List<Claim> loaded = load();
      claims = loaded;
      lastLoadFailure = null;
      return loaded;
    } catch (RuntimeException | Error e) {
      lastLoadFailure = e;
      // Timed from the failure, not the attempt: a load that takes longer than the back-off to
      // fail would otherwise let the next lookup start another full scan at once.
      lastLoadFailureMillis = clock.millis();
      throw e;
    }
  }

  public void refresh() {
    claims = load();
  }

  private void refreshQuietly() {
    try {
      refresh();
    } catch (RuntimeException | Error e) {
      log.warn("Failed to refresh the platform instance registry; keeping the previous copy", e);
    }
  }

  @VisibleForTesting
  @Nonnull
  List<Claim> load() {
    // Keyed by URN: offset paging can return a connection twice when a write lands mid-refresh.
    Map<Urn, Claim> loaded = new LinkedHashMap<>();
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
          latest(urns.stream().filter(live::contains).collect(Collectors.toSet()));
      for (Urn urn : urns) {
        for (EnvelopedAspect aspect : aspects.getOrDefault(urn, List.of())) {
          if (!DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME.equals(aspect.getName())) {
            continue;
          }
          DataPlatformConnectionInfo info =
              new DataPlatformConnectionInfo(aspect.getValue().data());
          // The write time comes from the same row as the claim: a claim retired after the page
          // was listed must not take the earlier row's time and expire at once.
          Long written =
              aspect.hasCreated() && aspect.getCreated().hasTime()
                  ? aspect.getCreated().getTime()
                  : null;
          if (!expired(info, written)) {
            try {
              loaded.put(urn, toClaim(urn, info));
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
  static List<Claim> resolveAliases(@Nonnull List<Claim> claims) {
    Map<Urn, Claim> targets =
        claims.stream()
            .filter(c -> c.getAliasOf() == null)
            .collect(Collectors.toMap(Claim::getUrn, c -> c, (a, b) -> a));
    List<Claim> resolved = new ArrayList<>(claims.size());
    for (Claim claim : claims) {
      if (claim.getAliasOf() == null) {
        resolved.add(claim);
        continue;
      }
      Claim target = targets.get(claim.getAliasOf());
      if (target == null || !Objects.equals(target.getPlatform(), claim.getPlatform())) {
        log.debug("Alias {} names no live claim of its platform; leaving it out", claim.getUrn());
        continue;
      }
      // An alias resolves exactly as its target does, whatever its own state: withdrawn,
      // conflicted or disputed with it.
      resolved.add(
          claim.toBuilder()
              .instance(target.getInstance())
              .env(target.getEnv())
              .state(target.getState())
              .resolution(target.getResolution())
              .conflicts(target.getConflicts())
              .aliasTargetClaimedBy(target.getClaimedBy())
              .build());
    }
    return List.copyOf(resolved);
  }

  private Map<Urn, List<EnvelopedAspect>> latest(Set<Urn> urns) {
    try {
      return entityService.getLatestEnvelopedAspects(
          systemOperationContext, urns, Set.of(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME), false);
    } catch (URISyntaxException e) {
      throw new IllegalStateException("Failed to read platform instance claims", e);
    }
  }

  private boolean expired(@Nonnull DataPlatformConnectionInfo info, @Nullable Long lastWritten) {
    return retiredClaimTtl != null
        && lastWritten != null
        && info.getState() == DataPlatformConnectionClaimState.RETIRED
        && clock.millis() - lastWritten > retiredClaimTtl.toMillis();
  }

  @VisibleForTesting
  @Nonnull
  static Claim toClaim(@Nonnull Urn connectionUrn, @Nonnull DataPlatformConnectionInfo info) {
    String instance = null;
    if (info.hasInstance()) {
      // urn:li:dataPlatformInstance:(urn:li:dataPlatform:<platform>,<instance id>)
      instance = info.getInstance().getEntityKey().get(1);
    }
    List<DataPlatformConnectionParticipant> conflicts = ClaimParticipants.disagreeing(info);
    return Claim.builder()
        .urn(connectionUrn)
        .platform(info.getPlatform().getId())
        .instance(instance)
        .env(FabricTypeNames.get(info, "env"))
        .state(info.getState().name())
        .claimedBy(ClaimParticipants.claimants(info))
        .conflictingPipelines(
            conflicts.stream().map(DataPlatformConnectionParticipant::getPipeline).toList())
        .conflicts(
            conflicts.stream()
                .map(
                    c ->
                        new Conflict(
                            c.getPipeline(),
                            c.hasInstance() ? c.getInstance().getEntityKey().get(1) : null))
                .toList())
        .resolution(resolution(info))
        .normalizerVersion(info.getNormalizerVersion())
        .aliasOf(info.getAliasOf())
        .build();
  }

  /**
   * What consumers do with a claim. Mirrored by resolution in the Python claims module; both are
   * checked against the conflictRule block of namespace_test_vectors.json.
   */
  @Nonnull
  static Resolution resolution(@Nonnull DataPlatformConnectionInfo info) {
    if (isConflicted(info)) {
      return Resolution.CONFLICTED;
    }
    if (!info.hasInstance() && info.getState() == DataPlatformConnectionClaimState.RETIRED) {
      return Resolution.WITHDRAWN;
    }
    return isDisputed(info) ? Resolution.RESOLVES_DISPUTED : Resolution.RESOLVES;
  }

  /** What consumers do with a claim. */
  public enum Resolution {
    /** Consumers use its instance (or no instance) and env. */
    RESOLVES,
    /** As RESOLVES, but a recipe disagrees; consumers say so when they use it. */
    RESOLVES_DISPUTED,
    /**
     * Recipes disagree and the claim does not resolve: it is left out of the snapshot's entries, so
     * consumers build URNs as with no claim, and listed as conflicted so they can say why.
     */
    CONFLICTED,
    /** The recipe that held it dropped its instance: it resolves like no claim. */
    WITHDRAWN
  }

  /**
   * Whether pipelines reach this connection with another platform instance (or none) and the claim
   * must not resolve because of it. An established ACTIVE claim keeps resolving: consumers already
   * use its instance, and a newcomer must not turn their lineage into ghosts. One that never
   * resolved stays off until the recipes agree. A manual claim resolves regardless, as it is how an
   * operator pins such a server. Mirrored by is_conflicted in the Python claims module.
   */
  @VisibleForTesting
  static boolean isConflicted(@Nonnull DataPlatformConnectionInfo info) {
    return ClaimParticipants.isConflicted(info);
  }

  /**
   * Whether pipelines reach this connector claim's connection with another platform instance (no
   * instance counts as one). A disputed claim that is not conflicted still resolves; consumers say
   * so, because the disagreeing recipe's tables then resolve to this claim's instance. A manual
   * claim is never disputed. Mirrored by is_disputed in the Python claims module.
   */
  @VisibleForTesting
  static boolean isDisputed(@Nonnull DataPlatformConnectionInfo info) {
    return ClaimParticipants.isDisputed(info);
  }

  @Override
  public void close() {
    if (refreshExecutor != null) {
      refreshExecutor.shutdownNow();
    }
  }

  @Value
  @Builder(toBuilder = true)
  public static class Claim {
    Urn urn;
    String platform;

    /** Instance id, or null when the connection is claimed with no instance. */
    @Nullable String instance;

    @Nullable String env;

    /**
     * ACTIVE, or RETIRED: no pipeline presents it, but it still resolves until replaced or until
     * the retired-claim TTL passes.
     */
    String state;

    /** Pipelines that hold the claim: they presented its instance on their last run. */
    List<String> claimedBy;

    /** Pipelines that reach this connection with another platform instance, or with none. */
    @Builder.Default List<String> conflictingPipelines = List.of();

    /** The same pipelines, each with the instance it uses (null for none). */
    @Builder.Default List<Conflict> conflicts = List.of();

    /** What consumers do with this claim; every reader of the cache goes by it. */
    @Builder.Default Resolution resolution = Resolution.RESOLVES;

    /** The key rules version the claim was built with, or null when it was written by hand. */
    @Nullable Integer normalizerVersion;

    /** The connection this one is another address of, or null for a claim of its own. */
    @Nullable Urn aliasOf;

    /** The connection entity id: sha256 of platform | namespace. */
    public String getKey() {
      return urn.getId();
    }

    /** Whether consumers use this claim's instance and env. */
    public boolean resolves() {
      return resolution == Resolution.RESOLVES || resolution == Resolution.RESOLVES_DISPUTED;
    }

    /**
     * For an alias, the pipelines that hold its target's claim. Only describes the claim to
     * consumers; it is kept apart from claimedBy so a pipeline's own lookup never lists an alias.
     */
    @Nullable List<String> aliasTargetClaimedBy;

    /**
     * The pipelines that hold the claim this connection resolves through: claimedBy, or for an
     * alias its target's.
     */
    @Nonnull
    public List<String> getResolvingClaimants() {
      return aliasTargetClaimedBy != null ? aliasTargetClaimedBy : claimedBy;
    }

    /** Whether the pipeline is listed on this claim, as a claimant or as a conflict. */
    public boolean isListing(@Nonnull String pipeline) {
      return claimedBy.contains(pipeline) || conflictingPipelines.contains(pipeline);
    }
  }

  /** A pipeline that reaches a connection with another platform instance (null for none). */
  @Value
  public static class Conflict {
    String pipeline;
    @Nullable String instance;
  }
}
