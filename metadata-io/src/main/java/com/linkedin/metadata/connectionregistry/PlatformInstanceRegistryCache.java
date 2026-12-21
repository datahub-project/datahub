package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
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
    return load(false);
  }

  /**
   * Every stored claim, soft-deleted ones included and marked {@link Claim#isRemoved()}, read from
   * storage now: for operators listing claims, never for resolving.
   */
  @Nonnull
  public List<Claim> loadIncludingRemoved() {
    return load(true);
  }

  @Nonnull
  private List<Claim> load(boolean includeRemoved) {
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
          // The write time comes from the same row as the claim: a claim retired after the page
          // was listed must not take the earlier row's time and expire at once.
          Long written =
              aspect.hasCreated() && aspect.getCreated().hasTime()
                  ? aspect.getCreated().getTime()
                  : null;
          if (!expired(info, written)) {
            try {
              Claim claim = toClaim(urn, info);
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
    return List.copyOf(loaded.values());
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
        && info.getState() != DataPlatformConnectionClaimState.ACTIVE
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
        .namespace(info.getConnectionNamespace())
        .origin(info.getOrigin().name())
        // The server the claim names: what an operator stated, or what its holders read.
        .server(
            info.getOrigin() == DataPlatformConnectionClaimOrigin.MANUAL
                ? List.copyOf(info.getFingerprints())
                : ClaimParticipants.identity(info).stream().sorted().toList())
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
    if (isWithdrawn(info)) {
      return Resolution.WITHDRAWN;
    }
    return isDisputed(info) ? Resolution.RESOLVES_DISPUTED : Resolution.RESOLVES;
  }

  /**
   * A claim nobody holds an instance on. Earlier builds stored a withdrawn claim as {@code RETIRED}
   * with no instance, which must keep resolving like no claim; a retired claim that keeps its
   * instance still resolves.
   */
  private static boolean isWithdrawn(@Nonnull DataPlatformConnectionInfo info) {
    return info.getState() == DataPlatformConnectionClaimState.WITHDRAWN
        || (info.getState() == DataPlatformConnectionClaimState.RETIRED && !info.hasInstance());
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
    /** Nobody holds an instance on it (state WITHDRAWN): it resolves like no claim. */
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

    /** The canonical connection namespace the key was built from. */
    @Nullable String namespace;

    /** CONNECTOR or MANUAL. */
    @Builder.Default String origin = "CONNECTOR";

    /** Fingerprints of the server the claim names. */
    @Builder.Default List<String> server = List.of();

    /** Soft-deleted; only set on claims read for an operator's listing. */
    @Builder.Default boolean removed = false;

    /** Instance id, or null when the connection is claimed with no instance. */
    @Nullable String instance;

    @Nullable String env;

    /**
     * ACTIVE; RETIRED: no pipeline presents it, but it still resolves until replaced or until the
     * retired-claim TTL passes; or WITHDRAWN: it resolves like no claim.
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

    /** The connection entity id: sha256 of platform | namespace. */
    public String getKey() {
      return urn.getId();
    }

    /** Whether consumers use this claim's instance and env. */
    public boolean resolves() {
      return resolution == Resolution.RESOLVES || resolution == Resolution.RESOLVES_DISPUTED;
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
