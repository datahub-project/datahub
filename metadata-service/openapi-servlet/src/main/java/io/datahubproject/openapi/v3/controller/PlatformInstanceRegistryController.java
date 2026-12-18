package io.datahubproject.openapi.v3.controller;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.connectionregistry.ConnectionKeys.NORMALIZER_VERSION;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizerChain;
import com.datahub.authorization.EntityFieldType;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.authorization.ApiGroup;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import io.datahubproject.metadata.context.ActorContext;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Serves the platform instance registry as one snapshot, so consumers (BI sources, Spark, Airflow)
 * can resolve every connection they see from memory instead of calling GMS per dataset.
 *
 * <p>The snapshot carries connection keys as hashes because a consumer only needs to match its own
 * connection, not read anyone else's. The hash is not a privacy control: hostnames and account ids
 * are guessable, so a SHA-256 of one can be brute-forced. Do not rely on it to keep them secret.
 */
@RestController("PlatformInstanceRegistryController")
@RequestMapping("/openapi/v3/platform-instances")
@Slf4j
@Tag(
    name = "Platform Instance Registry",
    description = "Resolve connections to the platform instance that claimed them.")
public class PlatformInstanceRegistryController {

  private static final int MAX_MEMOIZED_FILTERS = 64;

  private record SnapshotMemo(List<Claim> claims, Map<Optional<Set<String>>, Snapshot> byFilter) {}

  @Autowired private PlatformInstanceRegistryCache registryCache;
  @Nullable private volatile SnapshotMemo snapshotMemo;
  @Autowired private AuthorizerChain authorizationChain;

  @Qualifier("systemOperationContext")
  @Autowired
  private OperationContext systemOperationContext;

  @GetMapping(value = "/snapshot", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Every claimed connection as (platform, hashed key) → (instance, env). Supports "
              + "If-None-Match with the returned ETag.")
  public ResponseEntity<Snapshot> getSnapshot(
      HttpServletRequest request,
      @RequestParam(value = "platforms", required = false) String platforms,
      @RequestHeader(value = HttpHeaders.IF_NONE_MATCH, required = false) String ifNoneMatch) {
    List<Claim> claims = registryCache.getClaims();
    Set<String> platformFilter = parsePlatforms(platforms);
    List<Claim> candidates = candidates(claims, null, platformFilter);
    Visible visible = readableClaims(request, "getPlatformInstanceSnapshot", candidates);
    // Only a caller who can read every claim of the type shares the memoized snapshot.
    Snapshot snapshot =
        visible.complete() && visible.claims() == candidates
            ? snapshotFor(claims, platformFilter)
            : buildSnapshot(
                toEntries(visible.claims(), null),
                toConflicted(visible.claims(), null),
                visible.complete());
    String etag = "\"" + snapshot.getVersion() + "\"";
    if (etag.equals(ifNoneMatch)) {
      return ResponseEntity.status(HttpStatus.NOT_MODIFIED).eTag(etag).build();
    }
    return ResponseEntity.ok().eTag(etag).body(snapshot);
  }

  @GetMapping(value = "/claims", produces = MediaType.APPLICATION_JSON_VALUE)
  @Operation(
      summary =
          "Connections whose claim lists the given pipeline. An ingestion run uses it to find the "
              + "claims it no longer presents.")
  public ResponseEntity<ClaimedConnections> getClaimedConnections(
      HttpServletRequest request,
      @RequestParam(value = "claimedBy") String claimedBy,
      @RequestParam(value = "platforms", required = false) String platforms) {
    Set<String> platformFilter = parsePlatforms(platforms);
    List<Claim> claims = registryCache.getClaims();
    List<Claim> candidates = candidates(claims, claimedBy, platformFilter);
    Visible visible = readableClaims(request, "getPlatformInstanceClaims", candidates);
    return ResponseEntity.ok(
        claimedBy(visible.claims(), claimedBy, platformFilter, visible.complete()));
  }

  /**
   * The claims a request asks for. They are narrowed before authorization because a policy with a
   * resource filter costs a read per URN it checks.
   */
  private static List<Claim> candidates(
      List<Claim> claims, @Nullable String pipeline, @Nullable Set<String> platforms) {
    if (pipeline == null && platforms == null) {
      return claims;
    }
    return claims.stream()
        .filter(c -> pipeline == null || c.isListing(pipeline))
        .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
        .toList();
  }

  /**
   * Every job fetches the snapshot, so it is sorted and hashed once per refresh of the registry
   * cache and platform filter, not once per request. The cache hands out the same list until it
   * refreshes, which is what identifies a refresh here.
   */
  @VisibleForTesting
  Snapshot snapshotFor(@Nonnull List<Claim> claims, @Nullable Set<String> platforms) {
    SnapshotMemo memo = snapshotMemo;
    if (memo == null || memo.claims() != claims) {
      memo = new SnapshotMemo(claims, new ConcurrentHashMap<>());
      snapshotMemo = memo;
    }
    Optional<Set<String>> filter = Optional.ofNullable(platforms);
    Snapshot snapshot = memo.byFilter().get(filter);
    if (snapshot == null) {
      snapshot = buildSnapshot(toEntries(claims, platforms), toConflicted(claims, platforms), true);
      // Filters come from the request, so the memo is bounded.
      if (memo.byFilter().size() < MAX_MEMOIZED_FILTERS) {
        memo.byFilter().put(filter, snapshot);
      }
    }
    return snapshot;
  }

  /**
   * The claims the caller may read, each checked on its own connection URN, so a policy scoped to
   * some connections, or excluding some, applies per claim. Returns {@code claims} itself when
   * every claim is readable. The claims are read from the cache as the system, so this is the only
   * check.
   *
   * <p>A claim the caller may not read is left out rather than failing the request: a type-level
   * check cannot tell a caller with no access from one whose policy names other connections, so it
   * would answer 403 to the second.
   *
   * <p>{@code complete} comes from the caller's policies alone, never from which claims exist, so
   * neither it nor the ETag tells a caller anything about claims it may not read. It is true only
   * when a policy grants READ on every connection (see {@link #mayReadEveryConnection}); a caller
   * whose READ names, excludes or filters connections always gets {@code false}. Such a caller also
   * needs no per-claim check.
   *
   * <p>The system actor holds no policies. When the default authorizer is in the chain it allows
   * the system actor, and the chain allows what any authorizer allows, so no claim needs a check.
   * When it is disabled, the remaining authorizers decide claim by claim and the system actor gets
   * {@code false} like any other caller: a complete flag set when every claim was readable would
   * tell an empty answer apart from one whose matching claims were all denied.
   */
  private Visible readableClaims(HttpServletRequest request, String action, List<Claim> claims) {
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(),
                    request,
                    action,
                    DATA_PLATFORM_CONNECTION_ENTITY_NAME),
            authorizationChain,
            authentication,
            true);
    ActorContext actor = opContext.getSessionActorContext();
    if (mayReadEveryConnection(actor)
        || (actor.isSystemAuth() && authorizationChain.isDefaultAuthorizerEnabled())) {
      return new Visible(claims, true);
    }
    Predicate<Urn> canRead =
        urn ->
            EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
                opContext, ApiOperation.READ, List.of(urn));
    return new Visible(readable(claims, canRead), false);
  }

  /**
   * Whether the actor's policies grant READ on every connection: one group of the READ privileges
   * is granted entirely by policies whose resources are all connections. That is read from the
   * policies, not by checking claims, so it neither depends on nor reveals which claims exist.
   * Policies that grant to resource owners, or that filter resources by anything but the entity
   * type, do not count. The policies are the ones the session already resolved, so they are not
   * looked up again.
   */
  @VisibleForTesting
  static boolean mayReadEveryConnection(ActorContext actor) {
    if (!AuthUtil.isRestApiAuthorizationEnabled()) {
      return true;
    }
    Set<String> granted =
        actor.getPolicyInfoSet().stream()
            .filter(PlatformInstanceRegistryController::coversEveryConnection)
            .flatMap(policy -> policy.getPrivileges().stream())
            .collect(Collectors.toSet());
    return AuthUtil.lookupAPIPrivilege(
            ApiGroup.ENTITY, ApiOperation.READ, DATA_PLATFORM_CONNECTION_ENTITY_NAME)
        .stream()
        .anyMatch(group -> group.stream().allMatch(p -> granted.contains(p.getType())));
  }

  /** Mirrors how the policy engine matches resources: a filter, when present, replaces the rest. */
  @VisibleForTesting
  static boolean coversEveryConnection(DataHubPolicyInfo policy) {
    if (!PoliciesConfig.ACTIVE_POLICY_STATE.equals(policy.getState())) {
      return false;
    }
    // A policy for all users grants every actor whether or not it also names owners. With named
    // users, groups or roles plus owners, the policy alone cannot tell whether this actor matched
    // by name or only as the owner of some connections, so it does not count.
    DataHubActorFilter actors = policy.getActors();
    if (actors != null && actors.isResourceOwners() && !actors.isAllUsers()) {
      return false;
    }
    if (PoliciesConfig.PLATFORM_POLICY_TYPE.equals(policy.getType()) || !policy.hasResources()) {
      return true;
    }
    DataHubResourceFilter resources = policy.getResources();
    if (resources.hasFilter()) {
      return resources.getFilter().getCriteria().stream()
          .allMatch(
              criterion ->
                  EntityFieldType.TYPE.name().equals(criterion.getField())
                      && criterion.getCondition() == PolicyMatchCondition.EQUALS
                      && criterion.getValues().contains(DATA_PLATFORM_CONNECTION_ENTITY_NAME));
    }
    return (!resources.hasType()
            || DATA_PLATFORM_CONNECTION_ENTITY_NAME.equals(resources.getType()))
        && (!resources.hasResources() || resources.isAllResources());
  }

  private record Visible(List<Claim> claims, boolean complete) {}

  private static List<Claim> readable(List<Claim> claims, Predicate<Urn> canRead) {
    List<Claim> readable = claims.stream().filter(c -> canRead.test(c.getUrn())).toList();
    return readable.size() == claims.size() ? claims : readable;
  }

  @Nullable
  private static Set<String> parsePlatforms(@Nullable String platforms) {
    if (platforms == null || platforms.isBlank()) {
      return null;
    }
    return Arrays.stream(platforms.split(","))
        .map(String::trim)
        .filter(p -> !p.isEmpty())
        .collect(Collectors.toSet());
  }

  @VisibleForTesting
  static List<Entry> toEntries(@Nonnull List<Claim> claims, @Nullable Set<String> platforms) {
    return claims.stream()
        .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
        // Pipelines disagree on its instance: a consumer must build URNs as with no claim.
        .filter(c -> !c.isConflicted())
        .map(
            c ->
                Entry.builder()
                    .platform(c.getPlatform())
                    .key(c.getKey())
                    .instance(c.getInstance())
                    .env(c.getEnv())
                    .state(c.getState())
                    .normalizerVersion(c.getNormalizerVersion())
                    .conflicts(c.isDisputed() ? c.getConflicts() : null)
                    .build())
        .toList();
  }

  /**
   * Claims left out of the entries because recipes disagree on their instance, with who uses what,
   * so a consumer can report why a connection did not resolve instead of only that it did not.
   */
  @VisibleForTesting
  static List<ConflictedEntry> toConflicted(
      @Nonnull List<Claim> claims, @Nullable Set<String> platforms) {
    return claims.stream()
        .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
        .filter(Claim::isConflicted)
        .map(
            c ->
                ConflictedEntry.builder()
                    .platform(c.getPlatform())
                    .key(c.getKey())
                    .instance(c.getInstance())
                    .claimedBy(c.getClaimedBy())
                    .conflicts(c.getConflicts())
                    .build())
        .toList();
  }

  @VisibleForTesting
  static ClaimedConnections claimedBy(
      @Nonnull List<Claim> claims,
      @Nonnull String pipeline,
      @Nullable Set<String> platforms,
      boolean complete) {
    return new ClaimedConnections(
        claims.stream()
            .filter(c -> c.isListing(pipeline))
            .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
            .map(c -> new ClaimedConnection(c.getUrn().toString(), c.getPlatform(), c.getState()))
            .sorted(Comparator.comparing(ClaimedConnection::getUrn))
            .toList(),
        complete);
  }

  @VisibleForTesting
  static Snapshot buildSnapshot(@Nonnull List<Entry> unsorted, boolean complete) {
    return buildSnapshot(unsorted, List.of(), complete);
  }

  @VisibleForTesting
  static Snapshot buildSnapshot(
      @Nonnull List<Entry> unsorted,
      @Nonnull List<ConflictedEntry> unsortedConflicted,
      boolean complete) {
    List<ConflictedEntry> conflicted =
        unsortedConflicted.stream()
            .sorted(
                Comparator.comparing(ConflictedEntry::getPlatform)
                    .thenComparing(ConflictedEntry::getKey))
            .toList();
    List<Entry> entries =
        unsorted.stream()
            .sorted(Comparator.comparing(Entry::getPlatform).thenComparing(Entry::getKey))
            .toList();
    // Completeness is part of the version, so a 304 never answers for a body that says otherwise.
    StringBuilder canonical =
        new StringBuilder().append(NORMALIZER_VERSION).append(complete ? "" : "|partial");
    for (Entry e : entries) {
      canonical.append("\nE");
      appendField(canonical, e.getPlatform());
      appendField(canonical, e.getKey());
      appendField(canonical, e.getInstance());
      appendField(canonical, e.getEnv());
      appendField(canonical, e.getState());
      appendField(
          canonical,
          e.getNormalizerVersion() == null ? null : String.valueOf(e.getNormalizerVersion()));
      if (e.getConflicts() != null) {
        canonical.append('~');
        appendConflicts(canonical, e.getConflicts());
      }
    }
    for (ConflictedEntry c : conflicted) {
      canonical.append("\nC");
      appendField(canonical, c.getPlatform());
      appendField(canonical, c.getKey());
      appendField(canonical, c.getInstance());
      appendCount(canonical, c.getClaimedBy().size());
      for (String pipeline : c.getClaimedBy()) {
        appendField(canonical, pipeline);
      }
      appendConflicts(canonical, c.getConflicts());
    }
    return Snapshot.builder()
        .version(ConnectionKeys.sha256Hex(canonical.toString()).substring(0, 16))
        .normalizerVersion(NORMALIZER_VERSION)
        .entries(entries)
        .conflicted(conflicted)
        .complete(complete)
        .build();
  }

  /**
   * Pipeline names and instances are free text, so each is written with its length: two different
   * lists of pipelines can then never hash alike, as ["a,b"] and ["a", "b"] would when joined.
   */
  /**
   * A count ends in '#', which no length or count contains, so it cannot run into the length of the
   * field after it: one 111-character name and eleven names must not hash alike.
   */
  private static void appendCount(@Nonnull StringBuilder canonical, int count) {
    canonical.append(count).append('#');
  }

  private static void appendField(@Nonnull StringBuilder canonical, @Nullable String value) {
    if (value == null) {
      canonical.append('-');
    } else {
      canonical.append(value.length()).append(':').append(value);
    }
  }

  private static void appendConflicts(
      @Nonnull StringBuilder canonical,
      @Nonnull List<PlatformInstanceRegistryCache.Conflict> conflicts) {
    appendCount(canonical, conflicts.size());
    for (PlatformInstanceRegistryCache.Conflict other : conflicts) {
      appendField(canonical, other.getPipeline());
      appendField(canonical, other.getInstance());
    }
  }

  @Value
  @Builder
  public static class Snapshot {
    /** Content hash of the snapshot; also the ETag. */
    String version;

    int normalizerVersion;
    List<Entry> entries;

    /**
     * Claims that do not resolve because recipes disagree on their instance. Consumers report these
     * by name instead of as plain misses.
     */
    @Builder.Default List<ConflictedEntry> conflicted = List.of();

    /** False unless the caller may read every claim, so claims may be missing. */
    boolean complete;
  }

  @Value
  public static class ClaimedConnections {
    List<ClaimedConnection> connections;

    /** False unless the caller may read every claim, so claims may be missing. */
    boolean complete;
  }

  @Value
  public static class ClaimedConnection {
    String urn;
    String platform;
    String state;
  }

  @Value
  @Builder
  public static class ConflictedEntry {
    String platform;

    /** The connection entity id: sha256 of platform | namespace. */
    String key;

    /** The claim's instance id, or null when it says no instance. */
    @Nullable String instance;

    /** Pipelines that use the claim's instance. */
    List<String> claimedBy;

    /** Pipelines that use another instance, or none. */
    List<PlatformInstanceRegistryCache.Conflict> conflicts;
  }

  @Value
  @Builder
  public static class Entry {
    String platform;

    /** The connection entity id: sha256 of platform | namespace. */
    String key;

    /** Instance id, or null when the connection is claimed with no instance. */
    @Nullable String instance;

    @Nullable String env;

    /** ACTIVE, or RETIRED: no pipeline presents it, but it still resolves until replaced. */
    String state;

    /**
     * The key rules version the claim was built with, or null when it was written by hand. A client
     * on other rules reports these claims: it may build another key for their servers.
     */
    @Nullable Integer normalizerVersion;

    /**
     * Set only when recipes disagree on this claim's instance and it still resolves, because it
     * resolved before they disagreed: who uses what, so a consumer can say its lineage for this
     * connection follows the first recipe. Absent otherwise.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    List<PlatformInstanceRegistryCache.Conflict> conflicts;
  }
}
