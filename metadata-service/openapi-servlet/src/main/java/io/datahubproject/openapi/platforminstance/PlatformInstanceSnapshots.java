package io.datahubproject.openapi.platforminstance;

import static com.linkedin.metadata.connectionregistry.ConnectionKeys.NORMALIZER_VERSION;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Resolution;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;

/**
 * Builds what the platform instance registry endpoints serve from the claim cache: the snapshot
 * consumers resolve from, its content-hash version, and a pipeline's claim listing. Holds no
 * authorization; callers pass only the claims the requester may read.
 */
public class PlatformInstanceSnapshots {

  private static final int MAX_MEMOIZED_FILTERS = 64;

  // Sorted properties make the serialized snapshot, and so its version, independent of field
  // declaration order.
  private static final ObjectMapper CANONICAL_JSON =
      JsonMapper.builder().enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY).build();

  private record SnapshotMemo(List<Claim> claims, Map<Optional<Set<String>>, Snapshot> byFilter) {}

  @Nullable private volatile SnapshotMemo snapshotMemo;

  /**
   * The claims a request asks for. They are narrowed before authorization because a policy with a
   * resource filter costs a read per URN it checks.
   */
  public static List<Claim> candidates(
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
  public Snapshot snapshotFor(@Nonnull List<Claim> claims, @Nullable Set<String> platforms) {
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

  public static List<Entry> toEntries(
      @Nonnull List<Claim> claims, @Nullable Set<String> platforms) {
    return claims.stream()
        .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
        // A conflicted or withdrawn claim resolves like no claim.
        .filter(Claim::resolves)
        .map(
            c ->
                Entry.builder()
                    .platform(c.getPlatform())
                    .key(c.getKey())
                    .instance(c.getInstance())
                    .env(c.getEnv())
                    .state(c.getState())
                    .normalizerVersion(c.getNormalizerVersion())
                    .conflicts(
                        c.getResolution() == Resolution.RESOLVES_DISPUTED ? c.getConflicts() : null)
                    .build())
        .toList();
  }

  /**
   * Claims left out of the entries because recipes disagree on their instance, with who uses what,
   * so a consumer can report why a connection did not resolve instead of only that it did not.
   */
  public static List<ConflictedEntry> toConflicted(
      @Nonnull List<Claim> claims, @Nullable Set<String> platforms) {
    return claims.stream()
        .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
        .filter(c -> c.getResolution() == Resolution.CONFLICTED)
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

  /**
   * The claims an operator lists, each as GMS decides it, so no client keeps its own copy of the
   * resolution rules. {@code pipeline} keeps the claims that list it, holding or disagreeing.
   */
  public static ClaimListing listing(
      @Nonnull List<Claim> claims,
      @Nullable String pipeline,
      @Nullable Set<String> platforms,
      boolean complete) {
    return new ClaimListing(
        claims.stream()
            .filter(c -> pipeline == null || c.isListing(pipeline))
            .filter(c -> platforms == null || platforms.contains(c.getPlatform()))
            .map(
                c ->
                    ListedClaim.builder()
                        .urn(c.getUrn().toString())
                        .platform(c.getPlatform())
                        .namespace(c.getNamespace())
                        .instance(c.getInstance())
                        .env(c.getEnv())
                        .state(c.getState())
                        .origin(c.getOrigin())
                        .resolution(c.getResolution().name())
                        .claimedBy(c.getClaimedBy())
                        .conflicts(c.getConflicts())
                        .server(c.getServer())
                        .normalizerVersion(c.getNormalizerVersion())
                        .removed(c.isRemoved())
                        .build())
            .sorted(Comparator.comparing(ListedClaim::getUrn))
            .toList(),
        NORMALIZER_VERSION,
        complete);
  }

  /** A snapshot with no conflicted claims. */
  public static Snapshot buildSnapshot(@Nonnull List<Entry> unsorted, boolean complete) {
    return buildSnapshot(unsorted, List.of(), complete);
  }

  public static Snapshot buildSnapshot(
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
    // The version hashes the body it stands for, completeness included, so a 304 never answers
    // for a body that differs in any field.
    String canonical;
    try {
      canonical =
          CANONICAL_JSON.writeValueAsString(
              new HashedSnapshot(NORMALIZER_VERSION, complete, entries, conflicted));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Could not serialize the platform instance snapshot", e);
    }
    return Snapshot.builder()
        .version(ConnectionKeys.sha256Hex(canonical).substring(0, 16))
        .normalizerVersion(NORMALIZER_VERSION)
        .entries(entries)
        .conflicted(conflicted)
        .complete(complete)
        .build();
  }

  /** What the snapshot version hashes: the body without the version itself. */
  private record HashedSnapshot(
      int normalizerVersion,
      boolean complete,
      List<Entry> entries,
      List<ConflictedEntry> conflicted) {}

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
  public static class ClaimListing {
    List<ListedClaim> claims;

    /** The key rules version this server builds connection keys with. */
    int normalizerVersion;

    /** False unless the caller may read every claim, so claims may be missing. */
    boolean complete;
  }

  @Value
  @Builder
  public static class ListedClaim {
    String urn;
    String platform;
    @Nullable String namespace;

    /** Instance id, or null when the claim says no instance. */
    @Nullable String instance;

    @Nullable String env;

    /** ACTIVE, RETIRED or WITHDRAWN. */
    String state;

    /** CONNECTOR or MANUAL. */
    String origin;

    /** What consumers do with the claim: RESOLVES, RESOLVES_DISPUTED, CONFLICTED or WITHDRAWN. */
    String resolution;

    /** Pipelines that hold the claim. */
    List<String> claimedBy;

    /** Pipelines that reach the connection with another instance, or with none. */
    List<PlatformInstanceRegistryCache.Conflict> conflicts;

    /** Fingerprints of the server the claim names. */
    List<String> server;

    @Nullable Integer normalizerVersion;

    /** Soft-deleted: the registry does not serve it. */
    boolean removed;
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
