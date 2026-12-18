package io.datahubproject.openapi.openlineage.config;

import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import io.datahubproject.openlineage.registry.SnapshotPlatformInstanceRegistry;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The registry for OpenLineage events GMS receives: read from the in-process claim cache, so a
 * lookup costs no storage call. The index is rebuilt only when the cache refreshes.
 */
public class CachedPlatformInstanceRegistry implements PlatformInstanceRegistry {

  private final PlatformInstanceRegistryCache cache;
  private volatile Index index = new Index(List.of(), Map.of(), Map.of());

  public CachedPlatformInstanceRegistry(@Nonnull PlatformInstanceRegistryCache cache) {
    this.cache = cache;
  }

  @Nullable
  @Override
  public Claim get(@Nonnull String platform, @Nonnull String connectionId) {
    return currentIndex()
        .claims
        .get(SnapshotPlatformInstanceRegistry.index(platform, connectionId));
  }

  @Nullable
  @Override
  public String conflict(@Nonnull String platform, @Nonnull String connectionId) {
    return currentIndex()
        .conflicts
        .get(SnapshotPlatformInstanceRegistry.index(platform, connectionId));
  }

  private Index currentIndex() {
    List<PlatformInstanceRegistryCache.Claim> claims = cache.getClaims();
    Index current = index;
    // The cache swaps in a new list on every refresh, so identity says whether it changed.
    if (current.source != claims) {
      Map<String, Claim> byKey = new HashMap<>();
      Map<String, String> conflicts = new HashMap<>();
      for (PlatformInstanceRegistryCache.Claim claim : claims) {
        String key = SnapshotPlatformInstanceRegistry.index(claim.getPlatform(), claim.getKey());
        // A conflicted claim is left out of /snapshot's entries too: events from that server build
        // their URNs as if no claim existed, and the reason is kept so it can be reported.
        if (claim.isConflicted()) {
          conflicts.put(
              key,
              SnapshotPlatformInstanceRegistry.describeConflict(
                  claim.getInstance(), claim.getClaimedBy(), uses(claim)));
          continue;
        }
        if (SnapshotPlatformInstanceRegistry.isWithdrawn(claim.getState(), claim.getInstance())) {
          continue;
        }
        String disputed =
            claim.isDisputed()
                ? SnapshotPlatformInstanceRegistry.describeDisputed(
                    claim.getInstance(), uses(claim))
                : null;
        byKey.put(key, new Claim(claim.getInstance(), claim.getEnv(), disputed));
      }
      current = new Index(claims, byKey, conflicts);
      index = current;
    }
    return current;
  }

  private static List<SnapshotPlatformInstanceRegistry.PipelineUse> uses(
      PlatformInstanceRegistryCache.Claim claim) {
    return claim.getConflicts().stream()
        .map(
            c -> new SnapshotPlatformInstanceRegistry.PipelineUse(c.getPipeline(), c.getInstance()))
        .toList();
  }

  private record Index(
      List<PlatformInstanceRegistryCache.Claim> source,
      Map<String, Claim> claims,
      Map<String, String> conflicts) {}
}
