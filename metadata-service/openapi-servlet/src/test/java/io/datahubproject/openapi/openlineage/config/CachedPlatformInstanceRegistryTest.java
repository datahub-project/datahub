package io.datahubproject.openapi.openlineage.config;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry.Claim;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.testng.annotations.Test;

public class CachedPlatformInstanceRegistryTest {

  private static PlatformInstanceRegistryCache.Claim claim(String namespace, String instance) {
    String id = ConnectionKeys.connectionKey(namespace, null).id();
    return PlatformInstanceRegistryCache.Claim.builder()
        .urn(UrnUtils.getUrn("urn:li:dataPlatformConnection:" + id))
        .platform("postgres")
        .instance(instance)
        .env("PROD")
        .claimedBy(List.of())
        .build();
  }

  @Test
  public void testLookupFollowsTheCacheAcrossRefreshes() {
    PlatformInstanceRegistryCache cache = mock(PlatformInstanceRegistryCache.class);
    AtomicReference<List<PlatformInstanceRegistryCache.Claim>> current =
        new AtomicReference<>(List.of(claim("postgres://pg.internal:5432", "pg_core")));
    when(cache.getClaims()).thenAnswer(invocation -> current.get());
    CachedPlatformInstanceRegistry registry = new CachedPlatformInstanceRegistry(cache);

    assertEquals(
        registry.lookup("postgres://pg.internal", "postgres"),
        Optional.of(new Claim("pg_core", "PROD")));

    current.set(List.of(claim("postgres://pg.internal:5432", "pg_moved")));
    assertEquals(
        registry.lookup("postgres://pg.internal", "postgres").get().instance(), "pg_moved");
    assertTrue(registry.lookup("postgres://other.internal", "postgres").isEmpty());
  }

  @Test
  public void testAWithdrawnClaimResolvesLikeNoClaim() {
    PlatformInstanceRegistryCache cache = mock(PlatformInstanceRegistryCache.class);
    String id = ConnectionKeys.connectionKey("postgres://pg.internal:5432", null).id();
    PlatformInstanceRegistryCache.Claim withdrawn =
        PlatformInstanceRegistryCache.Claim.builder()
            .urn(UrnUtils.getUrn("urn:li:dataPlatformConnection:" + id))
            .platform("postgres")
            .state("RETIRED")
            .claimedBy(List.of())
            .build();
    when(cache.getClaims()).thenReturn(List.of(withdrawn));

    assertTrue(
        new CachedPlatformInstanceRegistry(cache)
            .lookup("postgres://pg.internal", "postgres")
            .isEmpty());
  }

  @Test
  public void testAConflictedClaimResolvesLikeNoClaim() {
    PlatformInstanceRegistryCache cache = mock(PlatformInstanceRegistryCache.class);
    PlatformInstanceRegistryCache.Claim conflicted =
        claim("postgres://pg.internal:5432", "pg_core").toBuilder().conflicted(true).build();
    when(cache.getClaims()).thenReturn(List.of(conflicted));

    assertTrue(
        new CachedPlatformInstanceRegistry(cache)
            .lookup("postgres://pg.internal", "postgres")
            .isEmpty());
  }
}
