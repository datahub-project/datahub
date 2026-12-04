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
    String id = ConnectionKeys.connectionKey(namespace, null, null).id();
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
        registry.lookup("postgres://pg.internal", "postgres", "app"),
        Optional.of(new Claim("pg_core", "PROD")));

    current.set(List.of(claim("postgres://pg.internal:5432", "pg_moved")));
    assertEquals(
        registry.lookup("postgres://pg.internal", "postgres", "app").get().instance(), "pg_moved");
    assertTrue(registry.lookup("postgres://other.internal", "postgres", null).isEmpty());
  }
}
