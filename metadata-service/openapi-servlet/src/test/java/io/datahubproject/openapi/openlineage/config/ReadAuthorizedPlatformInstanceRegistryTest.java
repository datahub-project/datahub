package io.datahubproject.openapi.openlineage.config;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.connectionregistry.ConnectionClaim;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.connectionregistry.ConnectionKeys.ConnectionKey;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import java.util.List;
import org.testng.annotations.Test;

public class ReadAuthorizedPlatformInstanceRegistryTest {

  private static final PlatformInstanceRegistry CONFLICTED =
      new PlatformInstanceRegistry() {
        @Override
        public Claim get(String platform, String connectionId) {
          return null;
        }

        @Override
        public String conflict(String platform, String connectionId) {
          return "recipes disagree on its platform instance (analytics uses pg_core)";
        }
      };

  @Test
  public void testASenderWhoCanReadTheConnectionGetsTheReason() {
    assertEquals(
        new ReadAuthorizedPlatformInstanceRegistry(CONFLICTED, urn -> true)
            .conflict("postgres", "abc"),
        "recipes disagree on its platform instance (analytics uses pg_core)");
  }

  @Test
  public void testASenderWhoCannotReadTheConnectionGetsNothing() {
    // The reason names pipelines and instances, so it is as private as the claim itself.
    assertNull(
        new ReadAuthorizedPlatformInstanceRegistry(CONFLICTED, urn -> false)
            .conflict("postgres", "abc"));
  }

  @Test
  public void testEveryRequestWarnsUnderTheSharedRegistry() {
    // A wrapper is made per request; warnings are deduplicated per reporting scope, so a scope
    // per wrapper would warn again on every event.
    PlatformInstanceRegistry first =
        new ReadAuthorizedPlatformInstanceRegistry(CONFLICTED, urn -> true);
    PlatformInstanceRegistry second =
        new ReadAuthorizedPlatformInstanceRegistry(CONFLICTED, urn -> false);

    assertSame(first.reportingScope(), CONFLICTED);
    assertSame(second.reportingScope(), CONFLICTED);
  }

  @Test
  public void testASenderMustReadEveryConnectionAnAnswerComesFrom() {
    PlatformInstanceRegistry twoConnections =
        new PlatformInstanceRegistry() {
          @Override
          public Claim get(String platform, String connectionId) {
            return new Claim("pg_core", "PROD");
          }

          @Override
          public String conflict(String platform, String connectionId) {
            return "analytics uses pg_core";
          }

          @Override
          public List<String> requiredReads(String platform, String connectionId) {
            return List.of(connectionId, "behind-it");
          }
        };
    PlatformInstanceRegistry onlyTheAddress =
        new ReadAuthorizedPlatformInstanceRegistry(
            twoConnections, urn -> !urn.getId().equals("behind-it"));
    PlatformInstanceRegistry both =
        new ReadAuthorizedPlatformInstanceRegistry(twoConnections, urn -> true);

    assertNull(onlyTheAddress.get("postgres", "abc"));
    assertNull(onlyTheAddress.conflict("postgres", "abc"));
    assertEquals(both.get("postgres", "abc").instance(), "pg_core");
  }

  @Test
  public void testAServerListResolvesOnlyWhenTheSenderCanReadEveryServer() {
    ConnectionKey list = ConnectionKeys.connectionKey("kafka://b1:9092,b2:9092", "kafka");
    String b1 = ConnectionKeys.connectionKey("kafka://b1:9092", "kafka").id();
    String b2 = ConnectionKeys.connectionKey("kafka://b2:9092", "kafka").id();
    for (boolean secondIsOff : new boolean[] {true, false}) {
      PlatformInstanceRegistry registry =
          new PlatformInstanceRegistry() {
            @Override
            public Claim get(String platform, String connectionId) {
              return connectionId.equals(b1) ? new Claim("kafka_core", "PROD") : null;
            }

            @Override
            public String conflict(String platform, String connectionId) {
              return secondIsOff && connectionId.equals(b2) ? "x uses kafka_x" : null;
            }
          };

      PlatformInstanceRegistry onlyTheFirst =
          new ReadAuthorizedPlatformInstanceRegistry(registry, urn -> urn.getId().equals(b1));
      // The same answer whether the second server is off or unclaimed: a difference would tell
      // the sender that a claim it may not read exists.
      assertNull(onlyTheFirst.claimFor(list));
      assertNull(onlyTheFirst.conflictFor(list));
    }
  }

  @Test
  public void testASenderWhoCanReadEveryServerResolvesAListWithAnUnclaimedOne() {
    ConnectionKey list = ConnectionKeys.connectionKey("kafka://b1:9092,b2:9092", "kafka");
    String b1 = ConnectionKeys.connectionKey("kafka://b1:9092", "kafka").id();
    PlatformInstanceRegistry registry =
        (platform, connectionId) ->
            connectionId.equals(b1)
                ? new PlatformInstanceRegistry.Claim("kafka_core", "PROD")
                : null;
    // The list itself is an address nobody has to be granted: only its servers count.
    assertEquals(
        new ReadAuthorizedPlatformInstanceRegistry(registry, urn -> !urn.getId().equals(list.id()))
            .claimFor(list)
            .instance(),
        "kafka_core");
  }

  @Test
  public void testAnAliasResolvesOnlyForASenderWhoCanReadItsTarget() {
    String aliasId = ConnectionKeys.connectionKey("postgres://pg-lb.internal:5432", null).id();
    String targetId = ConnectionKeys.connectionKey("postgres://pg.internal:5432", null).id();
    Urn target = UrnUtils.getUrn("urn:li:dataPlatformConnection:" + targetId);
    PlatformInstanceRegistryCache cache = mock(PlatformInstanceRegistryCache.class);
    when(cache.getClaims())
        .thenReturn(
            List.of(
                ConnectionClaim.builder()
                    .urn(UrnUtils.getUrn("urn:li:dataPlatformConnection:" + aliasId))
                    .platform("postgres")
                    .instance("pg_core")
                    .env("PROD")
                    .claimedBy(List.of())
                    .aliasOf(target)
                    .build()));
    PlatformInstanceRegistry registry = new CachedPlatformInstanceRegistry(cache);

    assertNotNull(
        new ReadAuthorizedPlatformInstanceRegistry(registry, urn -> true).get("postgres", aliasId));
    assertNull(
        new ReadAuthorizedPlatformInstanceRegistry(registry, urn -> !urn.equals(target))
            .get("postgres", aliasId));
  }
}
