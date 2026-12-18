package io.datahubproject.openapi.openlineage.config;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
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
}
