package com.linkedin.metadata.connectionregistry;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.testng.annotations.Test;

public class ConnectionKeysTest {

  /**
   * The normalizer's spec, owned by metadata-ingestion. A change to it reruns this test: it is a
   * Gradle input of li-utils' tests and listed in the CI backend path filter.
   */
  private static final Path VECTORS =
      Path.of("../metadata-ingestion/tests/unit/connection_registry/namespace_test_vectors.json");

  @Test
  public void testNormalizerVersionMatchesSharedVectors() throws IOException {
    assertEquals(ConnectionKeys.NORMALIZER_VERSION, readVectors().get("normalizerVersion").asInt());
  }

  @Test
  public void testConnectionIdMatchesSharedVectors() throws IOException {
    JsonNode keys = readVectors().get("keys");
    assertTrue(keys.size() > 0);
    for (JsonNode key : keys) {
      JsonNode scope = key.get("scope");
      assertEquals(
          ConnectionKeys.connectionId(
              key.get("platform").asText(),
              key.get("namespace").asText(),
              scope == null ? null : scope.asText()),
          key.get("id").asText(),
          key.toString());
    }
  }

  private static JsonNode readVectors() throws IOException {
    return new ObjectMapper().readTree(Files.readString(VECTORS));
  }
}
