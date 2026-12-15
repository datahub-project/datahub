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

  private static final Path PLATFORMS =
      Path.of(
          "../metadata-ingestion/src/datahub/ingestion/connection_registry/connection_platforms.json");

  @Test
  public void testNormalizerVersionMatchesSharedFiles() throws IOException {
    assertEquals(
        ConnectionKeys.NORMALIZER_VERSION, readJson(VECTORS).get("normalizerVersion").asInt());
    assertEquals(
        ConnectionKeys.NORMALIZER_VERSION, readJson(PLATFORMS).get("normalizerVersion").asInt());
  }

  @Test
  public void testConnectionIdMatchesSharedVectors() throws IOException {
    JsonNode keys = readJson(VECTORS).get("keys");
    assertTrue(keys.size() > 0);
    for (JsonNode key : keys) {
      assertEquals(
          ConnectionKeys.connectionId(key.get("platform").asText(), key.get("namespace").asText()),
          key.get("id").asText(),
          key.toString());
    }
  }

  private static JsonNode readJson(Path path) throws IOException {
    return new ObjectMapper().readTree(Files.readString(path));
  }
}
