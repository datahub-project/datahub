package com.linkedin.metadata.connectionregistry;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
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

  @Test
  public void testNormalizeNamespaceMatchesSharedVectors() throws IOException {
    JsonNode namespaces = readVectors().get("namespaces");
    assertTrue(namespaces.size() > 0);
    for (JsonNode vector : namespaces) {
      assertEquals(
          ConnectionKeys.normalizeNamespace(
              vector.get("input").asText(), textOrNull(vector, "platform")),
          textOrNull(vector, "expected"),
          vector.toString());
    }
  }

  @Test
  public void testEveryFormConsumersSeeLandsOnAClaim() throws IOException {
    for (JsonNode account : readVectors().get("accounts")) {
      String platform = account.get("platform").asText();
      Set<String> claims = new HashSet<>();
      account.get("claims").forEach(claim -> claims.add(claim.asText()));
      for (JsonNode seen : account.get("seen")) {
        assertTrue(
            claims.contains(ConnectionKeys.normalizeNamespace(seen.asText(), platform)),
            account.get("name").asText() + ": " + seen.asText());
      }
    }
  }

  @Test
  public void testScopedKeyIsCaseInsensitiveAndFallsBackToUnscoped() {
    ConnectionKeys.ConnectionKey key =
        ConnectionKeys.connectionKey("postgres://PG.internal", null, "\"App\"");

    assertEquals(key.namespace(), "postgres://pg.internal:5432");
    assertEquals(key.scope(), "app");
    assertEquals(key.id(), "93a98ab5b874fc87740e7a353c4514dc56f974ce7036cb6ff621f848131b32a7");
    assertEquals(key.unscoped().scope(), null);
  }

  private static String textOrNull(JsonNode node, String field) {
    JsonNode value = node.get(field);
    return value == null || value.isNull() ? null : value.asText();
  }

  private static JsonNode readVectors() throws IOException {
    return new ObjectMapper().readTree(Files.readString(VECTORS));
  }
}
