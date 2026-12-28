package com.linkedin.metadata.connectionregistry;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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

  @Test
  public void testNormalizeNamespaceMatchesSharedVectors() throws IOException {
    JsonNode namespaces = readJson(VECTORS).get("namespaces");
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
  public void testTheJavaNormalizerMatchesThePythonOneOnTheGeneratedCorpus() throws IOException {
    // Written by metadata-ingestion/tests/unit/connection_registry/normalizer_corpus.py from
    // the Python normalizer's output, so any input where the two disagree fails here.
    JsonNode corpus =
        readJson(
            Path.of("../metadata-ingestion/tests/unit/connection_registry/normalizer_corpus.json"));
    List<String> mismatches = new ArrayList<>();
    for (JsonNode vector : corpus) {
      String actual =
          ConnectionKeys.normalizeNamespace(
              vector.get("input").asText(), textOrNull(vector, "platform"));
      String expected = textOrNull(vector, "expected");
      if (!java.util.Objects.equals(actual, expected)) {
        mismatches.add(vector + " -> java " + actual);
      }
    }
    assertTrue(mismatches.isEmpty(), mismatches.size() + " mismatches: " + mismatches);
  }

  @Test
  public void testEveryFormConsumersSeeLandsOnAClaim() throws IOException {
    for (JsonNode account : readJson(VECTORS).get("accounts")) {
      String platform = account.get("platform").asText();
      Set<String> claims = new HashSet<>();
      account.get("claims").forEach(claim -> claims.add(claim.asText()));
      // A claim must already be canonical, or a consumer's normalized form could never match it.
      for (String claim : claims) {
        assertEquals(ConnectionKeys.normalizeNamespace(claim, platform), claim, claim);
      }
      for (JsonNode seen : account.get("seen")) {
        assertTrue(
            claims.contains(ConnectionKeys.normalizeNamespace(seen.asText(), platform)),
            account.get("name").asText() + ": " + seen.asText());
      }
    }
  }

  @Test
  public void testEveryDatabaseOnAServerSharesItsKey() {
    // A platform instance is the server; dataset names already tell its databases apart.
    ConnectionKeys.ConnectionKey app =
        ConnectionKeys.connectionKey("jdbc:postgresql://pg.internal:5432/app", null);
    ConnectionKeys.ConnectionKey billing =
        ConnectionKeys.connectionKey("jdbc:postgresql://pg.internal:5432/billing", null);
    ConnectionKeys.ConnectionKey server = ConnectionKeys.connectionKey("PG.internal", "postgres");

    assertEquals(app, billing);
    assertEquals(app, server);
    assertEquals(app.id(), ConnectionKeys.connectionId("postgres", "postgres://pg.internal:5432"));
  }

  @Test
  public void testAddressesTooLongToReadGetNoKeyRatherThanAnError() {
    assertNull(
        ConnectionKeys.normalizeNamespace("mysql://db.example.com:" + "9".repeat(5000), null));
    assertNull(
        ConnectionKeys.normalizeNamespace(
            "sqlserver://db.example.com;portNumber=" + "9".repeat(5000), null));
    // A long braced value once overflowed the stack in the property pattern.
    assertEquals(
        ConnectionKeys.normalizeNamespace(
            "sqlserver://db.example.com;password={" + "a".repeat(100_000) + "}", null),
        "mssql://db.example.com:1433");
  }

  private static String textOrNull(JsonNode node, String field) {
    JsonNode value = node.get(field);
    return value == null || value.isNull() ? null : value.asText();
  }

  private static JsonNode readJson(Path path) throws IOException {
    return new ObjectMapper().readTree(Files.readString(path));
  }

  /** Addresses reach GMS in OpenLineage events, so a long one must not cost quadratic time. */
  @Test(timeOut = 5000)
  public void testLongAddressesAreReadInLinearTime() {
    assertNull(ConnectionKeys.normalizeNamespace("mysql://" + "@".repeat(1_000_000), "mysql"));
    assertEquals(
        ConnectionKeys.normalizeNamespace(
            "db.example.com;" + "/user=".repeat(200_000) + "@", "postgres"),
        "postgres://db.example.com:5432");
  }
}
