package com.linkedin.metadata.ingestion;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Optional;
import org.testng.annotations.Test;

/**
 * The matrix's top-level {@code individual-overrides} section: one version per deployment+source.
 */
public class IngestionCliVersionMatrixIndividualOverrideTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String SERVER_VERSION = "v1.9.0";
  private static final String SOURCE_URN = "urn:li:dataHubIngestionSource:recipe-a";

  private static final String MATRIX_JSON =
      "{"
          + "\"individual-overrides\": {"
          + "  \"deployment-a\": {"
          + "    \""
          + SOURCE_URN
          + "\": \"1.7.0.5\","
          + "    \"urn:li:dataHubIngestionSource:recipe-b\": \"bundled\","
          + "    \"urn:li:dataset:(urn:li:dataPlatform:mysql,db.table,PROD)\": \"1.0.0\","
          + "    \"recipe-c\": \"1.0.0\","
          + "    \"urn:li:dataHubIngestionSource:recipe-d\": \"not a version\""
          + "  },"
          + "  \"deployment-b\": \"not an object\""
          + "},"
          + "\"v1.9.0\": {\"snowflake\": {\"_default\": \"1.9.0\","
          + "  \"cohorts\": [{\"version\": \"1.8.0\", \"deployments\": [\"deployment-a\"]}]}}"
          + "}";

  private static IngestionCliVersionMatrix matrix() throws Exception {
    return IngestionCliVersionMatrixParser.parseMatrix(MAPPER.readTree(MATRIX_JSON));
  }

  private static IngestionCliVersionMatrixService service(String deploymentId) throws Exception {
    IngestionCliVersionMatrix matrix = matrix();
    IngestionCliVersionMatrixSource source =
        new IngestionCliVersionMatrixSource() {
          @Override
          public IngestionCliVersionMatrix getMatrix() {
            return matrix;
          }

          @Override
          public long getLastFetchedAtMillis() {
            return 1L;
          }
        };
    return new IngestionCliVersionMatrixService(source, SERVER_VERSION, deploymentId);
  }

  @Test
  public void testKeepsValidOverridesAndSkipsInvalidOnes() throws Exception {
    IngestionCliVersionMatrix matrix = matrix();

    assertEquals(matrix.getIndividualOverride("deployment-a", SOURCE_URN), "1.7.0.5");
    assertEquals(
        matrix.getIndividualOverride("deployment-a", "urn:li:dataHubIngestionSource:recipe-b"),
        "bundled");
    // Not an ingestion source URN, not a URN at all, and an invalid version are each dropped.
    assertNull(
        matrix.getIndividualOverride(
            "deployment-a", "urn:li:dataset:(urn:li:dataPlatform:mysql,db.table,PROD)"));
    assertNull(matrix.getIndividualOverride("deployment-a", "recipe-c"));
    assertNull(
        matrix.getIndividualOverride("deployment-a", "urn:li:dataHubIngestionSource:recipe-d"));
    // The section is not read as a server version, and the server entries are unaffected.
    assertEquals(matrix.size(), 1);
    assertNull(
        matrix.getEntriesForServer(IngestionCliVersionMatrixParser.INDIVIDUAL_OVERRIDES_FIELD));
    assertEquals(
        matrix
            .getEntriesForServer(SERVER_VERSION)
            .getConnectorEntry("snowflake")
            .getDefaultVersion(),
        "1.9.0");
  }

  @Test
  public void testResolvesOnlyForThisDeploymentAndSource() throws Exception {
    assertEquals(
        service("deployment-a").resolveIndividualOverride(SOURCE_URN), Optional.of("1.7.0.5"));

    assertTrue(service("deployment-b").resolveIndividualOverride(SOURCE_URN).isEmpty());
    assertTrue(service("").resolveIndividualOverride(SOURCE_URN).isEmpty());
    assertTrue(
        service("deployment-a")
            .resolveIndividualOverride("urn:li:dataHubIngestionSource:other")
            .isEmpty());
    assertTrue(service("deployment-a").resolveIndividualOverride(null).isEmpty());
  }

  @Test
  public void testOverrideDoesNotDependOnServerVersionOrConnector() throws Exception {
    IngestionCliVersionMatrix matrix = matrix();
    IngestionCliVersionMatrixService otherServer =
        new IngestionCliVersionMatrixService(
            new IngestionCliVersionMatrixSource() {
              @Override
              public IngestionCliVersionMatrix getMatrix() {
                return matrix;
              }

              @Override
              public long getLastFetchedAtMillis() {
                return 1L;
              }
            },
            "v2.0.0",
            "deployment-a");

    assertTrue(otherServer.resolveVersionWithSource("snowflake").isEmpty());
    assertEquals(otherServer.resolveIndividualOverride(SOURCE_URN), Optional.of("1.7.0.5"));
  }
}
