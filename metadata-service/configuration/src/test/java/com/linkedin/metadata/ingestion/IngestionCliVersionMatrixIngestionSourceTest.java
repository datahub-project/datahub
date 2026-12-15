package com.linkedin.metadata.ingestion;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.Test;

/**
 * Matrix cohorts narrowed to specific ingestion sources (recipes) with {@code ingestionSources}.
 */
public class IngestionCliVersionMatrixIngestionSourceTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String SERVER_VERSION = "v1.9.0";
  private static final String SOURCE_URN = "urn:li:dataHubIngestionSource:recipe-a";

  // The deployment-wide cohort comes first on purpose: a cohort narrowed to the run's source must
  // still win, because it is the more specific instruction.
  private static final String MATRIX_JSON =
      "{\"v1.9.0\": {\"snowflake\": {"
          + "\"_default\": \"1.9.0\","
          + "\"cohorts\": ["
          + "  {\"version\": \"1.8.0\", \"deployments\": [\"acme\"]},"
          + "  {\"version\": \"1.7.0.5\", \"deployments\": [\"acme\"],"
          + "   \"ingestionSources\": [\""
          + SOURCE_URN
          + "\", \"recipe-b\"]}"
          + "]}}}";

  private static IngestionCliVersionMatrixService service(String json, String deploymentId)
      throws Exception {
    IngestionCliVersionMatrix matrix =
        IngestionCliVersionMatrixParser.parseMatrix(MAPPER.readTree(json));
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
  public void testParsesSourcesAsIdsFromUrnsOrBareIds() throws Exception {
    ConnectorEntry snowflake =
        IngestionCliVersionMatrixParser.parseMatrix(MAPPER.readTree(MATRIX_JSON))
            .getEntriesForServer(SERVER_VERSION)
            .getConnectorEntry("snowflake");
    assertNotNull(snowflake);
    Cohort scoped = snowflake.getCohorts().get(1);
    assertEquals(scoped.getIngestionSourceIds(), Set.of("recipe-a", "recipe-b"));
    assertTrue(scoped.isIngestionSourceScoped());
  }

  @Test
  public void testSourceCohortWinsOverDeploymentCohort() throws Exception {
    IngestionCliVersionMatrixService svc = service(MATRIX_JSON, "acme");

    Optional<IngestionCliVersionMatrixService.MatrixResolution> bySource =
        svc.resolveVersionWithSource("snowflake", SOURCE_URN);
    assertEquals(bySource.get().getResolved(), "1.7.0.5");
    assertEquals(
        bySource.get().getSource(),
        IngestionCliVersionMatrixService.MatrixSourceLevel.INGESTION_SOURCE);

    // The bare id matches the same way as the URN.
    assertEquals(
        svc.resolveVersionWithSource("snowflake", "recipe-b").get().getResolved(), "1.7.0.5");
  }

  @Test
  public void testOtherSourcesAndRunsWithoutASourceUseTheDeploymentCohort() throws Exception {
    IngestionCliVersionMatrixService svc = service(MATRIX_JSON, "acme");

    assertEquals(
        svc.resolveVersionWithSource("snowflake", "urn:li:dataHubIngestionSource:other")
            .get()
            .getResolved(),
        "1.8.0");
    assertEquals(svc.resolveVersionWithSource("snowflake", null).get().getResolved(), "1.8.0");
    assertEquals(svc.resolveVersion("snowflake").get(), "1.8.0");
  }

  @Test
  public void testSourceCohortOnlyAppliesOnItsDeployments() throws Exception {
    IngestionCliVersionMatrixService svc = service(MATRIX_JSON, "other-deployment");

    Optional<IngestionCliVersionMatrixService.MatrixResolution> resolution =
        svc.resolveVersionWithSource("snowflake", SOURCE_URN);
    assertEquals(resolution.get().getResolved(), "1.9.0");
    assertEquals(
        resolution.get().getSource(),
        IngestionCliVersionMatrixService.MatrixSourceLevel.CONNECTOR_DEFAULT);
  }

  @Test
  public void testUnusableSourceListDropsTheCohortInsteadOfWideningIt() throws Exception {
    String json =
        "{\"v1.9.0\": {\"snowflake\": {"
            + "\"_default\": \"1.9.0\","
            + "\"cohorts\": ["
            + "  {\"version\": \"1.7.0.5\", \"deployments\": [\"acme\"], \"ingestionSources\": [42, \"  \"]},"
            + "  {\"version\": \"1.7.0.6\", \"deployments\": [\"acme\"], \"ingestionSources\": \"recipe-a\"}"
            + "]}}}";
    IngestionCliVersionMatrixService svc = service(json, "acme");

    assertEquals(
        svc.resolveVersionWithSource("snowflake", SOURCE_URN).get().getResolved(), "1.9.0");
    assertEquals(svc.resolveVersionWithSource("snowflake", null).get().getResolved(), "1.9.0");
  }
}
