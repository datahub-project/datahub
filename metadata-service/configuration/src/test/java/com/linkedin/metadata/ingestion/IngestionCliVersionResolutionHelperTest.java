package com.linkedin.metadata.ingestion;

import static org.mockito.ArgumentMatchers.any;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.execution.CliVersionSource;
import com.linkedin.ingestion.DataHubIngestionSourceInfo;
import com.linkedin.ingestion.DataHubIngestionSourceSource;
import com.linkedin.ingestion.DataHubIngestionSourceSourceType;
import com.linkedin.metadata.config.CliVersionMatrixConfiguration;
import com.linkedin.metadata.config.IngestionConfiguration;
import java.util.Optional;
import org.mockito.Mockito;
import org.testng.annotations.Test;

/**
 * Focused unit tests for {@link IngestionCliVersionResolutionHelper}.
 *
 * <p>Covers the precedence ladder (source config override &gt; matrix cohort &gt; matrix connector
 * default &gt; application default) and the per-source normalization contract (null, empty, and
 * whitespace-only strings all fall through to the next tier). The whitespace case matters because
 * bootstrap YAML templating renders {@code version: "{{ config.version }}"} as three spaces when
 * the source has no version pin — forwarding that verbatim to the executor would silently pin to
 * the bundled CLI rather than the configured default.
 *
 * <p>The matrix service is always a wired Spring bean in production, so these tests pass a mock
 * (rather than {@code null}); the GMS server version stamped on the audit record is read from
 * {@link IngestionCliVersionMatrixService#getServerVersion()}.
 */
public class IngestionCliVersionResolutionHelperTest {

  private static final String DEFAULT_CLI = "0.14.0";
  private static final String SERVER_VERSION = "1.3.1.4";

  /**
   * A matrix service mock that reports {@link #SERVER_VERSION}, has loaded a matrix, and resolves
   * nothing by default.
   */
  private static IngestionCliVersionMatrixService matrixService() {
    IngestionCliVersionMatrixService svc = Mockito.mock(IngestionCliVersionMatrixService.class);
    Mockito.when(svc.getServerVersion()).thenReturn(SERVER_VERSION);
    Mockito.when(svc.hasLoadedMatrix()).thenReturn(true);
    return svc;
  }

  private static IngestionCliVersionMatrixService matrixServiceWithCohort(String version) {
    IngestionCliVersionMatrixService svc = matrixService();
    Mockito.when(svc.resolveVersionWithSource("snowflake"))
        .thenReturn(
            Optional.of(
                new IngestionCliVersionMatrixService.MatrixResolution(
                    version, IngestionCliVersionMatrixService.MatrixSourceLevel.COHORT)));
    return svc;
  }

  @Test
  public void testPerSourceVersionWins() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "0.13.5", "snowflake", matrixService(), DEFAULT_CLI);

    assertEquals(result.getVersion(), "0.13.5");
    assertEquals(result.getStamp().getSource(), CliVersionSource.SOURCE_CONFIG_OVERRIDE);
    assertEquals(result.getStamp().getServerVersion(), SERVER_VERSION);
  }

  @Test
  public void testPerSourceWhitespaceIsTrimmed() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "  0.13.5  ", "snowflake", matrixService(), DEFAULT_CLI);

    assertEquals(result.getVersion(), "0.13.5");
    assertEquals(result.getStamp().getSource(), CliVersionSource.SOURCE_CONFIG_OVERRIDE);
  }

  @Test
  public void testPerSourceNullFallsThroughToDefault() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(null, null, matrixService(), DEFAULT_CLI);

    assertEquals(result.getVersion(), DEFAULT_CLI);
    assertEquals(result.getStamp().getSource(), CliVersionSource.APPLICATION_DEFAULT);
  }

  @Test
  public void testPerSourceEmptyFallsThroughToDefault() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve("", null, matrixService(), DEFAULT_CLI);

    assertEquals(result.getVersion(), DEFAULT_CLI);
    assertEquals(result.getStamp().getSource(), CliVersionSource.APPLICATION_DEFAULT);
  }

  @Test
  public void testPerSourceWhitespaceOnlyFallsThroughToDefault() {
    // A bootstrap YAML field rendered through Mustache as `version: "   "` (3 spaces, what we get
    // when the source has no version pin) must be treated as "unset" — otherwise we'd forward the
    // blank string to the executor, which would silently use its bundled CLI rather than the
    // configured application default.
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve("   ", null, matrixService(), DEFAULT_CLI);

    assertEquals(result.getVersion(), DEFAULT_CLI);
    assertEquals(result.getStamp().getSource(), CliVersionSource.APPLICATION_DEFAULT);
  }

  @Test
  public void testMatrixConnectorDefaultWinsOverApplicationDefault() {
    IngestionCliVersionMatrixService matrixService = matrixService();
    Mockito.when(matrixService.resolveVersionWithSource("snowflake"))
        .thenReturn(
            Optional.of(
                new IngestionCliVersionMatrixService.MatrixResolution(
                    "0.13.5",
                    IngestionCliVersionMatrixService.MatrixSourceLevel.CONNECTOR_DEFAULT)));

    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(null, "snowflake", matrixService, DEFAULT_CLI);

    assertEquals(result.getVersion(), "0.13.5");
    assertEquals(result.getStamp().getSource(), CliVersionSource.MATRIX_CONNECTOR_DEFAULT);
  }

  @Test
  public void testMatrixCohortWinsOverConnectorDefault() {
    IngestionCliVersionMatrixService matrixService = matrixService();
    Mockito.when(matrixService.resolveVersionWithSource("snowflake"))
        .thenReturn(
            Optional.of(
                new IngestionCliVersionMatrixService.MatrixResolution(
                    "0.13.6", IngestionCliVersionMatrixService.MatrixSourceLevel.COHORT)));

    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(null, "snowflake", matrixService, DEFAULT_CLI);

    assertEquals(result.getVersion(), "0.13.6");
    assertEquals(result.getStamp().getSource(), CliVersionSource.MATRIX_COHORT);
  }

  @Test
  public void testNullConnectorTypeSkipsMatrix() {
    // A malformed test-connection recipe produces a null connector type; we must skip the matrix
    // and fall through to the application default rather than throwing.
    IngestionCliVersionMatrixService matrixService = matrixService();

    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(null, null, matrixService, DEFAULT_CLI);

    assertEquals(result.getVersion(), DEFAULT_CLI);
    assertEquals(result.getStamp().getSource(), CliVersionSource.APPLICATION_DEFAULT);
    // The matrix is never consulted when the connector type is unknown (getServerVersion is still
    // read for the audit stamp, so we assert specifically on the resolution call).
    Mockito.verify(matrixService, Mockito.never()).resolveVersionWithSource(any());
  }

  @Test
  public void testNullDefaultStillReturnsStamp() {
    // OSS misconfiguration (defaultCliVersion not set) — we still emit a deterministic stamp so
    // forensic queries see a definite answer rather than a missing field.
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(null, null, matrixService(), null);

    assertEquals(result.getVersion(), "");
    assertNotNull(result.getStamp());
    assertEquals(result.getStamp().getSource(), CliVersionSource.APPLICATION_DEFAULT);
  }

  @Test
  public void testIgnoredSourceVersionFallsThroughToMatrix() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "0.13.5", "snowflake", matrixServiceWithCohort("1.8.0"), DEFAULT_CLI, false);

    assertEquals(result.getVersion(), "1.8.0");
    assertEquals(result.getStamp().getSource(), CliVersionSource.MATRIX_COHORT);
    assertEquals(result.getIgnoredSourceVersion(), "0.13.5");
    assertEquals(result.getStamp().getIgnoredSourceVersion(), "0.13.5");
  }

  @Test
  public void testBundledIsKeptWhenSourceVersionsAreIgnored() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "bundled", "snowflake", matrixServiceWithCohort("1.8.0"), DEFAULT_CLI, false);

    assertEquals(result.getVersion(), "bundled");
    assertEquals(result.getStamp().getSource(), CliVersionSource.SOURCE_CONFIG_OVERRIDE);
    assertNull(result.getIgnoredSourceVersion());
    assertFalse(result.getStamp().hasIgnoredSourceVersion());
  }

  @Test
  public void testSourceVersionKeptUntilAMatrixLoads() {
    IngestionCliVersionMatrixService notLoaded = matrixService();
    Mockito.when(notLoaded.hasLoadedMatrix()).thenReturn(false);

    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "0.13.5", "snowflake", notLoaded, DEFAULT_CLI, false);

    assertEquals(result.getVersion(), "0.13.5");
    assertEquals(result.getStamp().getSource(), CliVersionSource.SOURCE_CONFIG_OVERRIDE);
    assertNull(result.getIgnoredSourceVersion());
  }

  @Test
  public void testIgnoredSourceVersionFallsThroughToApplicationDefault() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "0.13.5", "snowflake", matrixService(), DEFAULT_CLI, false);

    assertEquals(result.getVersion(), DEFAULT_CLI);
    assertEquals(result.getStamp().getSource(), CliVersionSource.APPLICATION_DEFAULT);
    assertEquals(result.getIgnoredSourceVersion(), "0.13.5");
    assertEquals(result.getStamp().getIgnoredSourceVersion(), "0.13.5");
  }

  @Test
  public void testNothingIgnoredWhenTheSourceHasNoVersion() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "   ", "snowflake", matrixService(), DEFAULT_CLI, false);

    assertEquals(result.getVersion(), DEFAULT_CLI);
    assertNull(result.getIgnoredSourceVersion());
  }

  private static IngestionConfiguration ingestionConfiguration(boolean ignoreSourceVersion) {
    CliVersionMatrixConfiguration matrix = new CliVersionMatrixConfiguration();
    matrix.setIgnoreSourceVersion(ignoreSourceVersion);
    IngestionConfiguration configuration = new IngestionConfiguration();
    configuration.setCliVersionMatrix(matrix);
    return configuration;
  }

  @Test
  public void testSourceVersionHonoredUnlessConfiguredOtherwise() {
    DataHubIngestionSourceInfo userSource = new DataHubIngestionSourceInfo();

    assertTrue(IngestionCliVersionResolutionHelper.honorsSourceVersion(null, userSource));
    assertTrue(
        IngestionCliVersionResolutionHelper.honorsSourceVersion(
            new IngestionConfiguration(), userSource));
    assertTrue(
        IngestionCliVersionResolutionHelper.honorsSourceVersion(
            ingestionConfiguration(false), userSource));
    assertFalse(
        IngestionCliVersionResolutionHelper.honorsSourceVersion(
            ingestionConfiguration(true), userSource));
    assertFalse(
        IngestionCliVersionResolutionHelper.honorsSourceVersion(
            ingestionConfiguration(true), null));
  }

  @Test
  public void testSystemSourcesKeepTheirVersion() {
    DataHubIngestionSourceInfo systemSource =
        new DataHubIngestionSourceInfo()
            .setSource(
                new DataHubIngestionSourceSource()
                    .setType(DataHubIngestionSourceSourceType.SYSTEM));

    assertTrue(
        IngestionCliVersionResolutionHelper.honorsSourceVersion(
            ingestionConfiguration(true), systemSource));
  }

  private static final String SOURCE_URN = "urn:li:dataHubIngestionSource:recipe-a";

  private static IngestionCliVersionMatrixService matrixServiceWithOverride(String version) {
    IngestionCliVersionMatrixService svc = matrixServiceWithCohort("1.8.0");
    Mockito.when(svc.resolveIndividualOverride(SOURCE_URN)).thenReturn(Optional.of(version));
    return svc;
  }

  @Test
  public void testIndividualOverrideBeatsCohortAndIsStampedAsSuch() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            null, "snowflake", SOURCE_URN, matrixServiceWithOverride("1.7.0.5"), DEFAULT_CLI, true);

    assertEquals(result.getVersion(), "1.7.0.5");
    assertEquals(result.getStamp().getSource(), CliVersionSource.MATRIX_INDIVIDUAL_OVERRIDE);
  }

  @Test
  public void testSourceVersionBeatsIndividualOverrideWhileHonored() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "0.13.5",
            "snowflake",
            SOURCE_URN,
            matrixServiceWithOverride("1.7.0.5"),
            DEFAULT_CLI,
            true);

    assertEquals(result.getVersion(), "0.13.5");
    assertEquals(result.getStamp().getSource(), CliVersionSource.SOURCE_CONFIG_OVERRIDE);
  }

  @Test
  public void testIndividualOverrideBeatsBundledWhenSourceVersionsAreIgnored() {
    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "bundled",
            "snowflake",
            SOURCE_URN,
            matrixServiceWithOverride("1.7.0.5"),
            DEFAULT_CLI,
            false);

    assertEquals(result.getVersion(), "1.7.0.5");
    assertEquals(result.getStamp().getSource(), CliVersionSource.MATRIX_INDIVIDUAL_OVERRIDE);
    assertEquals(result.getStamp().getIgnoredSourceVersion(), "bundled");
  }

  @Test
  public void testBundledBeatsCohortWhenNoIndividualOverride() {
    IngestionCliVersionMatrixService matrixService = matrixServiceWithCohort("1.8.0");
    Mockito.when(matrixService.resolveIndividualOverride(SOURCE_URN)).thenReturn(Optional.empty());

    IngestionCliVersionResolutionHelper.Result result =
        IngestionCliVersionResolutionHelper.resolve(
            "bundled", "snowflake", SOURCE_URN, matrixService, DEFAULT_CLI, false);

    assertEquals(result.getVersion(), "bundled");
    assertEquals(result.getStamp().getSource(), CliVersionSource.SOURCE_CONFIG_OVERRIDE);
  }
}
