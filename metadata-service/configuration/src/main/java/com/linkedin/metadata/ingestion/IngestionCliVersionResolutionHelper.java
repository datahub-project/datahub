package com.linkedin.metadata.ingestion;

import com.linkedin.execution.CliVersionAudit;
import com.linkedin.execution.CliVersionSource;
import com.linkedin.ingestion.DataHubIngestionSourceInfo;
import com.linkedin.ingestion.DataHubIngestionSourceSourceType;
import com.linkedin.metadata.config.CliVersionMatrixConfiguration;
import com.linkedin.metadata.config.IngestionConfiguration;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Centralizes the CLI-version resolution logic shared by the three execution-request creation paths
 * (manual trigger, scheduled trigger, test connection).
 *
 * <p>Produces a {@link Result} carrying two distinct pieces:
 *
 * <ul>
 *   <li>{@code version}: the plain CLI version string the executor will install (written to {@code
 *       args.version} on the ExecutionRequestInput aspect).
 *   <li>{@code stamp}: a structured {@link CliVersionAudit} record describing HOW the version was
 *       chosen — written to the {@code cliVersionAudit} field on the same aspect.
 * </ul>
 *
 * <p>The two pieces intentionally don't duplicate each other: the version string lives only in
 * {@code args.version}, and the stamp captures only the audit fields (source tier, GMS server
 * version). Post-hoc forensics queries both via JSON paths on {@code metadata_aspect_v2}.
 *
 * <p>Resolution priority (top wins):
 *
 * <ol>
 *   <li>Source-config explicit override on {@code DataHubIngestionSourceConfig.version}, unless the
 *       caller passes {@code honorSourceVersion = false} (see {@link #honorsSourceVersion})
 *   <li>Matrix cohort match — first cohort whose {@code deployments} list contains this
 *       deployment's id
 *   <li>Matrix connector default — the connector's {@code _default} entry
 *   <li>Application default — {@code defaultCliVersion} from application.yaml
 * </ol>
 */
public final class IngestionCliVersionResolutionHelper {

  private IngestionCliVersionResolutionHelper() {}

  /**
   * Resolve a CLI version for an ingestion or test-connection request.
   *
   * @param explicitVersion the per-source version from {@code config.version}, or {@code null} /
   *     empty if unset
   * @param connectorType the source-type string from the recipe (e.g. {@code "snowflake"}), or
   *     {@code null} if not derivable (e.g. malformed test-connection recipe)
   * @param matrixService the version-matrix service (always wired as a Spring bean — a {@link
   *     NoOpIngestionCliVersionMatrixSource}-backed instance when no matrix backend is configured).
   *     The GMS server version stamped on the audit record is read from {@link
   *     IngestionCliVersionMatrixService#getServerVersion()}.
   * @param defaultCliVersion the application-wide fallback from {@code IngestionConfiguration}
   * @return a {@link Result} carrying the resolved version string + the structured stamp. Never
   *     {@code null}; the {@code version} field is guaranteed non-null except when {@code
   *     defaultCliVersion} itself is null/empty (an OSS misconfiguration).
   */
  public static Result resolve(
      @Nullable String explicitVersion,
      @Nullable String connectorType,
      @Nonnull IngestionCliVersionMatrixService matrixService,
      @Nullable String defaultCliVersion) {
    return resolve(explicitVersion, connectorType, matrixService, defaultCliVersion, true);
  }

  /**
   * Same as {@link #resolve(String, String, IngestionCliVersionMatrixService, String)}, but with
   * {@code honorSourceVersion = false} the explicit version is skipped and resolution starts at the
   * matrix. The skipped version is kept on {@link Result#getIgnoredSourceVersion()} for logging.
   */
  public static Result resolve(
      @Nullable String explicitVersion,
      @Nullable String connectorType,
      @Nonnull IngestionCliVersionMatrixService matrixService,
      @Nullable String defaultCliVersion,
      boolean honorSourceVersion) {
    return resolve(
        explicitVersion, connectorType, null, matrixService, defaultCliVersion, honorSourceVersion);
  }

  /**
   * Same as {@link #resolve(String, String, IngestionCliVersionMatrixService, String, boolean)},
   * for a run of a specific ingestion source, so matrix cohorts narrowed to that source can apply.
   *
   * @param ingestionSourceUrn the source's URN, or {@code null} when the run has no source (test
   *     connection)
   */
  public static Result resolve(
      @Nullable String explicitVersion,
      @Nullable String connectorType,
      @Nullable String ingestionSourceUrn,
      @Nonnull IngestionCliVersionMatrixService matrixService,
      @Nullable String defaultCliVersion,
      boolean honorSourceVersion) {

    // The GMS server version is read from the matrix service (its single source of truth) instead
    // of being threaded in by every caller — keeps the audit stamp consistent across all three
    // execution paths and avoids passing both the service and a value pulled from it.
    final String serverVersion = matrixService.getServerVersion();

    // Normalize the per-source version: bootstrap YAML templating can render `version: "{{
    // config.version }}"` as null, empty, or three spaces when the source has no version pin,
    // and all three must collapse to "unset" so resolution falls through to the matrix /
    // application default. A blank string forwarded to the executor would silently pin to its
    // bundled CLI rather than the configured default.
    final String normalizedExplicit =
        explicitVersion != null && !explicitVersion.trim().isEmpty()
            ? explicitVersion.trim()
            : null;

    if (normalizedExplicit != null && honorSourceVersion) {
      return new Result(
          normalizedExplicit,
          stampWithSource(CliVersionSource.SOURCE_CONFIG_OVERRIDE, serverVersion));
    }
    final String ignoredSourceVersion = honorSourceVersion ? null : normalizedExplicit;

    if (connectorType != null && !connectorType.isEmpty()) {
      Optional<IngestionCliVersionMatrixService.MatrixResolution> matrixResult =
          matrixService.resolveVersionWithSource(connectorType, ingestionSourceUrn);
      if (matrixResult.isPresent()) {
        IngestionCliVersionMatrixService.MatrixResolution r = matrixResult.get();
        // A cohort narrowed to the ingestion source is still a cohort: it is stamped as one, and
        // the matrix entry that matched tells the two apart.
        CliVersionSource pdlSource =
            r.getSource() == IngestionCliVersionMatrixService.MatrixSourceLevel.CONNECTOR_DEFAULT
                ? CliVersionSource.MATRIX_CONNECTOR_DEFAULT
                : CliVersionSource.MATRIX_COHORT;
        return new Result(
            r.getResolved(), stampWithSource(pdlSource, serverVersion), ignoredSourceVersion);
      }
    }

    // Default fallback. Even if `defaultCliVersion` is itself null/empty, we still emit a
    // resolution stamp so forensic queries see a deterministic answer rather than a missing field.
    return new Result(
        defaultCliVersion == null ? "" : defaultCliVersion,
        stampWithSource(CliVersionSource.APPLICATION_DEFAULT, serverVersion),
        ignoredSourceVersion);
  }

  /**
   * Whether the CLI version set on an ingestion source should be used. False only when {@code
   * ingestion.cliVersionMatrix.ignoreSourceVersion} is on and the source is not a system source.
   * System sources are provisioned by the deployment rather than by users, and some depend on a
   * specific runtime such as {@code bundled}, so their version is always kept.
   *
   * @param sourceInfo the ingestion source, or {@code null} when there is none (test connection)
   */
  public static boolean honorsSourceVersion(
      @Nullable IngestionConfiguration ingestionConfiguration,
      @Nullable DataHubIngestionSourceInfo sourceInfo) {
    if (sourceInfo != null
        && sourceInfo.hasSource()
        && sourceInfo.getSource().getType() == DataHubIngestionSourceSourceType.SYSTEM) {
      return true;
    }
    final CliVersionMatrixConfiguration matrixConfiguration =
        ingestionConfiguration == null ? null : ingestionConfiguration.getCliVersionMatrix();
    return matrixConfiguration == null || !matrixConfiguration.isIgnoreSourceVersion();
  }

  private static CliVersionAudit stampWithSource(
      CliVersionSource source, @Nullable String serverVersion) {
    CliVersionAudit out = new CliVersionAudit().setSource(source);
    if (serverVersion != null && !serverVersion.isEmpty()) {
      out.setServerVersion(serverVersion);
    }
    return out;
  }

  /**
   * Wraps the two outputs of {@link #resolve(String, String, IngestionCliVersionMatrixService,
   * String)} — the plain CLI version string (for {@code args.version}) and the structured audit
   * stamp (for the {@code cliVersionAudit} aspect field).
   */
  public static final class Result {
    private final String version;
    private final CliVersionAudit stamp;
    @Nullable private final String ignoredSourceVersion;

    public Result(String version, CliVersionAudit stamp) {
      this(version, stamp, null);
    }

    public Result(String version, CliVersionAudit stamp, @Nullable String ignoredSourceVersion) {
      this.version = version;
      this.stamp = stamp;
      this.ignoredSourceVersion = ignoredSourceVersion;
    }

    /** The plain CLI version string to put in {@code args.version}. */
    public String getVersion() {
      return version;
    }

    /** The structured stamp to put on the {@code cliVersionAudit} aspect field. */
    public CliVersionAudit getStamp() {
      return stamp;
    }

    /** The version set on the source that resolution skipped, or {@code null} if none was. */
    @Nullable
    public String getIgnoredSourceVersion() {
      return ignoredSourceVersion;
    }
  }
}
