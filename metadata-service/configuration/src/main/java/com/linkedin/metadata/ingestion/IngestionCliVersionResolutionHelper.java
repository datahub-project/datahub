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
 *   <li>Source-config explicit override on {@code DataHubIngestionSourceConfig.version}
 *       (SOURCE_CONFIG_OVERRIDE), unless the caller passes {@code honorSourceVersion = false} (see
 *       {@link #honorsSourceVersion}). Any version is still kept while no matrix has loaded.
 *   <li>Individual override for this deployment and ingestion source in the matrix
 *       (MATRIX_INDIVIDUAL_OVERRIDE)
 *   <li>{@link #BUNDLED_VERSION} on the source, when step 1 was skipped (SOURCE_CONFIG_OVERRIDE)
 *   <li>Matrix cohort match — first cohort whose {@code deployments} list contains this
 *       deployment's id (MATRIX_COHORT)
 *   <li>Matrix connector default — the connector's {@code _default} entry
 *       (MATRIX_CONNECTOR_DEFAULT)
 *   <li>Application default — {@code defaultCliVersion} from application.yaml (APPLICATION_DEFAULT)
 * </ol>
 *
 * <p>So with source versions honored a version set on the source beats an individual override, and
 * with them ignored the individual override comes first.
 */
public final class IngestionCliVersionResolutionHelper {

  /**
   * Version value that makes the executor run from the venv pre-built into its image instead of
   * installing a CLI. It picks a runtime rather than pinning a version, so it is kept even when
   * source versions are ignored. Must match {@code VENV_VERSION_BUNDLED} in the executor.
   */
  public static final String BUNDLED_VERSION = "bundled";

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
   * matrix. The skipped version is recorded on the audit stamp and on {@link
   * Result#getIgnoredSourceVersion()}.
   *
   * <p>Two cases still keep the explicit version when {@code honorSourceVersion} is false:
   *
   * <ul>
   *   <li>It is {@link #BUNDLED_VERSION}, a choice of runtime rather than a version pin. Only an
   *       individual override beats it.
   *   <li>No matrix has loaded yet (none configured, or the first read has not succeeded). Without
   *       a matrix every pinned source would fall through to {@code defaultCliVersion}.
   * </ul>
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
   * for a run of a specific ingestion source, so an individual override for it can apply.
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

    final boolean honorExplicit = honorSourceVersion || !matrixService.hasLoadedMatrix();
    if (normalizedExplicit != null && honorExplicit) {
      return new Result(
          normalizedExplicit,
          stampWithSource(CliVersionSource.SOURCE_CONFIG_OVERRIDE, serverVersion, null));
    }

    final Optional<String> individualOverride =
        matrixService.resolveIndividualOverride(ingestionSourceUrn);
    if (individualOverride.isPresent()) {
      return new Result(
          individualOverride.get(),
          stampWithSource(
              CliVersionSource.MATRIX_INDIVIDUAL_OVERRIDE, serverVersion, normalizedExplicit),
          normalizedExplicit);
    }

    if (BUNDLED_VERSION.equals(normalizedExplicit)) {
      return new Result(
          normalizedExplicit,
          stampWithSource(CliVersionSource.SOURCE_CONFIG_OVERRIDE, serverVersion, null));
    }
    final String ignoredSourceVersion = normalizedExplicit;

    if (connectorType != null && !connectorType.isEmpty()) {
      Optional<IngestionCliVersionMatrixService.MatrixResolution> matrixResult =
          matrixService.resolveVersionWithSource(connectorType);
      if (matrixResult.isPresent()) {
        IngestionCliVersionMatrixService.MatrixResolution r = matrixResult.get();
        CliVersionSource pdlSource =
            r.getSource() == IngestionCliVersionMatrixService.MatrixSourceLevel.COHORT
                ? CliVersionSource.MATRIX_COHORT
                : CliVersionSource.MATRIX_CONNECTOR_DEFAULT;
        return new Result(
            r.getResolved(),
            stampWithSource(pdlSource, serverVersion, ignoredSourceVersion),
            ignoredSourceVersion);
      }
    }

    // Default fallback. Even if `defaultCliVersion` is itself null/empty, we still emit a
    // resolution stamp so forensic queries see a deterministic answer rather than a missing field.
    return new Result(
        defaultCliVersion == null ? "" : defaultCliVersion,
        stampWithSource(CliVersionSource.APPLICATION_DEFAULT, serverVersion, ignoredSourceVersion),
        ignoredSourceVersion);
  }

  /**
   * Whether the CLI version set on an ingestion source should be used. False only when {@code
   * ingestion.cliVersionMatrix.ignoreSourceVersion} is on and the source is not a system source.
   * System sources (garbage collection, documents) are bootstrapped with the version they need, so
   * their version is always kept.
   *
   * <p>The source type is not a security boundary: it is stored on the source and anyone allowed to
   * edit the source can set it to {@code SYSTEM}. That is accepted, because the flag steers the
   * fleet onto matrix-managed versions rather than restricting what a source may run. The same user
   * can already install arbitrary packages through {@code extra_pip_requirements}.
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
      CliVersionSource source,
      @Nullable String serverVersion,
      @Nullable String ignoredSourceVersion) {
    CliVersionAudit out = new CliVersionAudit().setSource(source);
    if (serverVersion != null && !serverVersion.isEmpty()) {
      out.setServerVersion(serverVersion);
    }
    if (ignoredSourceVersion != null) {
      out.setIgnoredSourceVersion(ignoredSourceVersion);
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
