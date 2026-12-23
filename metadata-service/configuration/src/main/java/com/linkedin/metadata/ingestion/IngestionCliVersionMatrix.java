package com.linkedin.metadata.ingestion;

import java.util.Collections;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * In-memory snapshot of the per-connector ingestion CLI version matrix.
 *
 * <p>The matrix is keyed by server release version → {@link ServerEntry}, which in turn maps
 * connector type to a {@link ConnectorEntry} carrying a {@code _default} version and an optional
 * ordered list of canary cohorts.
 *
 * <p>Separately, individual overrides pin one ingestion source on one deployment to a version,
 * whatever the server version or connector.
 *
 * <p>A pure POJO: {@link IngestionCliVersionMatrixSource} implementations produce it and {@link
 * IngestionCliVersionMatrixService} consumes it. The storage layer (HTTP, GMS aspect, config
 * server, …) is decoupled from the resolution layer that walks the matrix and applies precedence
 * rules.
 */
public final class IngestionCliVersionMatrix {

  /** Empty matrix used when no source is configured or fetch has not yet succeeded. */
  public static final IngestionCliVersionMatrix EMPTY =
      new IngestionCliVersionMatrix(Collections.emptyMap());

  private final Map<String, ServerEntry> entriesByServerVersion;

  /** Deployment id → ingestion source URN → version. */
  private final Map<String, Map<String, String>> individualOverrides;

  public IngestionCliVersionMatrix(Map<String, ServerEntry> entriesByServerVersion) {
    this(entriesByServerVersion, null);
  }

  public IngestionCliVersionMatrix(
      Map<String, ServerEntry> entriesByServerVersion,
      @Nullable Map<String, Map<String, String>> individualOverrides) {
    this.entriesByServerVersion =
        entriesByServerVersion == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(entriesByServerVersion);
    this.individualOverrides =
        individualOverrides == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(individualOverrides);
  }

  /**
   * The version pinned for one ingestion source on one deployment, or {@code null} if there is
   * none.
   *
   * @param ingestionSourceUrn the source's URN in canonical string form
   */
  @Nullable
  public String getIndividualOverride(String deploymentId, String ingestionSourceUrn) {
    Map<String, String> forDeployment = individualOverrides.get(deploymentId);
    return forDeployment == null ? null : forDeployment.get(ingestionSourceUrn);
  }

  /**
   * Lookup the per-connector entries for a given server release. Returns {@code null} if the server
   * version has no entry — callers fall back to the application default.
   */
  public ServerEntry getEntriesForServer(String serverVersion) {
    return entriesByServerVersion.get(serverVersion);
  }

  /** Number of server-version keys in the matrix. Used for diagnostic logging. */
  public int size() {
    return entriesByServerVersion.size();
  }
}
