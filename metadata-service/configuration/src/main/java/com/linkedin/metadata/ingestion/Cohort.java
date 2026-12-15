package com.linkedin.metadata.ingestion;

import java.util.Collections;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * A canary cohort within a {@link ConnectorEntry}: a CLI version that should be served to a
 * specific allowlist of deployments instead of the connector's default.
 *
 * <p>Used for staged rollouts — pin a fix to a few deployments first, validate, then widen the
 * allowlist.
 *
 * <p>A cohort can also be narrowed to specific ingestion sources (recipes) on those deployments.
 * Such a cohort applies only to runs of the listed sources, and is checked before the cohorts that
 * apply to whole deployments.
 */
public final class Cohort {

  private static final String INGESTION_SOURCE_URN_PREFIX = "urn:li:dataHubIngestionSource:";

  private final String version;
  private final Set<String> deployments;
  private final Set<String> ingestionSourceIds;

  public Cohort(String version, Set<String> deployments) {
    this(version, deployments, null);
  }

  /**
   * @param ingestionSourceIds ingestion source ids (the part after {@code
   *     urn:li:dataHubIngestionSource:}); {@code null} or empty for a deployment-wide cohort
   */
  public Cohort(String version, Set<String> deployments, @Nullable Set<String> ingestionSourceIds) {
    this.version = version;
    this.deployments =
        deployments == null ? Collections.emptySet() : Collections.unmodifiableSet(deployments);
    this.ingestionSourceIds =
        ingestionSourceIds == null
            ? Collections.emptySet()
            : Collections.unmodifiableSet(ingestionSourceIds);
  }

  public String getVersion() {
    return version;
  }

  /** Deployment identifiers that should receive this cohort's version. */
  public Set<String> getDeployments() {
    return deployments;
  }

  /** Ingestion source ids this cohort is narrowed to. Empty for a deployment-wide cohort. */
  public Set<String> getIngestionSourceIds() {
    return ingestionSourceIds;
  }

  /** Whether this cohort applies only to specific ingestion sources. */
  public boolean isIngestionSourceScoped() {
    return !ingestionSourceIds.isEmpty();
  }

  /**
   * The ingestion source id for a source URN or a bare id: {@code
   * urn:li:dataHubIngestionSource:abc} and {@code abc} both give {@code abc}.
   */
  @Nullable
  public static String toIngestionSourceId(@Nullable String urnOrId) {
    if (urnOrId == null) {
      return null;
    }
    String trimmed = urnOrId.trim();
    if (trimmed.startsWith(INGESTION_SOURCE_URN_PREFIX)) {
      trimmed = trimmed.substring(INGESTION_SOURCE_URN_PREFIX.length());
    }
    return trimmed.isEmpty() ? null : trimmed;
  }
}
