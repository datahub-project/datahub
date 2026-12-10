package io.datahubproject.openlineage.config;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DataJobUrn;
import io.datahubproject.openlineage.dataset.ConnectionInstanceDetail;
import io.datahubproject.openlineage.dataset.PathSpec;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

@Builder(toBuilder = true)
@Getter
@ToString
public class DatahubOpenlineageConfig {
  // Pipeline/Flow configuration
  @Builder.Default private final String pipelineName = null;
  private final String orchestrator;
  // The environment of emitted datasets and pipelines: a FabricType value or a custom environment
  // (the id of a registered customFabricType). Set with env(String), or with fabricType(FabricType)
  // as before.
  @Builder.Default private final String env = FabricType.PROD.name();
  // Domain URNs (urn:li:domain:<id>) attached to the emitted DataFlow and DataJob. OpenLineage has
  // no domain facet, so this is the only way to convey domain ownership for a pipeline.
  @Builder.Default private final List<String> domains = Collections.emptyList();

  // Platform configuration
  private final String platformInstance;
  private final String commonDatasetPlatformInstance;
  private final String commonDatasetEnv;
  private final String platform;

  // Spark-specific configuration
  @Builder.Default private final boolean isSpark = false;
  @Builder.Default private final boolean isStreaming = false;

  // Dataset path configuration
  @Builder.Default private final Map<String, List<PathSpec>> pathSpecs = new HashMap<>();
  private final String filePartitionRegexpPattern;

  // Cross-platform lineage: maps a connection identity to the platform_instance/env that the
  // upstream platform's own connector stamps, so a single Spark job reading from multiple
  // accounts/regions/hosts emits matching per-connection URNs. The key is the canonical OpenLineage
  // namespace authority that identifies the connection — e.g. arn:aws:glue:{region}:{account}
  // (Glue,
  // from the symlink), snowflake://{account}, postgres://{host}:{port}. The platform is implied by
  // the namespace scheme, so no platform field is needed (mirrors PlatformDetail on the ingestion
  // side). This is also the canonical key the connection->instance registry will use.
  @Builder.Default
  private final Map<String, ConnectionInstanceDetail> connectionInstanceMap = new HashMap<>();

  // DataHub's platform instance registry. Consulted only for datasets that the connection map,
  // path specs and the common platform instance leave without an instance; null turns it off.
  @ToString.Exclude @Builder.Default
  private final PlatformInstanceRegistry platformInstanceRegistry = null;

  // Whether the dataset env was set explicitly. A registry claim's env replaces only a defaulted
  // one: a job that sets DEV on purpose keeps DEV.
  @Builder.Default private final boolean envExplicit = false;

  // Metadata ingestion configuration
  private final boolean materializeDataset;
  private final boolean includeSchemaMetadata;
  @Builder.Default private final boolean captureColumnLevelLineage = true;
  // INDIRECT upstreams are columns that influenced row selection (JOIN keys, WHERE filters,
  // GROUP BY) rather than producing the output value. When false, input fields whose only
  // role is INDIRECT are dropped from column-level lineage.
  @Builder.Default private final boolean includeIndirectColumnLineage = true;

  // Advanced configuration
  @Builder.Default private final DataJobUrn parentJobUrn = null;
  // This is disabled until column level patch support won't be fixed in GMS
  @Builder.Default private final boolean usePatch = true;
  @Builder.Default private String hivePlatformAlias = "hive";
  @Builder.Default private Map<String, String> urnAliases = new HashMap<>();
  @Builder.Default private final boolean disableSymlinkResolution = false;
  @Builder.Default private final boolean lowerCaseDatasetUrns = false;
  @Builder.Default private final boolean removeLegacyLineage = false;
  @Builder.Default private final boolean enhancedMergeIntoExtraction = false;

  /**
   * The environment as a FabricType, as before this config held a String. A custom environment
   * reads as {@code $UNKNOWN}; use {@link #getEnv()} for the actual value.
   */
  public FabricType getFabricType() {
    try {
      return FabricType.valueOf(env);
    } catch (IllegalArgumentException e) {
      return FabricType.$UNKNOWN;
    }
  }

  public static class DatahubOpenlineageConfigBuilder {
    /** Sets a built-in environment; kept so existing callers compile unchanged. */
    public DatahubOpenlineageConfigBuilder fabricType(FabricType fabricType) {
      return env(fabricType.name());
    }
  }

  public List<PathSpec> getPathSpecsForPlatform(String platform) {
    if ((pathSpecs == null) || (pathSpecs.isEmpty())) {
      return Collections.emptyList();
    }

    return pathSpecs.values().stream()
        .filter(
            specs -> specs.stream().anyMatch(pathSpec -> pathSpec.getPlatform().equals(platform)))
        .flatMap(List::stream)
        .collect(Collectors.toList());
  }
}
