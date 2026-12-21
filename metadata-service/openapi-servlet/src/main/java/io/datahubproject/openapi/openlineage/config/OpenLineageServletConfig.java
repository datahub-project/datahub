package io.datahubproject.openapi.openlineage.config;

import com.linkedin.common.FabricType;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import io.datahubproject.openapi.openlineage.mapping.RunEventMapper;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.dataset.ConnectionInstanceDetail;
import io.datahubproject.openlineage.dataset.PathSpec;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@Slf4j
public class OpenLineageServletConfig {

  private final DatahubOpenlineageProperties properties;
  private final ObjectProvider<PlatformInstanceRegistryCache> registryCache;

  public OpenLineageServletConfig(
      DatahubOpenlineageProperties properties,
      ObjectProvider<PlatformInstanceRegistryCache> registryCache) {
    this.properties = properties;
    this.registryCache = registryCache;
  }

  @Bean
  public RunEventMapper.MappingConfig mappingConfig() {
    // Parse FabricType from string property
    // Use commonDatasetEnv if specified, otherwise fall back to env
    String envValue =
        properties.getCommonDatasetEnv() != null
            ? properties.getCommonDatasetEnv()
            : properties.getEnv();

    // A FabricType value or a well-formed custom environment id, upper-cased.
    String env = FabricType.PROD.name(); // default
    // An env that falls back to PROD is a default, not the operator's choice.
    boolean envExplicit = false;
    if (envValue != null && !envValue.isEmpty()) {
      Optional<String> canonical = FabricTypeNames.canonical(envValue);
      if (canonical.isPresent()) {
        env = canonical.get();
        envExplicit = true;
      } else {
        log.warn(
            "Invalid env value '{}'. Using default PROD. Expected one of {}, or a custom"
                + " environment id (uppercase letters, digits and underscores)",
            envValue,
            Arrays.stream(FabricType.values())
                .filter(value -> value != FabricType.$UNKNOWN)
                .map(Enum::name)
                .toList());
      }
    }

    // Use platformInstance if specified, otherwise use env as the cluster
    String platformInstance = properties.getPlatformInstance();
    if (platformInstance == null && properties.getEnv() != null && !properties.getEnv().isEmpty()) {
      // Default: use env as the DataFlow cluster
      platformInstance = properties.getEnv().toLowerCase(Locale.ROOT);
      log.debug(
          "Using env '{}' as DataFlow cluster (platformInstance not specified)", platformInstance);
    }

    // Absent in slim contexts (tests, tools) that build this config without the entity service.
    PlatformInstanceRegistryCache cache =
        properties.isResolvePlatformInstancesFromRegistry() ? registryCache.getIfAvailable() : null;

    DatahubOpenlineageConfig datahubOpenlineageConfig =
        DatahubOpenlineageConfig.builder()
            .platformInstance(platformInstance)
            .commonDatasetPlatformInstance(properties.getCommonDatasetPlatformInstance())
            .commonDatasetEnv(properties.getCommonDatasetEnv())
            .platform(properties.getPlatform())
            .filePartitionRegexpPattern(properties.getFilePartitionRegexpPattern())
            .materializeDataset(properties.isMaterializeDataset())
            .includeSchemaMetadata(properties.isIncludeSchemaMetadata())
            .captureColumnLevelLineage(properties.isCaptureColumnLevelLineage())
            .usePatch(properties.isUsePatch())
            .env(env)
            .envExplicit(envExplicit)
            .platformInstanceRegistry(
                cache == null ? null : new CachedPlatformInstanceRegistry(cache))
            .orchestrator(properties.getOrchestrator())
            .domains(properties.getDomains())
            .pipelineName(properties.getPipelineName())
            .pathSpecs(toPathSpecs(properties.getPathSpecs()))
            .connectionInstanceMap(toConnectionInstanceMap(properties.getConnections()))
            .lowerCaseDatasetUrns(properties.isLowerCaseDatasetUrns())
            .hivePlatformAlias(properties.getHivePlatformAlias())
            .disableSymlinkResolution(properties.isDisableSymlinkResolution())
            .removeLegacyLineage(properties.isRemoveLegacyLineage())
            .includeIndirectColumnLineage(properties.isIncludeIndirectColumnLineage())
            .enhancedMergeIntoExtraction(properties.isEnhancedMergeIntoExtraction())
            .parentJobUrn(null)
            .build();
    log.info("Starting OpenLineage Endpoint with config: {}", datahubOpenlineageConfig);
    return RunEventMapper.MappingConfig.builder().datahubConfig(datahubOpenlineageConfig).build();
  }

  /**
   * Translates the bound path-spec properties into the converter's {@code PathSpec}, which uses
   * final fields and {@code Optional} and so cannot be bound directly.
   */
  private static Map<String, List<PathSpec>> toPathSpecs(
      Map<String, List<DatahubOpenlineageProperties.PathSpecProperties>> configured) {
    Map<String, List<PathSpec>> pathSpecs = new HashMap<>();
    if (configured == null) {
      return pathSpecs;
    }
    configured.forEach(
        (platform, specs) ->
            pathSpecs.put(
                platform,
                specs.stream()
                    .map(
                        spec ->
                            PathSpec.builder()
                                .alias(spec.getAlias())
                                .platform(
                                    spec.getPlatform() == null ? platform : spec.getPlatform())
                                .pathSpecList(spec.getPathSpecList())
                                .env(toPathSpecEnv(platform, spec))
                                .platformInstance(Optional.ofNullable(spec.getPlatformInstance()))
                                .build())
                    .collect(Collectors.toList())));
    return pathSpecs;
  }

  /**
   * Normalizes a path spec's env to the {@link FabricType} name the converter matches, so a
   * lower-case value works and an invalid one is reported once, at startup.
   */
  private static Optional<String> toPathSpecEnv(
      String platform, DatahubOpenlineageProperties.PathSpecProperties spec) {
    if (spec.getEnv() == null || spec.getEnv().trim().isEmpty()) {
      return Optional.empty();
    }
    try {
      return Optional.of(FabricType.valueOf(spec.getEnv().trim().toUpperCase(Locale.ROOT)).name());
    } catch (IllegalArgumentException e) {
      log.warn(
          "Invalid env '{}' for OpenLineage path spec '{}' on platform '{}'; falling back to the"
              + " global env.",
          spec.getEnv(),
          spec.getAlias(),
          platform);
      return Optional.empty();
    }
  }

  /**
   * Translates the bound connection properties into {@code ConnectionInstanceDetail}. {@code env}
   * is canonicalized here, as the global env and the Spark agent's connections are: a built-in
   * FabricType or a well-formed custom environment id is kept, and a malformed value is reported
   * once, at startup, rather than being dropped silently for every dataset during URN construction.
   */
  private static Map<String, ConnectionInstanceDetail> toConnectionInstanceMap(
      Map<String, DatahubOpenlineageProperties.ConnectionProperties> configured) {
    Map<String, ConnectionInstanceDetail> connections = new HashMap<>();
    if (configured == null) {
      return connections;
    }
    configured.forEach(
        (key, connection) -> {
          Optional<String> env = Optional.empty();
          if (connection.getEnv() != null && !connection.getEnv().isBlank()) {
            env = FabricTypeNames.canonical(connection.getEnv());
            if (env.isEmpty()) {
              log.warn(
                  "Invalid env '{}' for OpenLineage connection '{}'; falling back to the global env.",
                  connection.getEnv(),
                  key);
            }
          }
          connections.put(
              key,
              ConnectionInstanceDetail.builder()
                  .platformInstance(Optional.ofNullable(connection.getPlatformInstance()))
                  .envName(env)
                  .build());
        });
    return connections;
  }
}
