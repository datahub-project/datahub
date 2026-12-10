package io.datahubproject.openapi.openlineage.mapping;

import java.util.function.Predicate;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import io.datahubproject.openapi.openlineage.config.ReadAuthorizedPlatformInstanceRegistry;
import com.linkedin.common.urn.Urn;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.openlineage.client.OpenLineage;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.stream.Stream;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/**
 * Maps the three OpenLineage event types onto DataHub proposals. A {@code RunEvent} describes an
 * execution and produces a DataProcessInstance alongside the job; {@code JobEvent} and {@code
 * DatasetEvent} are the spec's static-lineage path and carry no run.
 */
@Slf4j
public class RunEventMapper {

  public RunEventMapper() {}

  public Stream<MetadataChangeProposal> map(
      OpenLineage.RunEvent runEvent, RunEventMapper.MappingConfig mappingConfig) {
    try {
      return OpenLineageToDataHub.convertRunEventToJob(runEvent, mappingConfig.getDatahubConfig())
          .toMcps(mappingConfig.getDatahubConfig())
          .stream();
    } catch (URISyntaxException e) {
      // URNs are built from event fields, so a syntax error is the caller's fault.
      throw new IllegalArgumentException(
          "Invalid identifier in OpenLineage event: " + e.getMessage(), e);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public Stream<MetadataChangeProposal> map(
      OpenLineage.JobEvent jobEvent, RunEventMapper.MappingConfig mappingConfig) {
    try {
      return OpenLineageToDataHub.convertJobEventToJob(jobEvent, mappingConfig.getDatahubConfig())
          .toMcps(mappingConfig.getDatahubConfig())
          .stream();
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(
          "Invalid identifier in OpenLineage event: " + e.getMessage(), e);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public Stream<MetadataChangeProposal> map(
      OpenLineage.DatasetEvent datasetEvent, RunEventMapper.MappingConfig mappingConfig) {
    try {
      return OpenLineageToDataHub.convertDatasetEventToMcps(
          datasetEvent, mappingConfig.getDatahubConfig())
          .stream();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Builder
  @Getter
  public static class MappingConfig {
    DatahubOpenlineageConfig datahubConfig;

    /**
     * This config for one event of one sender: a registry claim applies only if the sender {@code
     * canRead} its URN. The converter records symlink aliases in the config as it converts, which
     * suits the Spark agent's single application. A server converts every caller's events, and an
     * alias can carry a claim's instance, so each event gets its own alias map: sharing one would
     * hand a URN resolved for one sender to the next.
     */
    public MappingConfig forSender(Predicate<Urn> canRead) {
      PlatformInstanceRegistry registry = datahubConfig.getPlatformInstanceRegistry();
      return MappingConfig.builder()
          .datahubConfig(
              datahubConfig.toBuilder()
                  .urnAliases(new HashMap<>(datahubConfig.getUrnAliases()))
                  .platformInstanceRegistry(
                      registry == null
                          ? null
                          : new ReadAuthorizedPlatformInstanceRegistry(registry, canRead))
                  .build())
          .build();
    }
  }
}
