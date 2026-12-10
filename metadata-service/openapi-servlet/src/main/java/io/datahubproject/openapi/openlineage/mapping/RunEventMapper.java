package io.datahubproject.openapi.openlineage.mapping;

import com.linkedin.common.urn.Urn;
import com.linkedin.mxe.MetadataChangeProposal;
import datahub.event.EventFormatter;
import io.datahubproject.openapi.openlineage.config.ReadAuthorizedPlatformInstanceRegistry;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.datahubproject.openlineage.registry.PlatformInstanceRegistry;
import io.openlineage.client.OpenLineage;
import java.io.IOException;
import java.net.URISyntaxException;
import java.util.function.Predicate;
import java.util.stream.Stream;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class RunEventMapper {

  public RunEventMapper() {}

  public Stream<MetadataChangeProposal> map(
      OpenLineage.RunEvent runEvent, RunEventMapper.MappingConfig mappingConfig) {
    EventFormatter eventFormatter = new EventFormatter();
    try {
      return OpenLineageToDataHub.convertRunEventToJob(runEvent, mappingConfig.getDatahubConfig())
          .toMcps(mappingConfig.datahubConfig)
          .stream();
    } catch (IOException | URISyntaxException e) {
      throw new RuntimeException(e);
    }
  }

  @Builder
  @Getter
  public static class MappingConfig {
    DatahubOpenlineageConfig datahubConfig;

    /** This config for one sender: a registry claim applies only if {@code canRead} its URN. */
    public MappingConfig readableBy(Predicate<Urn> canRead) {
      PlatformInstanceRegistry registry = datahubConfig.getPlatformInstanceRegistry();
      if (registry == null) {
        return this;
      }
      return MappingConfig.builder()
          .datahubConfig(
              datahubConfig.toBuilder()
                  .platformInstanceRegistry(
                      new ReadAuthorizedPlatformInstanceRegistry(registry, canRead))
                  .build())
          .build();
    }
  }
}
