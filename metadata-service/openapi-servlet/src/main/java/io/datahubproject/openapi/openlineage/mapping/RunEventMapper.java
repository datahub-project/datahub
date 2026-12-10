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
import java.util.HashMap;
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

    /**
     * This config for one request: a registry claim applies only if the sender {@code canRead} its
     * URN. The converter records symlink aliases while it maps an event, and an alias can carry a
     * claim's instance, so each request gets its own alias map, starting from the configured
     * aliases. Sharing one would hand a URN resolved for one sender to the next.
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
