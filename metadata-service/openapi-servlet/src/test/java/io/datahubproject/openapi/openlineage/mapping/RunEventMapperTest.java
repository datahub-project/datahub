package io.datahubproject.openapi.openlineage.mapping;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.openlineage.client.OpenLineage;
import java.net.URI;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class RunEventMapperTest {

  private static final OpenLineage OL =
      new OpenLineage(URI.create("https://github.com/apache/airflow/tree/1.0.0"));

  /** An input whose symlink makes the converter record an alias for the dataset. */
  private static OpenLineage.RunEvent eventWithSymlinkedInput() {
    OpenLineage.InputDataset input =
        OL.newInputDatasetBuilder()
            .namespace("s3://my-bucket")
            .name("warehouse/events")
            .facets(
                OL.newDatasetFacetsBuilder()
                    .symlinks(
                        OL.newSymlinksDatasetFacetBuilder()
                            .identifiers(
                                List.of(
                                    OL.newSymlinksDatasetFacetIdentifiersBuilder()
                                        .namespace("hive://my-metastore:9083")
                                        .name("my_db.events")
                                        .type("TABLE")
                                        .build()))
                            .build())
                    .build())
            .build();
    return OL.newRunEventBuilder()
        .eventType(OpenLineage.RunEvent.EventType.COMPLETE)
        .eventTime(ZonedDateTime.parse("2024-06-01T10:00:00Z"))
        .run(OL.newRunBuilder().runId(UUID.randomUUID()).build())
        .job(OL.newJobBuilder().namespace("my_namespace").name("my_job").build())
        .inputs(List.of(input))
        .outputs(List.of())
        .build();
  }

  @Test
  public void testARequestDoesNotChangeTheSharedAliases() {
    RunEventMapper.MappingConfig shared =
        RunEventMapper.MappingConfig.builder()
            .datahubConfig(DatahubOpenlineageConfig.builder().build())
            .build();
    RunEventMapper.MappingConfig request = shared.forSender(urn -> true);

    new RunEventMapper().map(eventWithSymlinkedInput(), request).collect(Collectors.toList());

    assertFalse(
        request.getDatahubConfig().getUrnAliases().isEmpty(),
        "the event should have recorded an alias, or this test proves nothing");
    assertTrue(
        shared.getDatahubConfig().getUrnAliases().isEmpty(),
        "a request's aliases leaked into the config every request shares");
  }
}
