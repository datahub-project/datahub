package io.datahubproject.openlineage;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.FabricType;
import com.linkedin.common.TimeStamp;
import com.linkedin.data.template.StringMap;
import com.linkedin.datajob.DataFlowInfo;
import com.linkedin.datajob.DataJobInfo;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.patch.template.dataflow.DataFlowInfoTemplate;
import com.linkedin.metadata.aspect.patch.template.datajob.DataJobInfoTemplate;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.datahubproject.openlineage.dataset.DatahubJob;
import io.openlineage.client.OpenLineage;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.io.StringReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

/**
 * OpenLineage 2.0's static-lineage events: {@code JobEvent} and {@code DatasetEvent} carry metadata
 * with no run attached, which is how a producer describes a job or a table it did not just execute
 * or write. Neither should produce a DataProcessInstance.
 */
public class OpenLineageStaticEventTest {

  private static final URI PRODUCER = URI.create("https://github.com/apache/airflow/tree/1.0.0");

  private static DatahubOpenlineageConfig config() {
    return DatahubOpenlineageConfig.builder()
        .fabricType(FabricType.PROD)
        .orchestrator("airflow")
        .materializeDataset(true)
        .includeSchemaMetadata(true)
        .build();
  }

  /** Same as {@link #config()} but leaves the orchestrator to be derived from the event. */
  private static DatahubOpenlineageConfig configWithoutOrchestrator() {
    return DatahubOpenlineageConfig.builder()
        .fabricType(FabricType.PROD)
        .materializeDataset(true)
        .includeSchemaMetadata(true)
        .build();
  }

  /**
   * A JobEvent has no run, so it cannot carry the processing_engine run facet that names the
   * orchestrator on the RunEvent path. Falling back to the producer-URI heuristics meant an
   * unrecognised producer was rejected outright, and a recognised one filed the JobEvent under a
   * different DataFlow than the RunEvent describing the same job.
   */
  @Test
  public void jobEventTakesTheOrchestratorFromJobTypeIntegration() throws Exception {
    OpenLineage ol = new OpenLineage(URI.create("https://example.com/house-built-emitter"));
    OpenLineage.JobEvent event =
        ol.newJobEventBuilder()
            .eventTime(ZonedDateTime.parse("2024-03-01T10:00:00Z"))
            .job(
                ol.newJobBuilder()
                    .namespace("my_namespace")
                    .name("my_job")
                    .facets(
                        ol.newJobFacetsBuilder()
                            .jobType(
                                ol.newJobTypeJobFacetBuilder()
                                    .processingType("BATCH")
                                    .integration("SPARK")
                                    .jobType("QUERY")
                                    .build())
                            .build())
                    .build())
            .build();

    DatahubJob job = OpenLineageToDataHub.convertJobEventToJob(event, configWithoutOrchestrator());

    // Lowercased the same way the RunEvent path lowercases processing_engine.
    assertEquals(job.getFlowUrn().getOrchestratorEntity(), "spark");
  }

  @Test
  public void jobEventProducesJobAndLineageButNoRun() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.JobEvent event =
        ol.newJobEventBuilder()
            .eventTime(ZonedDateTime.parse("2024-03-01T10:00:00Z"))
            .job(
                ol.newJobBuilder()
                    .namespace("my_namespace")
                    .name("my_job")
                    .facets(
                        ol.newJobFacetsBuilder()
                            .documentation(
                                ol.newDocumentationJobFacetBuilder()
                                    .description("Static job description")
                                    .build())
                            .build())
                    .build())
            .inputs(
                Collections.singletonList(
                    ol.newInputDatasetBuilder()
                        .namespace("postgres://my-host:5432")
                        .name("my_db.my_schema.source")
                        .build()))
            .outputs(
                Collections.singletonList(
                    ol.newOutputDatasetBuilder()
                        .namespace("postgres://my-host:5432")
                        .name("my_db.my_schema.target")
                        .build()))
            .build();

    DatahubJob job = OpenLineageToDataHub.convertJobEventToJob(event, config());
    List<MetadataChangeProposal> mcps = job.toMcps(config());

    assertTrue(hasAspect(mcps, "dataJobInfo"), "a DataJob should be created");
    assertTrue(hasAspect(mcps, "dataJobInputOutput"), "lineage edges should be emitted");
    assertTrue(contains(mcps, "Static job description"), "job description should survive");
    assertTrue(contains(mcps, "my_db.my_schema.source"), "input edge should be present");
    assertTrue(contains(mcps, "my_db.my_schema.target"), "output edge should be present");

    // There is no run, so nothing should describe one.
    assertFalse(
        hasAspect(mcps, "dataProcessInstanceProperties"),
        "a JobEvent carries no run, so no DataProcessInstance should be produced");
    assertFalse(hasAspect(mcps, "dataProcessInstanceRunEvent"), "no run event without a run");
  }

  /**
   * A JobEvent knows a job's name and jobType facet, not the flow description or the properties a
   * RunEvent derived from its run. Upserting the info aspects from it wiped those, so they are
   * patched instead, and a patch onto a missing aspect must still yield a valid one.
   */
  @Test
  public void jobEventPatchesTheInfoAspectsInsteadOfReplacingThem() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.JobEvent event =
        ol.newJobEventBuilder()
            .eventTime(ZonedDateTime.parse("2024-03-01T10:00:00Z"))
            .job(ol.newJobBuilder().namespace("my_namespace").name("my_job").build())
            .build();

    List<MetadataChangeProposal> mcps =
        OpenLineageToDataHub.convertJobEventToJob(event, config()).toMcps(config());

    MetadataChangeProposal flowInfo = single(mcps, "dataFlowInfo");
    MetadataChangeProposal jobInfo = single(mcps, "dataJobInfo");
    assertEquals(flowInfo.getChangeType(), ChangeType.PATCH);
    assertEquals(jobInfo.getChangeType(), ChangeType.PATCH);

    DataJobInfoTemplate jobTemplate = new DataJobInfoTemplate();
    DataJobInfo existingJob =
        new DataJobInfo()
            .setName("my_job")
            .setType(DataJobInfo.Type.create("airflow"))
            .setDescription("Described by a run")
            .setCreated(new TimeStamp().setTime(1_700_000_000_000L))
            .setCustomProperties(new StringMap(Map.of("startTime", "2024-03-01T09:00:00Z")));
    DataJobInfo patchedJob = jobTemplate.applyPatch(existingJob, toJsonPatch(jobInfo));
    assertEquals(patchedJob.getDescription(), "Described by a run");
    assertEquals(
        patchedJob.getCreated().getTime(),
        Long.valueOf(1_700_000_000_000L),
        "a JobEvent's eventTime is not the job's creation time");
    assertEquals(patchedJob.getCustomProperties().get("startTime"), "2024-03-01T09:00:00Z");

    DataJobInfo createdJob = jobTemplate.applyPatch(jobTemplate.getDefault(), toJsonPatch(jobInfo));
    assertEquals(createdJob.getName(), "my_job");
    assertTrue(createdJob.hasType(), "type is required on a DataJobInfo the patch creates");

    DataFlowInfoTemplate flowTemplate = new DataFlowInfoTemplate();
    DataFlowInfo existingFlow =
        new DataFlowInfo()
            .setName("my_job")
            .setDescription("Described by a DAG")
            .setCustomProperties(new StringMap(Map.of("owner", "my_team")));
    DataFlowInfo patchedFlow = flowTemplate.applyPatch(existingFlow, toJsonPatch(flowInfo));
    assertEquals(patchedFlow.getDescription(), "Described by a DAG");
    assertEquals(patchedFlow.getCustomProperties().get("owner"), "my_team");

    DataFlowInfo createdFlow =
        flowTemplate.applyPatch(flowTemplate.getDefault(), toJsonPatch(flowInfo));
    assertEquals(createdFlow.getName(), "my_job");
  }

  @Test
  public void datasetEventProducesDatasetAspectsOnly() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.DatasetEvent event =
        ol.newDatasetEventBuilder()
            .eventTime(ZonedDateTime.parse("2024-03-01T10:00:00Z"))
            .dataset(
                ol.newStaticDatasetBuilder()
                    .namespace("postgres://my-host:5432")
                    .name("my_db.my_schema.events")
                    .facets(
                        ol.newDatasetFacetsBuilder()
                            .schema(
                                ol.newSchemaDatasetFacetBuilder()
                                    .fields(
                                        Collections.singletonList(
                                            ol.newSchemaDatasetFacetFieldsBuilder()
                                                .name("col_a")
                                                .type("string")
                                                .build()))
                                    .build())
                            .documentation(
                                ol.newDocumentationDatasetFacetBuilder()
                                    .description("Catalogued without a run")
                                    .build())
                            .build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        OpenLineageToDataHub.convertDatasetEventToMcps(event, config());

    assertTrue(hasAspect(mcps, "schemaMetadata"), "schema should be emitted");
    assertTrue(hasAspect(mcps, "datasetProperties"), "documentation should become properties");
    assertTrue(contains(mcps, "col_a"), "schema field should survive");
    assertTrue(contains(mcps, "Catalogued without a run"));

    // No job and no run means no job-shaped aspects at all.
    for (String aspect :
        new String[] {
          "dataJobInfo", "dataFlowInfo", "dataJobInputOutput", "dataProcessInstanceProperties"
        }) {
      assertFalse(hasAspect(mcps, aspect), aspect + " must not be emitted for a DatasetEvent");
    }
    assertTrue(
        mcps.stream().allMatch(m -> "dataset".equals(m.getEntityType())),
        "every proposal should target the dataset entity");
  }

  /**
   * materializeDataset decides whether lineage creates datasets as a side effect. A DatasetEvent's
   * facets are its whole payload, so with the flag off they must still be written; only the dataset
   * key and status writes are skipped.
   */
  @Test
  public void datasetEventFacetsAreWrittenWhenDatasetsAreNotMaterialized() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.DatasetEvent event =
        ol.newDatasetEventBuilder()
            .eventTime(ZonedDateTime.parse("2024-03-01T10:00:00Z"))
            .dataset(
                ol.newStaticDatasetBuilder()
                    .namespace("postgres://my-host:5432")
                    .name("my_db.my_schema.events")
                    .facets(
                        ol.newDatasetFacetsBuilder()
                            .documentation(
                                ol.newDocumentationDatasetFacetBuilder()
                                    .description("Catalogued without a run")
                                    .build())
                            .build())
                    .build())
            .build();
    DatahubOpenlineageConfig notMaterializing =
        DatahubOpenlineageConfig.builder()
            .fabricType(FabricType.PROD)
            .materializeDataset(false)
            .build();

    List<MetadataChangeProposal> mcps =
        OpenLineageToDataHub.convertDatasetEventToMcps(event, notMaterializing);

    assertTrue(hasAspect(mcps, "datasetProperties"), "documentation should become properties");
    assertFalse(hasAspect(mcps, "datasetKey"), "the dataset is not materialized");
    assertFalse(hasAspect(mcps, "status"), "the dataset is not materialized");
  }

  @Test
  public void datasetEventLifecycleChangeIsRecordedAsAnOperation() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.DatasetEvent event =
        ol.newDatasetEventBuilder()
            .eventTime(ZonedDateTime.parse("2024-03-01T10:00:00Z"))
            .dataset(
                ol.newStaticDatasetBuilder()
                    .namespace("postgres://my-host:5432")
                    .name("my_db.my_schema.events")
                    .facets(
                        ol.newDatasetFacetsBuilder()
                            .lifecycleStateChange(
                                ol.newLifecycleStateChangeDatasetFacetBuilder()
                                    .lifecycleStateChange(
                                        OpenLineage.LifecycleStateChangeDatasetFacet
                                            .LifecycleStateChange.DROP)
                                    .build())
                            .build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        OpenLineageToDataHub.convertDatasetEventToMcps(event, config());

    String operation =
        single(mcps, "operation").getAspect().getValue().asString(StandardCharsets.UTF_8);
    assertTrue(operation.contains("\"operationType\":\"DROP\""), operation);
    assertTrue(
        operation.contains(
            String.valueOf(ZonedDateTime.parse("2024-03-01T10:00:00Z").toInstant().toEpochMilli())),
        "the operation should be stamped with the event time: " + operation);
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void datasetEventWithoutADatasetIsRejected() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.DatasetEvent event =
        ol.newDatasetEventBuilder().eventTime(ZonedDateTime.now()).build();
    OpenLineageToDataHub.convertDatasetEventToMcps(event, config());
  }

  private static MetadataChangeProposal single(List<MetadataChangeProposal> mcps, String aspect) {
    List<MetadataChangeProposal> matches =
        mcps.stream().filter(m -> aspect.equals(m.getAspectName())).toList();
    assertEquals(matches.size(), 1, aspect);
    return matches.get(0);
  }

  private static JsonPatch toJsonPatch(MetadataChangeProposal mcp) {
    String payload = mcp.getAspect().getValue().asString(StandardCharsets.UTF_8);
    return Json.createPatch(Json.createReader(new StringReader(payload)).readArray());
  }

  private static boolean hasAspect(List<MetadataChangeProposal> mcps, String aspectName) {
    return mcps.stream().anyMatch(m -> aspectName.equals(m.getAspectName()));
  }

  private static boolean contains(List<MetadataChangeProposal> mcps, String needle) {
    return mcps.stream()
        .anyMatch(
            m ->
                (m.getAspect() != null
                        && m.getAspect()
                            .getValue()
                            .asString(StandardCharsets.UTF_8)
                            .contains(needle))
                    || (m.getEntityUrn() != null && m.getEntityUrn().toString().contains(needle)));
  }
}
