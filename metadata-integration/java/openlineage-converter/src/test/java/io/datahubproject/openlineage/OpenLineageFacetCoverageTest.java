package io.datahubproject.openlineage;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.InstitutionalMemoryMetadata;
import com.linkedin.common.InstitutionalMemoryMetadataArray;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataprocess.DataProcessInstanceInput;
import com.linkedin.dataprocess.DataProcessInstanceProperties;
import com.linkedin.dataprocess.DataProcessInstanceRelationships;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.patch.template.common.GenericPatchTemplate;
import com.linkedin.metadata.aspect.patch.template.dataprocess.DataProcessInstanceInputTemplate;
import com.linkedin.metadata.aspect.patch.template.dataprocess.DataProcessInstancePropertiesTemplate;
import com.linkedin.metadata.aspect.patch.template.dataprocess.DataProcessInstanceRelationshipsTemplate;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.datahubproject.openlineage.dataset.DatahubJob;
import io.openlineage.client.OpenLineage;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

/**
 * Covers the OpenLineage facets the converter previously discarded: output statistics and lifecycle
 * state on outputs, data-quality metrics, dataset-level tags/ownership/documentation, run-level
 * nominal time / external query / extraction errors, and the job's type and source-code location.
 */
public class OpenLineageFacetCoverageTest {

  private static final URI PRODUCER = URI.create("https://github.com/apache/airflow/tree/1.0.0");

  private static DatahubOpenlineageConfig config() {
    return config(false);
  }

  private static DatahubOpenlineageConfig config(boolean usePatch) {
    return DatahubOpenlineageConfig.builder()
        .fabricType(FabricType.PROD)
        .orchestrator("airflow")
        .materializeDataset(true)
        .includeSchemaMetadata(true)
        .usePatch(usePatch)
        .build();
  }

  @Test
  public void outputStatisticsAndLifecycleBecomeAnOperation() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.OutputDataset output =
        ol.newOutputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .lifecycleStateChange(
                        ol.newLifecycleStateChangeDatasetFacetBuilder()
                            .lifecycleStateChange(
                                OpenLineage.LifecycleStateChangeDatasetFacet.LifecycleStateChange
                                    .CREATE)
                            .build())
                    .build())
            .outputFacets(
                ol.newOutputDatasetOutputFacetsBuilder()
                    .outputStatistics(
                        ol.newOutputStatisticsOutputDatasetFacetBuilder()
                            .rowCount(1500L)
                            .size(2048L)
                            .build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(ol, baseEvent(ol).outputs(Collections.singletonList(output)).build());

    assertTrue(hasAspect(mcps, "operation"), "an operation aspect should be emitted");
    String operation = aspectJson(mcps, "operation");
    assertTrue(operation.contains("\"numAffectedRows\":1500"), operation);
    assertTrue(operation.contains("CREATE"), operation);
    assertTrue(operation.contains("2048"), "size should reach custom properties: " + operation);
  }

  @Test
  public void outputStatisticsWithoutLifecycleStillRecordsAWrite() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.OutputDataset output =
        ol.newOutputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .outputFacets(
                ol.newOutputDatasetOutputFacetsBuilder()
                    .outputStatistics(
                        ol.newOutputStatisticsOutputDatasetFacetBuilder().rowCount(7L).build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(ol, baseEvent(ol).outputs(Collections.singletonList(output)).build());

    String operation = aspectJson(mcps, "operation");
    assertTrue(
        operation.contains("UPDATE"), "no lifecycle facet should read as UPDATE: " + operation);
  }

  @Test
  public void inputsDoNotGetAnOperation() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.InputDataset input =
        ol.newInputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.source")
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(ol, baseEvent(ol).inputs(Collections.singletonList(input)).build());

    assertTrue(
        !hasAspect(mcps, "operation"), "a run reads inputs; only outputs record an operation");
  }

  @Test
  public void dataQualityMetricsBecomeADatasetProfile() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.DataQualityMetricsDatasetFacetColumnMetricsAdditional colA =
        ol.newDataQualityMetricsDatasetFacetColumnMetricsAdditionalBuilder()
            .nullCount(3L)
            .distinctCount(97L)
            .build();
    OpenLineage.DataQualityMetricsDatasetFacetColumnMetrics columnMetrics =
        ol.newDataQualityMetricsDatasetFacetColumnMetricsBuilder().put("col_a", colA).build();
    OpenLineage.InputDataset input =
        ol.newInputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .dataQualityMetrics(
                        ol.newDataQualityMetricsDatasetFacetBuilder()
                            .rowCount(100L)
                            .bytes(4096L)
                            .columnMetrics(columnMetrics)
                            .build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(ol, baseEvent(ol).inputs(Collections.singletonList(input)).build());

    String profile = aspectJson(mcps, "datasetProfile");
    assertTrue(profile.contains("\"rowCount\":100"), profile);
    assertTrue(profile.contains("\"sizeInBytes\":4096"), profile);
    assertTrue(profile.contains("col_a"), profile);
    assertTrue(profile.contains("\"nullCount\":3"), profile);
  }

  @Test
  public void inputFacetDataQualityMetricsBecomeADatasetProfile() throws Exception {
    // The spec's location for these metrics, and where Spark and Airflow send them.
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.InputDataset input =
        ol.newInputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .inputFacets(
                ol.newInputDatasetInputFacetsBuilder()
                    .dataQualityMetrics(
                        ol.newDataQualityMetricsInputDatasetFacetBuilder()
                            .rowCount(100L)
                            .columnMetrics(
                                ol.newDataQualityMetricsInputDatasetFacetColumnMetricsBuilder()
                                    .put(
                                        "col_a",
                                        ol.newDataQualityMetricsInputDatasetFacetColumnMetricsAdditionalBuilder()
                                            .nullCount(3L)
                                            .build())
                                    .build())
                            .build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(ol, baseEvent(ol).inputs(Collections.singletonList(input)).build());

    String profile = aspectJson(mcps, "datasetProfile");
    assertTrue(profile.contains("\"rowCount\":100"), profile);
    assertTrue(profile.contains("col_a"), profile);
    assertTrue(profile.contains("\"nullCount\":3"), profile);
  }

  @Test
  public void datasetTagsAndOwnershipReachTheDataset() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.InputDataset input =
        ol.newInputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .tags(
                        ol.newTagsDatasetFacetBuilder()
                            .tags(
                                Collections.singletonList(
                                    ol.newTagsDatasetFacetFieldsBuilder()
                                        .key("tier")
                                        .value("gold")
                                        .build()))
                            .build())
                    .ownership(
                        ol.newOwnershipDatasetFacetBuilder()
                            .owners(
                                Collections.singletonList(
                                    ol.newOwnershipDatasetFacetOwnersBuilder()
                                        .name("data_team")
                                        .type("TECHNICAL_OWNER")
                                        .build()))
                            .build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(ol, baseEvent(ol).inputs(Collections.singletonList(input)).build());

    String tags = datasetAspectJson(mcps, "globalTags");
    assertTrue(tags.contains("urn:li:tag:tier:gold"), tags);
    String ownership = datasetAspectJson(mcps, "ownership");
    assertTrue(ownership.contains("urn:li:corpuser:data_team"), ownership);
    assertTrue(ownership.contains("TECHNICAL_OWNER"), ownership);
  }

  @Test
  public void descriptiveDatasetFacetsBecomeDatasetProperties() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.InputDataset input =
        ol.newInputDatasetBuilder()
            .namespace("s3://my-bucket")
            .name("events")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .documentation(
                        ol.newDocumentationDatasetFacetBuilder()
                            .description("Raw event landing zone")
                            .build())
                    .storage(
                        ol.newStorageDatasetFacetBuilder()
                            .storageLayer("iceberg")
                            .fileFormat("parquet")
                            .build())
                    .datasetType(
                        ol.newDatasetTypeDatasetFacetBuilder().datasetType("TABLE").build())
                    .version(ol.newDatasetVersionDatasetFacetBuilder().datasetVersion("42").build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(ol, baseEvent(ol).inputs(Collections.singletonList(input)).build());

    String properties = datasetAspectJson(mcps, "datasetProperties");
    // A connector owns the description; the documentation facet must not take it over.
    assertTrue(!properties.contains("/description"), properties);
    assertTrue(!properties.contains("Raw event landing zone"), properties);
    assertTrue(properties.contains("iceberg"), properties);
    assertTrue(properties.contains("parquet"), properties);
    assertTrue(properties.contains("TABLE"), properties);
    assertTrue(properties.contains("42"), properties);

    // The facet is an entry of its own in the documentation aspect, keyed by its source so the
    // next run replaces it and nothing else.
    String documentation = datasetAspectJson(mcps, "documentation");
    assertTrue(documentation.contains("Raw event landing zone"), documentation);
    assertTrue(
        documentation.contains(
            "/documentations/" + OpenLineageToDataHub.OPENLINEAGE_DOCUMENTATION_SOURCE),
        documentation);
    assertTrue(documentation.contains("\"actor\":\"urn:li:corpuser:datahub\""), documentation);
  }

  @Test
  public void runDiagnosticsReachDataProcessInstanceProperties() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    ZonedDateTime nominal = ZonedDateTime.parse("2024-03-01T00:00:00Z");
    OpenLineage.RunFacets runFacets =
        ol.newRunFacetsBuilder()
            .nominalTime(
                ol.newNominalTimeRunFacetBuilder()
                    .nominalStartTime(nominal)
                    .nominalEndTime(nominal.plusHours(1))
                    .build())
            .externalQuery(
                ol.newExternalQueryRunFacetBuilder()
                    .externalQueryId("job_abc123")
                    .source("bigquery")
                    .build())
            .extractionError(
                ol.newExtractionErrorRunFacetBuilder()
                    .totalTasks(10L)
                    .failedTasks(2L)
                    .errors(
                        Collections.singletonList(
                            ol.newExtractionErrorRunFacetErrorsBuilder()
                                .errorMessage("could not parse statement")
                                .task("task_7")
                                .build()))
                    .build())
            .build();

    OpenLineage.RunEvent event =
        baseEvent(ol)
            .run(ol.newRunBuilder().runId(UUID.randomUUID()).facets(runFacets).build())
            .build();

    String dpiProperties = aspectJson(mcps(ol, event), "dataProcessInstanceProperties");
    assertTrue(dpiProperties.contains("2024-03-01T00:00"), dpiProperties);
    assertTrue(dpiProperties.contains("job_abc123"), dpiProperties);
    assertTrue(dpiProperties.contains("bigquery"), dpiProperties);
    assertTrue(dpiProperties.contains("could not parse statement"), dpiProperties);
    assertTrue(dpiProperties.contains("extractionErrorFailedTasks"), dpiProperties);
  }

  @Test
  public void runDiagnosticsSurviveALaterEventWithoutThemWhenPatching() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    UUID runId = UUID.randomUUID();
    ZonedDateTime nominal = ZonedDateTime.parse("2024-03-01T00:00:00Z");
    OpenLineage.RunEvent start =
        baseEvent(ol)
            .eventType(OpenLineage.RunEvent.EventType.START)
            .run(
                ol.newRunBuilder()
                    .runId(runId)
                    .facets(
                        ol.newRunFacetsBuilder()
                            .nominalTime(
                                ol.newNominalTimeRunFacetBuilder()
                                    .nominalStartTime(nominal)
                                    .build())
                            .build())
                    .build())
            .build();
    OpenLineage.RunEvent complete =
        baseEvent(ol).run(ol.newRunBuilder().runId(runId).build()).build();

    DatahubOpenlineageConfig config = config(true);
    DataProcessInstancePropertiesTemplate template = new DataProcessInstancePropertiesTemplate();
    DataProcessInstanceProperties stored = template.getDefault();
    for (OpenLineage.RunEvent event : new OpenLineage.RunEvent[] {start, complete}) {
      MetadataChangeProposal mcp =
          OpenLineageToDataHub.convertRunEventToJob(event, config).toMcps(config).stream()
              .filter(m -> "dataProcessInstanceProperties".equals(m.getAspectName()))
              .findFirst()
              .orElseThrow(() -> new AssertionError("no dataProcessInstanceProperties emitted"));
      assertEquals(mcp.getChangeType(), ChangeType.PATCH);
      stored = template.applyPatch(stored, PatchOperationUtils.convertToJsonPatch(mcp).getFirst());
    }

    assertEquals(stored.getName(), runId.toString());
    assertTrue(
        stored.getCustomProperties().values().stream().anyMatch(v -> v.contains("2024-03-01")),
        "the nominal time from the START event was dropped: " + stored.getCustomProperties());
  }

  @Test
  public void runInputsAndParentLinkSurviveALaterEventWithoutThemWhenPatching() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    UUID runId = UUID.randomUUID();
    UUID parentRunId = UUID.randomUUID();
    OpenLineage.ParentRunFacet parent =
        ol.newParentRunFacetBuilder()
            .job(ol.newParentRunFacetJobBuilder().namespace("ns").name("my_flow").build())
            .run(ol.newParentRunFacetRunBuilder().runId(parentRunId).build())
            .build();
    OpenLineage.RunEvent start =
        baseEvent(ol)
            .eventType(OpenLineage.RunEvent.EventType.START)
            .run(
                ol.newRunBuilder()
                    .runId(runId)
                    .facets(ol.newRunFacetsBuilder().parent(parent).build())
                    .build())
            .inputs(
                List.of(
                    ol.newInputDatasetBuilder()
                        .namespace("postgres://my-host:5432")
                        .name("my_db.my_schema.events")
                        .build()))
            .build();
    // Spark and others send the parent and the inputs on some events of a run only.
    OpenLineage.RunEvent complete =
        baseEvent(ol).run(ol.newRunBuilder().runId(runId).build()).build();

    DatahubOpenlineageConfig config = config(true);
    DataProcessInstanceInputTemplate inputTemplate = new DataProcessInstanceInputTemplate();
    DataProcessInstanceRelationshipsTemplate relationshipsTemplate =
        new DataProcessInstanceRelationshipsTemplate();
    DataProcessInstanceInput inputs = inputTemplate.getDefault();
    DataProcessInstanceRelationships relationships = relationshipsTemplate.getDefault();
    for (OpenLineage.RunEvent event : new OpenLineage.RunEvent[] {start, complete}) {
      for (MetadataChangeProposal mcp :
          OpenLineageToDataHub.convertRunEventToJob(event, config).toMcps(config)) {
        if ("dataProcessInstanceInput".equals(mcp.getAspectName())) {
          assertEquals(mcp.getChangeType(), ChangeType.PATCH);
          inputs =
              inputTemplate.applyPatch(
                  inputs, PatchOperationUtils.convertToJsonPatch(mcp).getFirst());
        } else if ("dataProcessInstanceRelationships".equals(mcp.getAspectName())) {
          assertEquals(mcp.getChangeType(), ChangeType.PATCH);
          relationships =
              relationshipsTemplate.applyPatch(
                  relationships, PatchOperationUtils.convertToJsonPatch(mcp).getFirst());
        }
      }
    }

    assertEquals(inputs.getInputs().size(), 1, "the START event's input was dropped");
    assertTrue(inputs.getInputs().get(0).toString().contains("my_db.my_schema.events"));
    assertNotNull(relationships.getParentTemplate());
    assertNotNull(relationships.getParentInstance(), "the parent run link from START was dropped");
    assertTrue(relationships.getParentInstance().toString().contains(parentRunId.toString()));
  }

  @Test
  public void jobTypeAndSourceCodeLocationReachTheDataJob() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.JobFacets jobFacets =
        ol.newJobFacetsBuilder()
            .jobType(
                ol.newJobTypeJobFacetBuilder()
                    .processingType("STREAMING")
                    .integration("SPARK")
                    .jobType("QUERY")
                    .build())
            .sourceCodeLocation(
                ol.newSourceCodeLocationJobFacetBuilder()
                    .type("git")
                    .url(URI.create("https://github.com/my-org/my-repo"))
                    .branch("main")
                    .build())
            .build();

    OpenLineage.RunEvent event =
        baseEvent(ol)
            .job(ol.newJobBuilder().namespace("ns").name("job").facets(jobFacets).build())
            .build();

    List<MetadataChangeProposal> mcps = mcps(ol, event);

    String jobInfo = aspectJson(mcps, "dataJobInfo");
    assertTrue(jobInfo.contains("STREAMING"), jobInfo);
    assertTrue(jobInfo.contains("SPARK"), jobInfo);

    String memory = aspectJson(mcps, "institutionalMemory");
    assertTrue(memory.contains("https://github.com/my-org/my-repo"), memory);
    assertTrue(memory.contains("main"), memory);
  }

  @Test
  public void eventsWithoutTheNewFacetsAreUnchanged() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.InputDataset input =
        ol.newInputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(ol, baseEvent(ol).inputs(Collections.singletonList(input)).build());

    // Additive change: an event carrying none of the new facets emits none of the new aspects.
    for (String aspect :
        new String[] {"operation", "datasetProfile", "institutionalMemory", "datasetProperties"}) {
      assertTrue(!hasAspect(mcps, aspect), aspect + " should not be emitted without its facet");
    }
    assertNotNull(aspectJson(mcps, "dataJobInfo"));
  }

  @Test
  public void datasetTagsAndOwnershipUsePatchSoOtherSourcesSurvive() throws Exception {
    // A full upsert of globalTags/ownership/documentation would erase whatever another
    // connector had already written to the same dataset. In patch mode these must be patches.
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.InputDataset input =
        ol.newInputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .tags(
                        ol.newTagsDatasetFacetBuilder()
                            .tags(
                                Collections.singletonList(
                                    ol.newTagsDatasetFacetFieldsBuilder()
                                        .key("tier")
                                        .value("gold")
                                        .build()))
                            .build())
                    .ownership(
                        ol.newOwnershipDatasetFacetBuilder()
                            .owners(
                                Collections.singletonList(
                                    ol.newOwnershipDatasetFacetOwnersBuilder()
                                        .name("data_team")
                                        .build()))
                            .build())
                    .documentation(
                        ol.newDocumentationDatasetFacetBuilder().description("desc").build())
                    .build())
            .build();

    // usePatch=false is the Spark agent's default; UI-added tags and owners must survive it too.
    for (boolean usePatch : new boolean[] {true, false}) {
      DatahubOpenlineageConfig config = config(usePatch);
      DatahubJob job =
          OpenLineageToDataHub.convertRunEventToJob(
              baseEvent(ol).inputs(Collections.singletonList(input)).build(), config);

      for (String aspect : new String[] {"globalTags", "ownership", "documentation"}) {
        MetadataChangeProposal mcp =
            job.toMcps(config).stream()
                .filter(
                    m -> aspect.equals(m.getAspectName()) && "dataset".equals(m.getEntityType()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no dataset " + aspect + " emitted"));
        assertEquals(
            mcp.getChangeType(),
            ChangeType.PATCH,
            aspect + " must be patched, not overwritten, with usePatch=" + usePatch);
      }
    }
  }

  @Test
  public void sourceCodeLinkIsPatchedSoUserLinksSurvive() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    String url = "https://github.com/my-org/my-repo";
    InstitutionalMemory existing =
        new InstitutionalMemory()
            .setElements(
                new InstitutionalMemoryMetadataArray(
                    link("https://wiki.example.com/runbook", "Runbook"),
                    link(url, "Source code location (branch old-branch)")));

    for (boolean usePatch : new boolean[] {true, false}) {
      DatahubOpenlineageConfig config = config(usePatch);
      OpenLineage.RunEvent event =
          baseEvent(ol)
              .job(
                  ol.newJobBuilder()
                      .namespace("ns")
                      .name("job")
                      .facets(
                          ol.newJobFacetsBuilder()
                              .sourceCodeLocation(
                                  ol.newSourceCodeLocationJobFacetBuilder()
                                      .type("git")
                                      .url(URI.create(url))
                                      .branch("main")
                                      .build())
                              .build())
                      .build())
              .build();
      MetadataChangeProposal mcp =
          OpenLineageToDataHub.convertRunEventToJob(event, config).toMcps(config).stream()
              .filter(m -> "institutionalMemory".equals(m.getAspectName()))
              .findFirst()
              .orElseThrow(() -> new AssertionError("no institutionalMemory emitted"));
      assertEquals(mcp.getChangeType(), ChangeType.PATCH, "usePatch=" + usePatch);

      InstitutionalMemory result = applyLikeTheServer(mcp, existing.copy());
      List<String> links =
          result.getElements().stream()
              .map(e -> e.getUrl().toString() + " | " + e.getDescription())
              .collect(Collectors.toList());
      assertEquals(links.size(), 2, links.toString());
      assertTrue(links.contains("https://wiki.example.com/runbook | Runbook"), links.toString());
      assertTrue(
          links.stream().anyMatch(l -> l.startsWith(url) && l.contains("main")),
          "the source link should move to the new branch: " + links);
    }
  }

  @Test
  public void sshRepoUrlIsSkippedWithoutFailingTheConversion() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.RunEvent event =
        baseEvent(ol)
            .job(
                ol.newJobBuilder()
                    .namespace("ns")
                    .name("job")
                    .facets(
                        ol.newJobFacetsBuilder()
                            .sourceCodeLocation(
                                ol.newSourceCodeLocationJobFacetBuilder()
                                    .type("git")
                                    .repoUrl("git@github.com:my-org/my-repo.git")
                                    .build())
                            .build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps = mcps(ol, event);

    assertTrue(!hasAspect(mcps, "institutionalMemory"), "an ssh URL cannot be stored as a link");
    assertNotNull(aspectJson(mcps, "dataJobInfo"));
  }

  @Test
  public void aDatasetReadAndWrittenByOneEventEmitsItsFacetAspectsOnce() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.DatasetFacets facets =
        ol.newDatasetFacetsBuilder()
            .tags(
                ol.newTagsDatasetFacetBuilder()
                    .tags(
                        Collections.singletonList(
                            ol.newTagsDatasetFacetFieldsBuilder()
                                .key("tier")
                                .value("gold")
                                .build()))
                    .build())
            .documentation(ol.newDocumentationDatasetFacetBuilder().description("desc").build())
            .build();
    OpenLineage.InputDataset input =
        ol.newInputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .facets(facets)
            .build();
    OpenLineage.OutputDataset output =
        ol.newOutputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .facets(facets)
            .outputFacets(
                ol.newOutputDatasetOutputFacetsBuilder()
                    .outputStatistics(
                        ol.newOutputStatisticsOutputDatasetFacetBuilder().rowCount(5L).build())
                    .build())
            .build();

    List<MetadataChangeProposal> mcps =
        mcps(
            ol,
            baseEvent(ol)
                .inputs(Collections.singletonList(input))
                .outputs(Collections.singletonList(output))
                .build());

    for (String aspect : new String[] {"globalTags", "documentation"}) {
      long count =
          mcps.stream()
              .filter(m -> aspect.equals(m.getAspectName()) && "dataset".equals(m.getEntityType()))
              .count();
      assertEquals(count, 1L, aspect + " was emitted once per side of the event");
    }
    // The output side carries facets the input does not; they must not be deduplicated away.
    assertTrue(hasAspect(mcps, "operation"), "the write's operation was dropped");
  }

  @Test
  public void lifecycleDetailSurvivesTheOperationTypeCollapse() throws Exception {
    // TRUNCATE has no DataHub equivalent and maps to DELETE; the original word must not be lost.
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.OutputDataset output =
        ol.newOutputDatasetBuilder()
            .namespace("postgres://my-host:5432")
            .name("my_db.my_schema.events")
            .facets(
                ol.newDatasetFacetsBuilder()
                    .lifecycleStateChange(
                        ol.newLifecycleStateChangeDatasetFacetBuilder()
                            .lifecycleStateChange(
                                OpenLineage.LifecycleStateChangeDatasetFacet.LifecycleStateChange
                                    .TRUNCATE)
                            .build())
                    .build())
            .build();

    String operation =
        aspectJson(
            mcps(ol, baseEvent(ol).outputs(Collections.singletonList(output)).build()),
            "operation");
    assertTrue(operation.contains("DELETE"), operation);
    assertTrue(
        operation.contains("TRUNCATE"), "original lifecycle word should survive: " + operation);
  }

  // ---- helpers ----

  private static OpenLineage.RunEventBuilder baseEvent(OpenLineage ol) {
    return ol.newRunEventBuilder()
        .eventType(OpenLineage.RunEvent.EventType.COMPLETE)
        .eventTime(ZonedDateTime.parse("2024-03-01T10:00:00Z"))
        .run(ol.newRunBuilder().runId(UUID.randomUUID()).build())
        .job(
            ol.newJobBuilder()
                .namespace("ns")
                .name("job")
                .facets(ol.newJobFacetsBuilder().build())
                .build())
        .inputs(Collections.emptyList())
        .outputs(Collections.emptyList());
  }

  private static List<MetadataChangeProposal> mcps(OpenLineage ol, OpenLineage.RunEvent event)
      throws IOException, URISyntaxException {
    DatahubOpenlineageConfig config = config();
    DatahubJob job = OpenLineageToDataHub.convertRunEventToJob(event, config);
    return job.toMcps(config);
  }

  private static InstitutionalMemoryMetadata link(String url, String description) {
    return new InstitutionalMemoryMetadata()
        .setUrl(new Url(url))
        .setDescription(description)
        .setCreateStamp(
            new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:jdoe")));
  }

  /** Applies the patch the way GMS does for a builder payload that carries arrayPrimaryKeys. */
  private static InstitutionalMemory applyLikeTheServer(
      MetadataChangeProposal mcp, InstitutionalMemory current) throws IOException {
    GenericJsonPatch generic =
        PatchOperationUtils.convertToJsonPatch(mcp)
            .getSecond()
            .orElseThrow(() -> new AssertionError("expected a keyed patch payload"));
    return GenericPatchTemplate.<InstitutionalMemory>builder()
        .genericJsonPatch(generic)
        .templateType(InstitutionalMemory.class)
        .templateDefault(
            new InstitutionalMemory().setElements(new InstitutionalMemoryMetadataArray()))
        .build()
        .applyPatch(current);
  }

  private static boolean hasAspect(List<MetadataChangeProposal> mcps, String aspectName) {
    return mcps.stream().anyMatch(m -> aspectName.equals(m.getAspectName()));
  }

  private static String aspectJson(List<MetadataChangeProposal> mcps, String aspectName) {
    return mcps.stream()
        .filter(m -> aspectName.equals(m.getAspectName()) && m.getAspect() != null)
        .map(m -> m.getAspect().getValue().asString(StandardCharsets.UTF_8))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no " + aspectName + " aspect emitted"));
  }

  /**
   * Same as {@link #aspectJson} but restricted to dataset entities, since job and dataset share
   * aspect names such as {@code globalTags} and {@code ownership}.
   */
  private static String datasetAspectJson(List<MetadataChangeProposal> mcps, String aspectName) {
    return mcps.stream()
        .filter(
            m ->
                aspectName.equals(m.getAspectName())
                    && m.getAspect() != null
                    && "dataset".equals(m.getEntityType()))
        .map(m -> m.getAspect().getValue().asString(StandardCharsets.UTF_8))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no dataset " + aspectName + " aspect emitted"));
  }
}
