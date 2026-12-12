package datahub.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.InstitutionalMemoryMetadata;
import com.linkedin.common.InstitutionalMemoryMetadataArray;
import com.linkedin.common.Operation;
import com.linkedin.common.OperationType;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.UrnArray;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.DataJobUrn;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataprocess.DataProcessInstanceProperties;
import com.linkedin.dataprocess.DataProcessInstanceRelationships;
import com.linkedin.dataset.DatasetProperties;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.datahubproject.openlineage.dataset.DatahubDataset;
import io.datahubproject.openlineage.dataset.DatahubJob;
import io.openlineage.client.OpenLineage;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Spark coalesces OpenLineage events by default, so anything the coalescer fails to carry across is
 * converted and then silently dropped. That has now happened twice — once for dataset facets, once
 * for job-level ones — so the merge is pinned here rather than left to the Docker-bound smoke test.
 */
class DatahubEventEmitterCoalesceTest {

  private static DatahubJob decoratedJob() throws URISyntaxException {
    DatahubJob job = DatahubJob.builder().build();

    InstitutionalMemoryMetadata link = new InstitutionalMemoryMetadata();
    link.setUrl(new Url("https://github.com/acme/repo"));
    link.setDescription("Source code");
    job.setJobInstitutionalMemory(
        new InstitutionalMemory().setElements(new InstitutionalMemoryMetadataArray(link)));

    job.setJobGlobalTags(
        new GlobalTags()
            .setTags(
                new TagAssociationArray(
                    new TagAssociation().setTag(TagUrn.createFromString("urn:li:tag:pii")))));

    job.setJobOwnership(
        new Ownership()
            .setOwners(
                new OwnerArray(
                    new Owner()
                        .setOwner(Urn.createFromString("urn:li:corpuser:alice"))
                        .setType(OwnershipType.DEVELOPER))));
    return job;
  }

  @Test
  void testJobDecorationSurvivesCoalescing() throws URISyntaxException {
    // The event that carried the facets is not the one the coalesced job was seeded from.
    DatahubJob coalesced = DatahubJob.builder().build();

    DatahubEventEmitter.mergeJobDecoration(coalesced, decoratedJob());

    assertNotNull(coalesced.getJobInstitutionalMemory(), "sourceCodeLocation link was dropped");
    assertEquals(
        "https://github.com/acme/repo",
        coalesced.getJobInstitutionalMemory().getElements().get(0).getUrl().toString());
    assertNotNull(coalesced.getJobGlobalTags(), "job tags were dropped");
    assertNotNull(coalesced.getJobOwnership(), "job owners were dropped");
  }

  @Test
  void testFirstEventWinsSoLaterEmptyEventsCannotClearDecoration() throws Exception {
    DatahubJob coalesced = DatahubJob.builder().build();
    DatahubEventEmitter.mergeJobDecoration(coalesced, decoratedJob());

    // A later event in the same run carries no facets at all; it must not undo the first.
    DatahubEventEmitter.mergeJobDecoration(coalesced, convertedJobWithoutFacets());

    assertNotNull(coalesced.getJobInstitutionalMemory());
    assertNotNull(coalesced.getJobGlobalTags());
    assertNotNull(coalesced.getJobOwnership());
  }

  @Test
  void testOwnersFromALaterEventSurviveAnEarlierEventWithoutThem() throws Exception {
    // Spark's START event usually has no ownership facet; the owners arrive on a later event.
    DatahubJob coalesced = DatahubJob.builder().build();
    DatahubEventEmitter.mergeJobDecoration(coalesced, convertedJobWithoutFacets());
    DatahubEventEmitter.mergeJobDecoration(coalesced, decoratedJob());

    assertNotNull(coalesced.getJobOwnership(), "job owners were dropped");
    assertEquals(
        "urn:li:corpuser:alice",
        coalesced.getJobOwnership().getOwners().get(0).getOwner().toString());
  }

  /** A job converted from an OpenLineage event that carries no job facets. */
  private static DatahubJob convertedJobWithoutFacets() throws Exception {
    OpenLineage ol = new OpenLineage(URI.create("https://github.com/OpenLineage/OpenLineage"));
    OpenLineage.RunEvent event =
        ol.newRunEventBuilder()
            .eventType(OpenLineage.RunEvent.EventType.START)
            .eventTime(ZonedDateTime.parse("2024-03-01T10:00:00Z"))
            .run(ol.newRunBuilder().runId(UUID.randomUUID()).build())
            .job(
                ol.newJobBuilder()
                    .namespace("ns")
                    .name("job")
                    .facets(ol.newJobFacetsBuilder().build())
                    .build())
            .inputs(Collections.emptyList())
            .outputs(Collections.emptyList())
            .build();
    return OpenLineageToDataHub.convertRunEventToJob(
        event,
        DatahubOpenlineageConfig.builder()
            .fabricType(FabricType.PROD)
            .orchestrator("spark")
            .build());
  }

  private static DatahubDataset datasetWithOperationAt(long timestamp) throws URISyntaxException {
    DatasetUrn urn =
        new DatasetUrn(new DataPlatformUrn("s3"), "my_db.my_schema.events", FabricType.PROD);
    Operation operation =
        new Operation()
            .setTimestampMillis(timestamp)
            .setOperationType(OperationType.INSERT)
            .setLastUpdatedTimestamp(timestamp);
    return DatahubDataset.builder().urn(urn).operation(operation).build();
  }

  /**
   * Operation and DatasetProfile are timeseries aspects, so each execution's point stands on its
   * own. Overwriting on merge meant a coalesced run that wrote the same dataset several times kept
   * only the last point and reported a single write.
   */
  @Test
  void testTimeseriesPointsAccumulateAcrossCoalescedEvents() throws URISyntaxException {
    Set<DatahubDataset> coalesced = new LinkedHashSet<>();
    coalesced.add(datasetWithOperationAt(1000L));

    DatahubEventEmitter.mergeDatasets(
        new LinkedHashSet<>(java.util.Collections.singletonList(datasetWithOperationAt(2000L))),
        coalesced);

    DatahubDataset merged = coalesced.iterator().next();
    assertEquals(2, merged.getOperations().size(), "the earlier execution's point was dropped");
    assertEquals(1000L, merged.getOperations().get(0).getTimestampMillis());
    assertEquals(2000L, merged.getOperations().get(1).getTimestampMillis());
  }

  @Test
  void testRepeatedCoalescingDoesNotReappendPoints() throws URISyntaxException {
    // Periodic coalescing merges the same stored events into a fresh job on every emission.
    Set<DatahubDataset> firstEvent =
        new LinkedHashSet<>(Collections.singletonList(datasetWithOperationAt(1000L)));
    Set<DatahubDataset> secondEvent =
        new LinkedHashSet<>(Collections.singletonList(datasetWithOperationAt(2000L)));

    for (int emission = 1; emission <= 3; emission++) {
      Set<DatahubDataset> coalesced = new LinkedHashSet<>();
      DatahubEventEmitter.mergeDatasets(firstEvent, coalesced);
      DatahubEventEmitter.mergeDatasets(secondEvent, coalesced);

      assertEquals(
          2,
          coalesced.iterator().next().getOperations().size(),
          "emission " + emission + " re-appended points from an earlier emission");
    }
    assertEquals(1, firstEvent.iterator().next().getOperations().size());
  }

  @Test
  void testDatasetPropertiesMergeAcrossCoalescedEvents() throws URISyntaxException {
    DatasetUrn urn =
        new DatasetUrn(new DataPlatformUrn("s3"), "my_db.my_schema.events", FabricType.PROD);
    DatasetProperties first =
        new DatasetProperties()
            .setDescription("Raw events")
            .setCustomProperties(new StringMap(Map.of("storageLayer", "iceberg", "version", "1")));
    DatasetProperties second =
        new DatasetProperties().setCustomProperties(new StringMap(Map.of("version", "2")));

    Set<DatahubDataset> coalesced = new LinkedHashSet<>();
    DatahubEventEmitter.mergeDatasets(
        Set.of(DatahubDataset.builder().urn(urn).properties(first).build()), coalesced);
    DatahubEventEmitter.mergeDatasets(
        Set.of(DatahubDataset.builder().urn(urn).properties(second).build()), coalesced);

    DatasetProperties merged = coalesced.iterator().next().getProperties();
    assertEquals("Raw events", merged.getDescription(), "the earlier description was dropped");
    assertEquals("iceberg", merged.getCustomProperties().get("storageLayer"));
    assertEquals("2", merged.getCustomProperties().get("version"), "the later value should win");
    assertEquals("1", first.getCustomProperties().get("version"), "a stored event was mutated");
  }

  @Test
  void testRunDiagnosticsFromEveryEventSurviveCoalescing() throws URISyntaxException {
    DatahubJob first = DatahubJob.builder().build();
    first.setEventTime(1000L);
    first.setDataProcessInstanceProperties(
        runProperties(Map.of("nominalStartTime", "2024-03-01T00:00Z", "state", "START")));
    DatahubJob last = DatahubJob.builder().build();
    last.setEventTime(2000L);
    last.setDataProcessInstanceProperties(runProperties(Map.of("state", "COMPLETE")));

    DatahubJob coalesced = DatahubJob.builder().build();
    coalesced.setJobUrn(
        DataJobUrn.createFromString("urn:li:dataJob:(urn:li:dataFlow:(spark,my_app,PROD),my_app)"));
    DatahubEventEmitter.mergeDataProcessInstance(coalesced, first);
    DatahubEventEmitter.mergeDataProcessInstance(coalesced, last);

    Map<String, String> merged = coalesced.getDataProcessInstanceProperties().getCustomProperties();
    assertEquals("2024-03-01T00:00Z", merged.get("nominalStartTime"), "a diagnostic was dropped");
    assertEquals("COMPLETE", merged.get("state"), "the latest event's value should win");
    assertEquals(1, last.getDataProcessInstanceProperties().getCustomProperties().size());
  }

  @Test
  void testParentRunLinkSurvivesALaterEventWithoutIt() throws URISyntaxException {
    Urn parentRun = UrnUtils.getUrn("urn:li:dataProcessInstance:parent_run");
    DatahubJob first = DatahubJob.builder().build();
    first.setEventTime(1000L);
    first.setDataProcessInstanceRelationships(
        new DataProcessInstanceRelationships()
            .setUpstreamInstances(new UrnArray())
            .setParentInstance(parentRun));
    DatahubJob last = DatahubJob.builder().build();
    last.setEventTime(2000L);

    DatahubJob coalesced = DatahubJob.builder().build();
    coalesced.setJobUrn(
        DataJobUrn.createFromString("urn:li:dataJob:(urn:li:dataFlow:(spark,my_app,PROD),my_app)"));
    DatahubEventEmitter.mergeDataProcessInstance(coalesced, first);
    DatahubEventEmitter.mergeDataProcessInstance(coalesced, last);

    assertEquals(
        parentRun,
        coalesced.getDataProcessInstanceRelationships().getParentInstance(),
        "the parent run link from the earlier event was dropped");
  }

  private static DataProcessInstanceProperties runProperties(Map<String, String> custom) {
    return new DataProcessInstanceProperties()
        .setName("run")
        .setCreated(
            new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")))
        .setCustomProperties(new StringMap(custom));
  }
}
