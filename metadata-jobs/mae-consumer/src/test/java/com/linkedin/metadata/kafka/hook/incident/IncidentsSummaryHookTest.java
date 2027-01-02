package com.linkedin.metadata.kafka.hook.incident;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.kafka.hook.EntityRegistryTestUtil.*;
import static com.linkedin.metadata.kafka.hook.RetiredTargetsTestContexts.RETIRED_URN;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;

import com.google.common.collect.ImmutableList;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.IncidentSummaryDetails;
import com.linkedin.common.IncidentSummaryDetailsArray;
import com.linkedin.common.IncidentsSummary;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.incident.IncidentInfo;
import com.linkedin.incident.IncidentSource;
import com.linkedin.incident.IncidentSourceType;
import com.linkedin.incident.IncidentState;
import com.linkedin.incident.IncidentStatus;
import com.linkedin.incident.IncidentType;
import com.linkedin.metadata.kafka.hook.RetiredTargetsTestContexts;
import com.linkedin.metadata.service.IncidentService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class IncidentsSummaryHookTest {
  private static final Urn TEST_EXISTING_INCIDENT_URN = UrnUtils.getUrn("urn:li:incident:existing");
  private static final Urn TEST_INCIDENT_URN = UrnUtils.getUrn("urn:li:incident:test");
  private static final Urn TEST_DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD)");
  private static final Urn TEST_DATASET_2_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,name2,PROD)");
  private static final String TEST_INCIDENT_TYPE = "TestType";
  private OperationContext opContext;

  @BeforeTest
  public void setup() {
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
  }

  @Test
  public void testInvokeNotEnabled() throws Exception {
    IncidentInfo incidentInfo =
        mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);

    IncidentService service = mockIncidentService(new IncidentsSummary(), incidentInfo);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, false, 100).init(opContext);

    final MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, incidentInfo);
    hook.invoke(opContext, event);
    Mockito.verify(service, Mockito.times(0)).getIncidentInfo(any(OperationContext.class), any());
  }

  @Test
  public void testInvokeNotEligibleChange() throws Exception {
    IncidentInfo info =
        mockIncidentInfo(
            ImmutableList.of(TEST_DATASET_URN, TEST_DATASET_2_URN), IncidentState.ACTIVE);
    IncidentService service = mockIncidentService(new IncidentsSummary(), info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);

    // Case 1: Incorrect aspect
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_KEY_ASPECT_NAME, ChangeType.UPSERT, new IncidentInfo());
    hook.invoke(opContext, event);
    Mockito.verify(service, Mockito.times(0)).getIncidentInfo(any(OperationContext.class), any());

    // Case 2: Run Event But Delete
    event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.DELETE, info);
    hook.invoke(opContext, event);
    Mockito.verify(service, Mockito.times(0)).getIncidentInfo(any(OperationContext.class), any());
  }

  @DataProvider(name = "incidentsSummaryBaseProvider")
  static Object[][] incidentsSummaryBaseProvider() {
    return new Object[][] {
      new Object[] {null},
      new Object[] {
        new IncidentsSummary()
            .setActiveIncidentDetails(new IncidentSummaryDetailsArray())
            .setResolvedIncidentDetails(new IncidentSummaryDetailsArray())
      },
      new Object[] {
        new IncidentsSummary()
            .setActiveIncidentDetails(
                new IncidentSummaryDetailsArray(
                    ImmutableList.of(
                        new IncidentSummaryDetails()
                            .setUrn(TEST_EXISTING_INCIDENT_URN)
                            .setType(TEST_INCIDENT_TYPE)
                            .setCreatedAt(0L))))
            .setResolvedIncidentDetails(new IncidentSummaryDetailsArray())
      },
      new Object[] {
        new IncidentsSummary()
            .setActiveIncidentDetails(new IncidentSummaryDetailsArray())
            .setResolvedIncidentDetails(
                new IncidentSummaryDetailsArray(
                    ImmutableList.of(
                        new IncidentSummaryDetails()
                            .setUrn(TEST_EXISTING_INCIDENT_URN)
                            .setType(TEST_INCIDENT_TYPE)
                            .setCreatedAt(0L))))
      },
      new Object[] {
        new IncidentsSummary()
            .setActiveIncidentDetails(
                new IncidentSummaryDetailsArray(
                    ImmutableList.of(
                        new IncidentSummaryDetails()
                            .setUrn(TEST_INCIDENT_URN)
                            .setType(TEST_INCIDENT_TYPE)
                            .setCreatedAt(0L))))
            .setResolvedIncidentDetails(
                new IncidentSummaryDetailsArray(
                    ImmutableList.of(
                        new IncidentSummaryDetails()
                            .setUrn(TEST_INCIDENT_URN)
                            .setType(TEST_INCIDENT_TYPE)
                            .setCreatedAt(0L))))
      }
    };
  }

  @Test(dataProvider = "incidentsSummaryBaseProvider")
  public void testInvokeIncidentRunEventActive(IncidentsSummary summary) throws Exception {
    IncidentInfo info =
        mockIncidentInfo(
            ImmutableList.of(TEST_DATASET_URN, TEST_DATASET_2_URN), IncidentState.ACTIVE);
    IncidentService service = mockIncidentService(summary, info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    final MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    hook.invoke(opContext, event);
    Mockito.verify(service, Mockito.times(1))
        .getIncidentInfo(any(OperationContext.class), eq(TEST_INCIDENT_URN));
    Mockito.verify(service, Mockito.times(1))
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_URN));
    Mockito.verify(service, Mockito.times(1))
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_2_URN));

    if (summary == null) {
      summary = new IncidentsSummary();
    }
    IncidentsSummary expectedSummary = new IncidentsSummary(summary.data());
    expectedSummary.setActiveIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummary.getActiveIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));
    expectedSummary.setResolvedIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummary.getResolvedIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));
    expectedSummary
        .getActiveIncidentDetails()
        .add(buildIncidentSummaryDetails(TEST_INCIDENT_URN, info));

    // Ensure we ingested a new aspect.
    Mockito.verify(service, Mockito.times(1))
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_URN),
            eq(expectedSummary),
            nullable(String.class));
    Mockito.verify(service, Mockito.times(1))
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_2_URN),
            eq(expectedSummary),
            nullable(String.class));
  }

  @Test(dataProvider = "incidentsSummaryBaseProvider")
  public void testInvokeIncidentRunEventResolved(IncidentsSummary summary) throws Exception {
    IncidentInfo info =
        mockIncidentInfo(
            ImmutableList.of(TEST_DATASET_URN, TEST_DATASET_2_URN), IncidentState.RESOLVED);
    IncidentService service = mockIncidentService(summary, info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    final MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    hook.invoke(opContext, event);
    Mockito.verify(service, Mockito.times(1))
        .getIncidentInfo(any(OperationContext.class), eq(TEST_INCIDENT_URN));
    Mockito.verify(service, Mockito.times(1))
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_URN));
    Mockito.verify(service, Mockito.times(1))
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_2_URN));

    if (summary == null) {
      summary = new IncidentsSummary();
    }
    IncidentsSummary expectedSummary = new IncidentsSummary(summary.data());
    expectedSummary.setActiveIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummary.getActiveIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));
    expectedSummary.setResolvedIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummary.getResolvedIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));
    expectedSummary
        .getResolvedIncidentDetails()
        .add(buildIncidentSummaryDetails(TEST_INCIDENT_URN, info));

    // Ensure we ingested a new aspect.
    Mockito.verify(service, Mockito.times(1))
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_URN),
            eq(expectedSummary),
            nullable(String.class));
    Mockito.verify(service, Mockito.times(1))
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_2_URN),
            eq(expectedSummary),
            nullable(String.class));
  }

  @Test(dataProvider = "incidentsSummaryBaseProvider")
  public void testInvokeIncidentResourcesChanged(IncidentsSummary summary) throws Exception {
    final IncidentInfo info =
        mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.RESOLVED);
    final IncidentInfo prevIncidentInfo =
        mockIncidentInfo(
            ImmutableList.of(TEST_DATASET_URN, TEST_DATASET_2_URN), IncidentState.ACTIVE);

    IncidentService service = mockIncidentService(summary, info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    final MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN,
            INCIDENT_INFO_ASPECT_NAME,
            ChangeType.UPSERT,
            info,
            prevIncidentInfo);
    hook.invoke(opContext, event);
    // No summary to remove from: dataset 2 is left without one.
    final int dataset2Updates = summary == null ? 0 : 1;
    if (summary == null) {
      summary = new IncidentsSummary();
    }

    // first we update dataset 2
    Mockito.verify(service, Mockito.times(1))
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_2_URN));
    // incident completely gone
    IncidentsSummary expectedSummaryDataset2 = new IncidentsSummary(summary.data());
    expectedSummaryDataset2.setActiveIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummaryDataset2.getActiveIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));
    expectedSummaryDataset2.setResolvedIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummaryDataset2.getResolvedIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));

    Mockito.verify(service, Mockito.times(1))
        .getIncidentInfo(any(OperationContext.class), eq(TEST_INCIDENT_URN));
    Mockito.verify(service, Mockito.times(dataset2Updates))
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_2_URN),
            eq(expectedSummaryDataset2),
            nullable(String.class));

    // then we update dataset 1
    Mockito.verify(service, Mockito.times(1))
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_URN));

    // incident in resolved list
    IncidentsSummary expectedSummary = new IncidentsSummary(summary.data());
    expectedSummary.setActiveIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummary.getActiveIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));
    expectedSummary.setResolvedIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummary.getResolvedIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));
    expectedSummary
        .getResolvedIncidentDetails()
        .add(buildIncidentSummaryDetails(TEST_INCIDENT_URN, info));

    Mockito.verify(service, Mockito.times(1))
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_URN),
            eq(expectedSummary),
            nullable(String.class));
  }

  @Test(dataProvider = "incidentsSummaryBaseProvider")
  public void testInvokeIncidentSoftDeleted(IncidentsSummary summary) throws Exception {
    IncidentInfo info =
        mockIncidentInfo(
            ImmutableList.of(TEST_DATASET_URN, TEST_DATASET_2_URN), IncidentState.RESOLVED);
    IncidentService service = mockIncidentService(summary, info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    final MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, STATUS_ASPECT_NAME, ChangeType.UPSERT, mockIncidentSoftDeleted());
    hook.invoke(opContext, event);

    Mockito.verify(service, Mockito.times(1))
        .getIncidentInfo(any(OperationContext.class), eq(TEST_INCIDENT_URN));
    Mockito.verify(service, Mockito.times(1))
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_URN));
    Mockito.verify(service, Mockito.times(1))
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_2_URN));

    if (summary == null) {
      // Nothing to remove from, and an empty summary must not be recreated.
      Mockito.verify(service, Mockito.never())
          .updateIncidentsSummary(any(), any(), any(), nullable(String.class));
      return;
    }
    IncidentsSummary expectedSummary = new IncidentsSummary(summary.data());
    expectedSummary.setResolvedIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummary.getResolvedIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));
    expectedSummary.setActiveIncidentDetails(
        new IncidentSummaryDetailsArray(
            expectedSummary.getActiveIncidentDetails().stream()
                .filter(details -> !details.getUrn().equals(TEST_INCIDENT_URN))
                .collect(Collectors.toList())));

    // Ensure we ingested a new aspect.
    Mockito.verify(service, Mockito.times(1))
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_URN),
            eq(expectedSummary),
            nullable(String.class));
    Mockito.verify(service, Mockito.times(1))
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_2_URN),
            eq(expectedSummary),
            nullable(String.class));
  }

  @DataProvider(name = "incidentEventsWithRetiredNames")
  public Object[][] incidentEventsWithRetiredNames() throws Exception {
    IncidentInfo onRetiredAndDataset =
        mockIncidentInfo(ImmutableList.of(RETIRED_URN, TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentInfo onDataset =
        mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentInfo wasOnRetiredAndDataset2 =
        mockIncidentInfo(ImmutableList.of(RETIRED_URN, TEST_DATASET_2_URN), IncidentState.ACTIVE);
    IncidentInfo onDatasets =
        mockIncidentInfo(
            ImmutableList.of(TEST_DATASET_URN, TEST_DATASET_2_URN), IncidentState.ACTIVE);
    return new Object[][] {
      // Update: added to the dataset's summary.
      {
        onRetiredAndDataset,
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, onRetiredAndDataset),
        List.of(TEST_DATASET_URN),
        1
      },
      // Soft delete: removed from the dataset's summary.
      {
        onRetiredAndDataset,
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, STATUS_ASPECT_NAME, ChangeType.UPSERT, mockIncidentSoftDeleted()),
        List.of(TEST_DATASET_URN),
        1
      },
      // Entities changed: removed from dataset 2's summary, added to dataset 1's.
      {
        onDataset,
        buildMetadataChangeLog(
            TEST_INCIDENT_URN,
            INCIDENT_INFO_ASPECT_NAME,
            ChangeType.UPSERT,
            onDataset,
            wasOnRetiredAndDataset2),
        List.of(TEST_DATASET_URN, TEST_DATASET_2_URN),
        1
      },
      // Nothing retired named: both summaries are updated as before.
      {
        onDatasets,
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, onDatasets),
        List.of(TEST_DATASET_URN, TEST_DATASET_2_URN),
        0
      }
    };
  }

  @Test(dataProvider = "incidentEventsWithRetiredNames")
  public void testEntitiesOfARetiredTypeAreSkippedAndTheOthersUpdated(
      IncidentInfo storedInfo, MetadataChangeLog event, List<Urn> updated, int retiredSkips)
      throws Exception {
    MetricUtils metricUtils = mock(MetricUtils.class);
    OperationContext retiredContext = RetiredTargetsTestContexts.retiredNamesContext(metricUtils);
    // A summary exists, so a removal writes it too: with none there is nothing to remove.
    IncidentService service = mockIncidentService(new IncidentsSummary(), storedInfo);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(retiredContext);

    hook.invoke(retiredContext, event);

    Mockito.verify(service, Mockito.never())
        .getIncidentsSummaryWithRun(any(OperationContext.class), eq(RETIRED_URN));
    for (Urn urn : updated) {
      Mockito.verify(service)
          .updateIncidentsSummary(
              any(OperationContext.class),
              eq(urn),
              any(IncidentsSummary.class),
              nullable(String.class));
    }
    Mockito.verify(service, Mockito.times(updated.size()))
        .updateIncidentsSummary(
            any(OperationContext.class),
            any(Urn.class),
            any(IncidentsSummary.class),
            nullable(String.class));
    RetiredTargetsTestContexts.verifyRetiredSkips(
        metricUtils, IncidentsSummaryHook.class, retiredSkips);
  }

  @Test
  public void testIncidentInfoCustomTypeMapping() throws Exception {
    // Create IncidentInfo with CUSTOM type
    IncidentInfo info = new IncidentInfo();
    info.setType(IncidentType.CUSTOM);
    info.setEntities(new UrnArray(ImmutableList.of(TEST_DATASET_URN)));
    info.setSource(new IncidentSource().setType(IncidentSourceType.MANUAL));
    info.setStatus(
        new IncidentStatus()
            .setState(IncidentState.ACTIVE)
            .setLastUpdated(
                new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:test"))));
    info.setCreated(new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:test")));

    // Mock the service
    IncidentService service = mockIncidentService(new IncidentsSummary(), info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);

    // Create and invoke the event
    final MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    hook.invoke(opContext, event);

    // Verify that the summary was updated with type "CUSTOM"
    ArgumentCaptor<IncidentsSummary> summaryCaptor =
        ArgumentCaptor.forClass(IncidentsSummary.class);
    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class),
            eq(TEST_DATASET_URN),
            summaryCaptor.capture(),
            nullable(String.class));

    IncidentsSummary capturedSummary = summaryCaptor.getValue();
    Assert.assertEquals(
        capturedSummary.getActiveIncidentDetails().get(0).getType(), IncidentType.CUSTOM.name());
  }

  private IncidentInfo mockIncidentInfo(final List<Urn> entityUrns, final IncidentState state) {
    IncidentInfo event = new IncidentInfo();
    event.setEntities(new UrnArray(entityUrns));
    event.setType(IncidentType.OPERATIONAL);
    event.setSource(new IncidentSource().setType(IncidentSourceType.MANUAL));
    event.setStatus(
        new IncidentStatus()
            .setState(state)
            .setLastUpdated(
                new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:test"))));
    event.setCreated(
        new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:test")));
    return event;
  }

  private Status mockIncidentSoftDeleted() {
    Status status = new Status();
    status.setRemoved(true);
    return status;
  }

  @Test
  public void testSummaryOfAnIncidentFromARunIsWrittenUnderThatRun() throws Exception {
    // Rolling the run back then reverts the summary with the incident, instead of the summary
    // keeping the entity as written by someone else.
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service = mockIncidentService(null, info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), eq("load-run"));
  }

  @Test
  public void testRemovalKeepsTheRunThatWroteTheSummary() throws Exception {
    // A run's own soft rollback removes its incident from the summary; the summary must stay the
    // run's so a later hard rollback can still delete the entity.
    IncidentInfo info =
        mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.RESOLVED);
    IncidentService service = mockIncidentService(summaryWithResolvedIncident(), "load-run", info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, STATUS_ASPECT_NAME, ChangeType.UPSERT, mockIncidentSoftDeleted());

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), eq("load-run"));
    // The summary and its run come from one read, so they describe the same version.
    Mockito.verify(service, Mockito.never())
        .getIncidentsSummary(any(OperationContext.class), eq(TEST_DATASET_URN));
  }

  @Test
  public void testRestateKeepsTheRunThatWroteTheSummary() throws Exception {
    // Restoring indices replays the incident with the system metadata of the run that loaded it.
    // A write with no run id would still re-own an unchanged summary, so the replay keeps the
    // summary's current run.
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service =
        mockIncidentService(summaryWithActiveIncidents(TEST_INCIDENT_URN), "other-run", info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.RESTATE, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), eq("other-run"));
  }

  @Test
  public void testRestateWithNoSummaryWritesNoRun() throws Exception {
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service = mockIncidentService(null, info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.RESTATE, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), Mockito.isNull());
  }

  @Test
  public void testIncidentWrittenOutsideARunWritesTheSummaryWithNoRun() throws Exception {
    // A UI or API write carries the default run id, which is not a run.
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service = mockIncidentService(null, info);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    event.setSystemMetadata(new SystemMetadata().setRunId(DEFAULT_RUN_ID));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), Mockito.isNull());
  }

  @Test
  public void testUpdateRemovingAnEntityKeepsThatSummarysRun() throws Exception {
    // The incident moves off dataset 2: its summary keeps its own run, while dataset 1 gets the
    // incident under the event's run.
    final IncidentInfo info =
        mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    final IncidentInfo previousInfo =
        mockIncidentInfo(
            ImmutableList.of(TEST_DATASET_URN, TEST_DATASET_2_URN), IncidentState.ACTIVE);
    IncidentService service = mockIncidentService(null, info);
    Mockito.when(
            service.getIncidentsSummaryWithRun(any(OperationContext.class), eq(TEST_DATASET_2_URN)))
        .thenReturn(
            new IncidentService.IncidentsSummaryWithRun(
                summaryWithActiveIncidents(TEST_INCIDENT_URN), "other-run"));
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info, previousInfo);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_2_URN), any(), eq("other-run"));
    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), eq("load-run"));
  }

  @Test
  public void testSummaryListingOnlyTheRunsIncidentsIsWrittenUnderTheRun() throws Exception {
    // Reloading a data pack under a new run: every incident on the entity comes from that run.
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service =
        mockIncidentService(
            summaryWithActiveIncidents(TEST_EXISTING_INCIDENT_URN), "previous-load", info);
    Mockito.when(
            service.getIncidentInfoRunIds(
                any(OperationContext.class), eq(Set.of(TEST_EXISTING_INCIDENT_URN))))
        .thenReturn(Map.of(TEST_EXISTING_INCIDENT_URN, "load-run"));
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), eq("load-run"));
    Mockito.verify(service, Mockito.times(1))
        .getIncidentInfoRunIds(any(OperationContext.class), any());
  }

  @DataProvider(name = "otherIncidentRuns")
  static Object[][] otherIncidentRuns() {
    return new Object[][] {
      new Object[] {Map.of()}, new Object[] {Map.of(TEST_EXISTING_INCIDENT_URN, "other-run")}
    };
  }

  @Test(dataProvider = "otherIncidentRuns")
  public void testSummaryListingAnotherWritersIncidentIsWrittenWithNoRun(
      Map<Urn, String> otherIncidentRuns) throws Exception {
    // The summary also lists an incident written outside the run, or by another run. Owning the
    // summary would let a hard rollback of the run delete the entity that incident points at.
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service =
        mockIncidentService(summaryWithActiveIncidents(TEST_EXISTING_INCIDENT_URN), null, info);
    Mockito.when(service.getIncidentInfoRunIds(any(OperationContext.class), any()))
        .thenReturn(otherIncidentRuns);
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), Mockito.isNull());
  }

  @Test
  public void testSummaryListingAnotherWritersIncidentInTheDeprecatedArraysIsWrittenWithNoRun()
      throws Exception {
    // Older summaries still list incidents only in the deprecated arrays, which an add keeps.
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentsSummary legacy =
        new IncidentsSummary()
            .setActiveIncidentDetails(new IncidentSummaryDetailsArray())
            .setResolvedIncidentDetails(new IncidentSummaryDetailsArray())
            .setActiveIncidents(new UrnArray(ImmutableList.of(TEST_EXISTING_INCIDENT_URN)));
    IncidentService service = mockIncidentService(legacy, null, info);
    Mockito.when(
            service.getIncidentInfoRunIds(
                any(OperationContext.class), eq(Set.of(TEST_EXISTING_INCIDENT_URN))))
        .thenReturn(Map.of(TEST_EXISTING_INCIDENT_URN, "other-run"));
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), Mockito.isNull());
  }

  @Test
  public void testIncidentDroppedByTheHistoryLimitStillDecidesTheRun() throws Exception {
    // With a history limit of 1 the add drops the other writer's incident from the summary, but
    // that incident still points at the entity, so the run must not own the summary.
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service =
        mockIncidentService(summaryWithActiveIncidents(TEST_EXISTING_INCIDENT_URN), null, info);
    Mockito.when(
            service.getIncidentInfoRunIds(
                any(OperationContext.class), eq(Set.of(TEST_EXISTING_INCIDENT_URN))))
        .thenReturn(Map.of(TEST_EXISTING_INCIDENT_URN, "other-run"));
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 1).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    ArgumentCaptor<IncidentsSummary> written = ArgumentCaptor.forClass(IncidentsSummary.class);
    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), written.capture(), Mockito.isNull());
    Assert.assertEquals(
        written.getValue().getActiveIncidentDetails().stream()
            .map(IncidentSummaryDetails::getUrn)
            .collect(Collectors.toList()),
        ImmutableList.of(TEST_INCIDENT_URN));
  }

  @Test
  public void testSummaryAtTheHistoryLimitIsWrittenWithNoRun() throws Exception {
    // An earlier write may have dropped another writer's incident to stay within the limit. The
    // summary now lists only the run's incidents, but the dropped one still points at the entity.
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service =
        mockIncidentService(
            summaryWithActiveIncidents(TEST_EXISTING_INCIDENT_URN), "load-run", info);
    Mockito.when(service.getIncidentInfoRunIds(any(OperationContext.class), any()))
        .thenReturn(Map.of(TEST_EXISTING_INCIDENT_URN, "load-run"));
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 2).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), Mockito.isNull());
  }

  @Test
  public void testFailedRunReadWritesTheSummaryWithNoRun() throws Exception {
    IncidentInfo info = mockIncidentInfo(ImmutableList.of(TEST_DATASET_URN), IncidentState.ACTIVE);
    IncidentService service =
        mockIncidentService(summaryWithActiveIncidents(TEST_EXISTING_INCIDENT_URN), null, info);
    Mockito.when(service.getIncidentInfoRunIds(any(OperationContext.class), any()))
        .thenThrow(new RuntimeException("read failed"));
    IncidentsSummaryHook hook = new IncidentsSummaryHook(service, true, 100).init(opContext);
    MetadataChangeLog event =
        buildMetadataChangeLog(
            TEST_INCIDENT_URN, INCIDENT_INFO_ASPECT_NAME, ChangeType.UPSERT, info);
    event.setSystemMetadata(new SystemMetadata().setRunId("load-run"));

    hook.invoke(opContext, event);

    Mockito.verify(service)
        .updateIncidentsSummary(
            any(OperationContext.class), eq(TEST_DATASET_URN), any(), Mockito.isNull());
  }

  private IncidentsSummary summaryWithActiveIncidents(Urn... incidentUrns) {
    return new IncidentsSummary()
        .setResolvedIncidentDetails(new IncidentSummaryDetailsArray())
        .setActiveIncidentDetails(
            new IncidentSummaryDetailsArray(
                Arrays.stream(incidentUrns)
                    .map(
                        urn ->
                            new IncidentSummaryDetails()
                                .setUrn(urn)
                                .setType(TEST_INCIDENT_TYPE)
                                .setCreatedAt(0L))
                    .collect(Collectors.toList())));
  }

  private IncidentsSummary summaryWithResolvedIncident() {
    return new IncidentsSummary()
        .setActiveIncidentDetails(new IncidentSummaryDetailsArray())
        .setResolvedIncidentDetails(
            new IncidentSummaryDetailsArray(
                ImmutableList.of(
                    new IncidentSummaryDetails()
                        .setUrn(TEST_INCIDENT_URN)
                        .setType(TEST_INCIDENT_TYPE)
                        .setCreatedAt(0L))));
  }

  private IncidentService mockIncidentService(IncidentsSummary summary, IncidentInfo info) {
    return mockIncidentService(summary, null, info);
  }

  private IncidentService mockIncidentService(
      IncidentsSummary summary, String summaryRunId, IncidentInfo info) {
    IncidentService mockService = mock(IncidentService.class);

    Mockito.when(mockService.getIncidentInfo(any(OperationContext.class), eq(TEST_INCIDENT_URN)))
        .thenReturn(info);

    final IncidentService.IncidentsSummaryWithRun withRun =
        summary == null ? null : new IncidentService.IncidentsSummaryWithRun(summary, summaryRunId);
    Mockito.when(
            mockService.getIncidentsSummaryWithRun(
                any(OperationContext.class), eq(TEST_DATASET_URN)))
        .thenReturn(withRun);
    Mockito.when(
            mockService.getIncidentsSummaryWithRun(
                any(OperationContext.class), eq(TEST_DATASET_2_URN)))
        .thenReturn(withRun);

    return mockService;
  }

  private IncidentSummaryDetails buildIncidentSummaryDetails(
      final Urn incidentUrn, final IncidentInfo info) {
    IncidentSummaryDetails incidentSummaryDetails = new IncidentSummaryDetails();
    incidentSummaryDetails.setUrn(incidentUrn);
    incidentSummaryDetails.setCreatedAt(info.getCreated().getTime());
    if (IncidentType.CUSTOM.equals(info.getType())) {
      String type =
          info.getCustomType() != null ? info.getCustomType() : IncidentType.CUSTOM.name();
      incidentSummaryDetails.setType(type);
    } else {
      incidentSummaryDetails.setType(info.getType().toString());
    }
    if (info.hasPriority()) {
      incidentSummaryDetails.setPriority(info.getPriority());
    }
    if (IncidentState.RESOLVED.equals(info.getStatus().getState())) {
      incidentSummaryDetails.setResolvedAt(info.getStatus().getLastUpdated().getTime());
    }
    return incidentSummaryDetails;
  }

  private MetadataChangeLog buildMetadataChangeLog(
      Urn urn, String aspectName, ChangeType changeType, RecordTemplate aspect) throws Exception {
    return buildMetadataChangeLog(urn, aspectName, changeType, aspect, null);
  }

  private MetadataChangeLog buildMetadataChangeLog(
      Urn urn,
      String aspectName,
      ChangeType changeType,
      RecordTemplate aspect,
      RecordTemplate prevAspect)
      throws Exception {
    MetadataChangeLog event = new MetadataChangeLog();
    event.setEntityUrn(urn);
    event.setEntityType(INCIDENT_ENTITY_NAME);
    event.setAspectName(aspectName);
    event.setChangeType(changeType);
    event.setAspect(GenericRecordUtils.serializeAspect(aspect));
    if (prevAspect != null) {
      event.setPreviousAspectValue(GenericRecordUtils.serializeAspect(prevAspect));
    }
    return event;
  }
}
