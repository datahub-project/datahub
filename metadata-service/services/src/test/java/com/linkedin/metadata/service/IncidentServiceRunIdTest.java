package com.linkedin.metadata.service;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DEFAULT_RUN_ID;
import static com.linkedin.metadata.Constants.INCIDENTS_SUMMARY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INCIDENT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.INCIDENT_INFO_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datahub.authentication.Authentication;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.IncidentSummaryDetails;
import com.linkedin.common.IncidentSummaryDetailsArray;
import com.linkedin.common.IncidentsSummary;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.incident.IncidentInfo;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

/** The run ids the incidents summary hook reads and writes through {@link IncidentService}. */
public class IncidentServiceRunIdTest {

  private static final Urn DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.events,PROD)");
  private static final Urn RUN_INCIDENT_URN = UrnUtils.getUrn("urn:li:incident:from-run");
  private static final Urn UI_INCIDENT_URN = UrnUtils.getUrn("urn:li:incident:from-ui");

  private final OperationContext opContext = opContext();

  private static OperationContext opContext() {
    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getSessionAuthentication()).thenReturn(mock(Authentication.class));
    return opContext;
  }

  @Test
  public void testUpdateIncidentsSummaryUnderARun() throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    new IncidentService(client)
        .updateIncidentsSummary(opContext, DATASET_URN, summary(), "load-run");

    ArgumentCaptor<MetadataChangeProposal> proposal =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    Mockito.verify(client).ingestProposal(any(), proposal.capture(), eq(false));
    Assert.assertEquals(proposal.getValue().getSystemMetadata().getRunId(), "load-run");
  }

  @Test
  public void testUpdateIncidentsSummaryOutsideARunSetsNoSystemMetadata() throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    new IncidentService(client).updateIncidentsSummary(opContext, DATASET_URN, summary());

    ArgumentCaptor<MetadataChangeProposal> proposal =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    Mockito.verify(client).ingestProposal(any(), proposal.capture(), eq(false));
    Assert.assertFalse(proposal.getValue().hasSystemMetadata());
  }

  @Test
  public void testGetIncidentsSummaryWithRun() throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    when(client.getV2(
            any(),
            eq(DATASET_ENTITY_NAME),
            eq(DATASET_URN),
            eq(ImmutableSet.of(INCIDENTS_SUMMARY_ASPECT_NAME))))
        .thenReturn(
            response(
                DATASET_URN,
                DATASET_ENTITY_NAME,
                INCIDENTS_SUMMARY_ASPECT_NAME,
                summary(),
                "load-run"));
    IncidentService service = new IncidentService(client);

    IncidentService.IncidentsSummaryWithRun read =
        service.getIncidentsSummaryWithRun(opContext, DATASET_URN);

    Assert.assertEquals(read.summary(), summary());
    Assert.assertEquals(read.runId(), "load-run");
    Assert.assertEquals(service.getIncidentsSummary(opContext, DATASET_URN), summary());
  }

  @Test
  public void testGetIncidentsSummaryWithRunNotWrittenByARun() throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    when(client.getV2(any(), any(), eq(DATASET_URN), any()))
        .thenReturn(
            response(
                DATASET_URN,
                DATASET_ENTITY_NAME,
                INCIDENTS_SUMMARY_ASPECT_NAME,
                summary(),
                DEFAULT_RUN_ID));

    Assert.assertNull(
        new IncidentService(client).getIncidentsSummaryWithRun(opContext, DATASET_URN).runId());
  }

  @Test
  public void testGetIncidentsSummaryWithRunWhenTheEntityHasNone() throws Exception {
    Assert.assertNull(
        new IncidentService(mock(SystemEntityClient.class))
            .getIncidentsSummaryWithRun(opContext, DATASET_URN));
  }

  @Test
  public void testGetIncidentInfoRunIds() throws Exception {
    SystemEntityClient client = mock(SystemEntityClient.class);
    when(client.batchGetV2(
            any(),
            eq(INCIDENT_ENTITY_NAME),
            eq(ImmutableSet.of(RUN_INCIDENT_URN, UI_INCIDENT_URN)),
            eq(ImmutableSet.of(INCIDENT_INFO_ASPECT_NAME))))
        .thenReturn(
            ImmutableMap.of(
                RUN_INCIDENT_URN,
                response(
                    RUN_INCIDENT_URN,
                    INCIDENT_ENTITY_NAME,
                    INCIDENT_INFO_ASPECT_NAME,
                    new IncidentInfo(),
                    "load-run"),
                UI_INCIDENT_URN,
                response(
                    UI_INCIDENT_URN,
                    INCIDENT_ENTITY_NAME,
                    INCIDENT_INFO_ASPECT_NAME,
                    new IncidentInfo(),
                    DEFAULT_RUN_ID)));
    IncidentService service = new IncidentService(client);

    Assert.assertEquals(
        service.getIncidentInfoRunIds(
            opContext, ImmutableSet.of(RUN_INCIDENT_URN, UI_INCIDENT_URN)),
        ImmutableMap.of(RUN_INCIDENT_URN, "load-run"));
    Assert.assertEquals(
        service.getIncidentInfoRunIds(opContext, ImmutableSet.of()), ImmutableMap.of());
  }

  private static IncidentsSummary summary() {
    return new IncidentsSummary()
        .setResolvedIncidentDetails(new IncidentSummaryDetailsArray())
        .setActiveIncidentDetails(
            new IncidentSummaryDetailsArray(
                new IncidentSummaryDetails()
                    .setUrn(RUN_INCIDENT_URN)
                    .setType("OPERATIONAL")
                    .setCreatedAt(0L)));
  }

  private static EntityResponse response(
      Urn urn,
      String entityName,
      String aspectName,
      com.linkedin.data.template.RecordTemplate value,
      String runId) {
    return new EntityResponse()
        .setUrn(urn)
        .setEntityName(entityName)
        .setAspects(
            new EnvelopedAspectMap(
                ImmutableMap.of(
                    aspectName,
                    new EnvelopedAspect()
                        .setValue(new Aspect(value.data()))
                        .setSystemMetadata(new SystemMetadata().setRunId(runId)))));
  }
}
