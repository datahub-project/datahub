package io.datahubproject.openapi.openlineage.controller;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.linkedin.common.FabricType;
import com.linkedin.common.Status;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.openapi.config.GlobalControllerExceptionHandler;
import io.datahubproject.openapi.exception.UnauthorizedException;
import io.datahubproject.openapi.exception.UnprocessableEntityException;
import io.datahubproject.openapi.openlineage.config.DatahubOpenlineageProperties;
import io.datahubproject.openapi.openlineage.mapping.RunEventMapper;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.model.LineageBatchResult;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.openlineage.client.OpenLineage;
import jakarta.servlet.http.HttpServletRequest;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Behavioural tests for the OpenLineage REST endpoint: authorization is enforced, proposals are
 * ingested as one batch, and the three failure modes map to distinct status codes.
 */
public class LineageApiImplTest {

  /** A minimal well-formed OpenLineage START event with one input dataset. */
  private static final String SAMPLE_START_EVENT =
      "{"
          + "\"eventType\":\"START\","
          + "\"eventTime\":\"2024-01-01T10:00:00.000Z\","
          + "\"run\":{\"runId\":\"d46e465b-d358-4d32-83d4-df660ff614dd\"},"
          + "\"job\":{\"namespace\":\"my_namespace\",\"name\":\"my_job\"},"
          + "\"inputs\":[{\"namespace\":\"postgres://my-host:5432\",\"name\":\"my_db.my_schema.events\"}],"
          + "\"producer\":\"https://github.com/apache/airflow/tree/providers-openlineage/1.0.0\""
          + "}";

  /** A JobEvent: job metadata and dataset edges with no run attached. */
  private static final String SAMPLE_JOB_EVENT =
      "{"
          + "\"eventTime\":\"2024-01-01T10:00:00.000Z\","
          + "\"schemaURL\":\"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent\","
          + "\"job\":{\"namespace\":\"my_namespace\",\"name\":\"my_job\"},"
          + "\"inputs\":[{\"namespace\":\"postgres://my-host:5432\",\"name\":\"my_db.my_schema.source\"}],"
          + "\"producer\":\"https://github.com/apache/airflow/tree/1.0.0\""
          + "}";

  /** A DatasetEvent: dataset metadata with neither a run nor a job. */
  private static final String SAMPLE_DATASET_EVENT =
      "{"
          + "\"eventTime\":\"2024-01-01T10:00:00.000Z\","
          + "\"schemaURL\":\"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/DatasetEvent\","
          + "\"dataset\":{\"namespace\":\"postgres://my-host:5432\",\"name\":\"my_db.my_schema.events\"},"
          + "\"producer\":\"https://github.com/apache/airflow/tree/1.0.0\""
          + "}";

  /** Same JobEvent with no schemaURL, so classification has to fall back to the event's shape. */
  private static final String JOB_EVENT_WITHOUT_SCHEMA_URL =
      SAMPLE_JOB_EVENT.replace(
          "\"schemaURL\":\"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/JobEvent\",",
          "");

  /**
   * Deserializes cleanly but cannot be converted: an empty job name yields an empty DataFlow key,
   * which URN construction rejects.
   */
  private static final String EVENT_WITH_EMPTY_JOB_NAME =
      SAMPLE_START_EVENT.replace("\"name\":\"my_job\"", "\"name\":\"\"");

  /** Converts until the column lineage, whose field name cannot form a schemaField URN. */
  private static final String EVENT_WITH_UNPARSEABLE_COLUMN =
      SAMPLE_START_EVENT.replace(
          "\"producer\"",
          "\"outputs\":[{\"namespace\":\"postgres://my-host:5432\","
              + "\"name\":\"my_db.my_schema.target\",\"facets\":{\"columnLineage\":{"
              + "\"_producer\":\"https://example.com\",\"_schemaURL\":\"https://example.com\","
              + "\"fields\":{\"col_(a\":{\"inputFields\":[{\"namespace\":\"postgres://my-host:5432\","
              + "\"name\":\"my_db.my_schema.events\",\"field\":\"col_a\"}]}}}}}],"
              + "\"producer\"");

  /** Deserializes, but the converter would dereference the missing run id. */
  private static final String EVENT_WITHOUT_RUN_ID =
      SAMPLE_START_EVENT.replace(
          "\"run\":{\"runId\":\"d46e465b-d358-4d32-83d4-df660ff614dd\"}", "\"run\":{}");

  private static final String JOB_EVENT_WITHOUT_JOB_NAME =
      SAMPLE_JOB_EVENT.replace(",\"name\":\"my_job\"", "");

  private static final String DATASET_EVENT_WITHOUT_DATASET_NAME =
      SAMPLE_DATASET_EVENT.replace(",\"name\":\"my_db.my_schema.events\"", "");

  /** Every event kind with a field the converter cannot do without. */
  private static final List<String> UNCONVERTIBLE_EVENTS =
      List.of(
          EVENT_WITH_EMPTY_JOB_NAME,
          EVENT_WITHOUT_RUN_ID,
          EVENT_WITH_UNPARSEABLE_COLUMN,
          JOB_EVENT_WITHOUT_JOB_NAME,
          DATASET_EVENT_WITHOUT_DATASET_NAME);

  private static final List<String> VALID_EVENTS =
      List.of(SAMPLE_START_EVENT, SAMPLE_JOB_EVENT, SAMPLE_DATASET_EVENT);

  private static final String OTHER_DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:postgres,my_db.my_schema.other,PROD)";

  private static final String TEST_USER = "urn:li:corpuser:testuser";

  private static final String SAMPLE_DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:postgres,my_db.my_schema.events,PROD)";

  @Mock private EntityServiceImpl entityService;
  @Mock private AuthorizerChain authorizerChain;
  @Mock private HttpServletRequest request;
  @Mock private Authentication authentication;

  private LineageApiImpl controller;
  private DatahubOpenlineageProperties properties;
  private AutoCloseable mocks;

  @BeforeMethod
  public void setup() {
    mocks = MockitoAnnotations.openMocks(this);

    OperationContext systemOperationContext =
        TestOperationContexts.Builder.builder().buildSystemContext();

    RunEventMapper.MappingConfig mappingConfig =
        RunEventMapper.MappingConfig.builder()
            .datahubConfig(
                DatahubOpenlineageConfig.builder()
                    .fabricType(FabricType.PROD)
                    .materializeDataset(true)
                    .build())
            .build();

    controller = new LineageApiImpl();
    ReflectionTestUtils.setField(controller, "systemOperationContext", systemOperationContext);
    ReflectionTestUtils.setField(controller, "_mappingConfig", mappingConfig);
    ReflectionTestUtils.setField(controller, "_entityService", entityService);
    ReflectionTestUtils.setField(controller, "_authorizerChain", authorizerChain);
    ReflectionTestUtils.setField(controller, "request", request);
    properties = new DatahubOpenlineageProperties();
    ReflectionTestUtils.setField(controller, "_properties", properties);

    when(authentication.getActor()).thenReturn(new Actor(ActorType.USER, "testuser"));
    when(request.getHeader(anyString())).thenReturn("");
  }

  @AfterMethod
  public void tearDown() throws Exception {
    if (mocks != null) {
      mocks.close();
    }
  }

  @Test
  public void testAuthorizedActorIngestsOneBatch() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0)) {
      ResponseEntity<Void> response = controller.postRunEventRaw(SAMPLE_START_EVENT);

      assertEquals(response.getStatusCode(), HttpStatus.CREATED);
      // One batch call rather than one call per proposal.
      verify(entityService, times(1)).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  @Test
  public void testUnauthorizedActorGets403AndNothingIsIngested() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil =
            mockIngestAuthorization(Integer.MAX_VALUE)) {
      for (String event : VALID_EVENTS) {
        assertEquals(statusOf(event), HttpStatus.FORBIDDEN, event);
      }
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  @Test
  public void testOneDeniedProposalRejectsTheWholeEvent() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(1)) {
      for (String event : VALID_EVENTS) {
        assertEquals(statusOf(event), HttpStatus.FORBIDDEN, event);
      }
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  @Test
  public void testMalformedPayloadGets400() {
    assertEquals(statusOf("{ not json"), HttpStatus.BAD_REQUEST);
  }

  @Test
  public void testUnconvertibleEventGets422ForAWriter() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockTypeLevelWrite(true)) {
      for (String event : UNCONVERTIBLE_EVENTS) {
        assertEquals(statusOf(event), HttpStatus.UNPROCESSABLE_ENTITY, event);
      }
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  @Test
  public void testUnconvertibleEventGets403ForANonWriter() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockTypeLevelWrite(false)) {
      for (String event : UNCONVERTIBLE_EVENTS) {
        assertEquals(statusOf(event), HttpStatus.FORBIDDEN, event);
      }
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  @Test
  public void testUnconvertibleEvent403NamesTheCallerNotTheSystemActor() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockTypeLevelWrite(false)) {
      UnauthorizedException e =
          expectThrows(
              UnauthorizedException.class,
              () -> controller.postRunEventRaw(EVENT_WITH_EMPTY_JOB_NAME));
      // The context allows system authentication; the caller must still be the one named.
      assertTrue(e.getMessage().contains("urn:li:corpuser:testuser"), e.getMessage());
    }
  }

  @Test
  public void testConverterBugIsNotReportedAsTheCallersFault() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedConstruction<RunEventMapper> mapper =
            Mockito.mockConstruction(
                RunEventMapper.class,
                (mock, ctx) -> {
                  when(mock.map(any(OpenLineage.RunEvent.class), any()))
                      .thenThrow(new NullPointerException());
                  when(mock.map(any(OpenLineage.JobEvent.class), any()))
                      .thenThrow(new NullPointerException());
                  when(mock.map(any(OpenLineage.DatasetEvent.class), any()))
                      .thenThrow(new NullPointerException());
                })) {
      // Not an IllegalArgumentException, so it reaches the generic handler as a 500 and the
      // producer retries instead of dropping the event.
      for (String event : VALID_EVENTS) {
        expectThrows(NullPointerException.class, () -> controller.postRunEventRaw(event));
      }
    }
  }

  @Test
  public void testProposalDroppedByTheBatchBuilderGets422AndNothingIsIngested() {
    MetadataChangeProposal valid = statusProposal(ChangeType.UPSERT);
    // DELETE is outside the change types a batch item accepts, which is the case the builder
    // drops with only a log line.
    MetadataChangeProposal invalid = statusProposal(ChangeType.DELETE);

    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0);
        MockedConstruction<RunEventMapper> mapper =
            Mockito.mockConstruction(
                RunEventMapper.class,
                (mock, ctx) ->
                    when(mock.map(any(OpenLineage.RunEvent.class), any()))
                        .thenReturn(Stream.of(valid, invalid)))) {
      assertEquals(statusOf(SAMPLE_START_EVENT), HttpStatus.UNPROCESSABLE_ENTITY);
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  @Test
  public void testEventThatProducesNoMetadataGets422AndNothingIsIngested() {
    ReflectionTestUtils.setField(
        controller,
        "_mappingConfig",
        RunEventMapper.MappingConfig.builder()
            .datahubConfig(
                DatahubOpenlineageConfig.builder()
                    .fabricType(FabricType.PROD)
                    .materializeDataset(false)
                    .build())
            .build());

    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockTypeLevelWrite(true)) {
      // No facets and no dataset materialization: nothing to store, so a 201 would be a lie.
      assertEquals(statusOf(SAMPLE_DATASET_EVENT), HttpStatus.UNPROCESSABLE_ENTITY);
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  @Test
  public void testRunEventWritesARunAlongsideTheJob() {
    Set<String> types = assertDispatched(SAMPLE_START_EVENT);
    assertTrue(types.containsAll(Set.of("dataFlow", "dataJob", "dataProcessInstance")), "" + types);
  }

  @Test
  public void testJobEventIsDispatchedAndIngested() {
    Set<String> types = assertDispatched(SAMPLE_JOB_EVENT);
    assertTrue(types.containsAll(Set.of("dataFlow", "dataJob")), "" + types);
    assertFalse(types.contains("dataProcessInstance"), "a JobEvent has no run: " + types);
  }

  @Test
  public void testDatasetEventIsDispatchedAndIngested() {
    assertEquals(assertDispatched(SAMPLE_DATASET_EVENT), Set.of("dataset"));
  }

  @Test
  public void testJobAndDatasetEventsThatFailToDeserializeGet400() {
    String badTime = "\"eventTime\":\"not-a-timestamp\"";
    assertEquals(
        statusOf(SAMPLE_JOB_EVENT.replace("\"eventTime\":\"2024-01-01T10:00:00.000Z\"", badTime)),
        HttpStatus.BAD_REQUEST);
    assertEquals(
        statusOf(
            SAMPLE_DATASET_EVENT.replace("\"eventTime\":\"2024-01-01T10:00:00.000Z\"", badTime)),
        HttpStatus.BAD_REQUEST);
  }

  @Test
  public void testBodyThatIsNotAJsonObjectGets400() {
    assertEquals(statusOf("[]"), HttpStatus.BAD_REQUEST);
    assertEquals(statusOf("\"x\""), HttpStatus.BAD_REQUEST);
    assertEquals(statusOf(""), HttpStatus.BAD_REQUEST);
  }

  /**
   * The schemaURL is the spec's discriminator, so it outranks the event's shape: a body that names
   * RunEvent is read as one even when it looks like a JobEvent, and then lacks the run a RunEvent
   * requires.
   */
  @Test
  public void testSchemaUrlOutranksTheEventsShape() {
    String runSchemaOnJobShape = SAMPLE_JOB_EVENT.replace("$defs/JobEvent", "$defs/RunEvent");
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockTypeLevelWrite(true)) {
      assertEquals(statusOf(runSchemaOnJobShape), HttpStatus.UNPROCESSABLE_ENTITY);
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  /**
   * A client that serializes optional fields emits "run": null on a JobEvent. JsonNode.has() is
   * true for an explicit null, so shape classification used to send it down the RunEvent path and
   * reproduce the very null-run failure this dispatch exists to prevent.
   */
  @Test
  public void testExplicitNullRunIsNotClassifiedAsARunEvent() {
    assertDispatched("{\"run\":null," + JOB_EVENT_WITHOUT_SCHEMA_URL.substring(1));
  }

  @Test
  public void testEventWithoutSchemaUrlIsClassifiedByShape() {
    // A JobEvent with no schemaURL has a job but no run; before dispatch this deserialized as a
    // RunEvent with a null run and produced a 500.
    assertDispatched(JOB_EVENT_WITHOUT_SCHEMA_URL);
  }

  @Test
  public void testBatchIngestsEveryEventAsOneWrite() {
    Set<String> expected = new HashSet<>();
    for (String event : VALID_EVENTS) {
      expected.addAll(writtenAlone(event));
    }

    LineageBatchResult result =
        postBatch(batch(SAMPLE_START_EVENT, SAMPLE_JOB_EVENT, SAMPLE_DATASET_EVENT));

    assertEquals(result.getStatus(), LineageBatchResult.STATUS_SUCCESS);
    assertEquals(result.getSummary().getReceived(), 3);
    assertEquals(result.getSummary().getSuccessful(), 3);
    assertTrue(result.getFailedEvents().isEmpty());
    // The point of a batch: three events, one write, holding what each event writes on its own.
    assertEquals(written(ingestedBatch()), expected);
  }

  @Test
  public void testBatchWhereNoEventConvertsReportsFailure() {
    LineageBatchResult result = postBatch(batch(EVENT_WITH_EMPTY_JOB_NAME, EVENT_WITHOUT_RUN_ID));

    assertEquals(result.getStatus(), LineageBatchResult.STATUS_FAILURE);
    assertEquals(result.getSummary().getSuccessful(), 0);
    assertEquals(result.getSummary().getFailed(), 2);
    verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  public void testBatchReportsAnUnconvertibleEventAndIngestsTheRest() {
    Set<String> expected = new HashSet<>(writtenAlone(SAMPLE_START_EVENT));
    expected.addAll(writtenAlone(SAMPLE_JOB_EVENT));

    LineageBatchResult result =
        postBatch(batch(SAMPLE_START_EVENT, EVENT_WITH_EMPTY_JOB_NAME, SAMPLE_JOB_EVENT));

    assertEquals(result.getStatus(), LineageBatchResult.STATUS_PARTIAL_SUCCESS);
    assertEquals(result.getSummary().getReceived(), 3);
    assertEquals(result.getSummary().getSuccessful(), 2);
    assertEquals(result.getSummary().getFailed(), 1);
    assertEquals(result.getFailedEvents().size(), 1);
    // The index is the producer's only handle on which event it has to fix.
    assertEquals(result.getFailedEvents().get(0).getIndex(), 1);
    // Conversion is deterministic, so resending the same bytes cannot help.
    assertFalse(result.getFailedEvents().get(0).isRetriable());
    assertEquals(result.getSummary().getNonRetriable(), 1);
    assertEquals(written(ingestedBatch()), expected);
  }

  @Test
  public void testBatchReportsAnElementThatIsNotAnObject() {
    LineageBatchResult result = postBatch(batch("1", SAMPLE_DATASET_EVENT));

    assertEquals(failedIndexes(result), List.of(0));
    assertEquals(result.getSummary().getSuccessful(), 1);
    assertEquals(urnsOf(ingestedBatch()), Set.of(SAMPLE_DATASET_URN));
  }

  /**
   * An event that converts to nothing must not be counted as ingested: "successful" would tell the
   * producer its metadata is stored.
   */
  @Test
  public void testBatchReportsAnEventThatProducesNoMetadata() {
    ReflectionTestUtils.setField(
        controller,
        "_mappingConfig",
        RunEventMapper.MappingConfig.builder()
            .datahubConfig(
                DatahubOpenlineageConfig.builder()
                    .fabricType(FabricType.PROD)
                    .materializeDataset(false)
                    .build())
            .build());

    LineageBatchResult result = postBatch(batch(SAMPLE_DATASET_EVENT, SAMPLE_JOB_EVENT));

    assertEquals(failedIndexes(result), List.of(0));
    assertEquals(result.getSummary().getSuccessful(), 1);
    assertEquals(result.getSummary().getFailed(), 1);
    assertTrue(
        ingestedBatch().getItems().stream()
            .noneMatch(item -> item.getUrn().toString().equals(SAMPLE_DATASET_URN)));
  }

  /**
   * A proposal the batch builder rejects fails its own event, and the rest of that event's
   * proposals are left out too, so no event is acknowledged half-written.
   */
  @Test
  public void testBatchFailsOnlyTheEventWhoseProposalTheBuilderRejects() {
    MetadataChangeProposal runValid = statusProposal(ChangeType.UPSERT);
    // DELETE is outside the change types a batch item accepts.
    MetadataChangeProposal runInvalid = statusProposal(ChangeType.DELETE);
    MetadataChangeProposal jobValid =
        statusProposal(ChangeType.UPSERT).setEntityUrn(UrnUtils.getUrn(OTHER_DATASET_URN));

    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0);
        MockedConstruction<RunEventMapper> mapper =
            Mockito.mockConstruction(
                RunEventMapper.class,
                (mock, ctx) -> {
                  when(mock.map(any(OpenLineage.RunEvent.class), any()))
                      .thenReturn(Stream.of(runValid, runInvalid));
                  when(mock.map(any(OpenLineage.JobEvent.class), any()))
                      .thenReturn(Stream.of(jobValid));
                })) {
      LineageBatchResult result =
          controller.postEventBatchRaw(batch(SAMPLE_START_EVENT, SAMPLE_JOB_EVENT)).getBody();

      assertEquals(failedIndexes(result), List.of(0));
      assertFalse(result.getFailedEvents().get(0).isRetriable());
      assertEquals(result.getSummary().getSuccessful(), 1);
      // The START event's valid proposal is dropped along with the rejected one.
      assertEquals(urnsOf(ingestedBatch()), Set.of(OTHER_DATASET_URN));
    }
  }

  /**
   * START and COMPLETE of one run in a single batch are both written. The job's edges are patches,
   * so the input declared at START is still there after the COMPLETE that only names an output.
   */
  @Test
  public void testBatchKeepsTheEdgesOfEveryEventOfARun() {
    String complete =
        SAMPLE_START_EVENT
            .replace("\"START\"", "\"COMPLETE\"")
            .replace("10:00:00.000Z", "10:05:00.000Z")
            .replace("\"inputs\"", "\"outputs\"")
            .replace("my_db.my_schema.events", "my_db.my_schema.target");

    LineageBatchResult result = postBatch(batch(SAMPLE_START_EVENT, complete));

    assertEquals(result.getStatus(), LineageBatchResult.STATUS_SUCCESS);
    assertEquals(result.getSummary().getSuccessful(), 2);
    List<MCPItem> edges =
        ingestedBatch().getItems().stream()
            .filter(item -> item.getAspectName().equals("dataJobInputOutput"))
            .map(MCPItem.class::cast)
            .collect(Collectors.toList());
    assertTrue(
        edges.stream().allMatch(item -> item.getChangeType() == ChangeType.PATCH), "" + edges);
    String patches =
        edges.stream()
            .map(item -> item.getMetadataChangeProposal().getAspect().getValue().asString(UTF_8))
            .collect(Collectors.joining());
    assertTrue(patches.contains(SAMPLE_DATASET_URN), patches);
    assertTrue(patches.contains("my_db.my_schema.target"), patches);
  }

  @Test
  public void testBatchReportsEventsMissingRequiredFields() {
    LineageBatchResult result =
        postBatch(
            batch(
                EVENT_WITHOUT_RUN_ID,
                JOB_EVENT_WITHOUT_JOB_NAME,
                DATASET_EVENT_WITHOUT_DATASET_NAME,
                SAMPLE_START_EVENT));

    assertEquals(failedIndexes(result), List.of(0, 1, 2));
    assertEquals(result.getSummary().getSuccessful(), 1);
  }

  @Test
  public void testEmptyBatchIngestsNothing() {
    LineageBatchResult result = postBatch("[]");

    assertEquals(result.getStatus(), LineageBatchResult.STATUS_SUCCESS);
    assertEquals(result.getSummary().getReceived(), 0);
    // A producer flushing an empty buffer is not an error, but it must not open a transaction.
    verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
  }

  @Test
  public void testBatchRejectsABodyThatIsNotAnArray() {
    assertEquals(batchStatusOf(SAMPLE_START_EVENT), HttpStatus.BAD_REQUEST);
    assertEquals(batchStatusOf(""), HttpStatus.BAD_REQUEST);
  }

  @Test
  public void testBatchRejectsMoreEventsThanConfigured() {
    properties.setMaxBatchSize(1);
    assertEquals(
        batchStatusOf(batch(SAMPLE_START_EVENT, SAMPLE_JOB_EVENT)), HttpStatus.BAD_REQUEST);
  }

  @Test
  public void testBatchIsRefusedWholeWhenTheActorIsUnauthorized() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(1)) {
      // Authorization is a property of the actor, not of an individual event, so a batch is
      // refused whole rather than reported as a per-event failure.
      assertEquals(
          batchStatusOf(batch(SAMPLE_START_EVENT, SAMPLE_JOB_EVENT)), HttpStatus.FORBIDDEN);
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  /**
   * A caller who could not write these entity types must not learn how its events convert. When no
   * event converts, no per-URN check would run at all, so the answer is 403, as on the single path.
   */
  @Test
  public void testUnconvertibleBatchGets403ForANonWriter() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockTypeLevelWrite(false)) {
      assertEquals(
          batchStatusOf(batch(EVENT_WITH_EMPTY_JOB_NAME, EVENT_WITHOUT_RUN_ID)),
          HttpStatus.FORBIDDEN);
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  /**
   * The type-level check cannot match a policy scoped by domain or URN, so it must not refuse the
   * valid events of such a caller. It only hides why the broken event failed.
   */
  @Test
  public void testScopedWriterGetsAGenericReasonAndTheRestIsIngested() {
    Set<String> expected = new HashSet<>(writtenAlone(SAMPLE_START_EVENT));
    String scopedReason;
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0)) {
      allowTypeLevelWrite(authUtil, false);
      ResponseEntity<LineageBatchResult> response =
          controller.postEventBatchRaw(batch(SAMPLE_START_EVENT, EVENT_WITH_EMPTY_JOB_NAME));

      assertEquals(response.getStatusCode(), HttpStatus.OK);
      LineageBatchResult result = response.getBody();
      assertEquals(result.getSummary().getSuccessful(), 1);
      assertEquals(failedIndexes(result), List.of(1));
      assertEquals(written(ingestedBatch()), expected);
      scopedReason = result.getFailedEvents().get(0).getReason();
    }

    String writerReason =
        postBatch(batch(SAMPLE_START_EVENT, EVENT_WITH_EMPTY_JOB_NAME))
            .getFailedEvents()
            .get(0)
            .getReason();
    assertNotEquals(
        scopedReason,
        writerReason,
        "a caller without type-level write access was given the conversion detail");
  }

  /** The events that converted still go through the per-URN check, which refuses the batch. */
  @Test
  public void testNonWriterWithAConvertibleEventStillGets403() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(1)) {
      allowTypeLevelWrite(authUtil, false);
      assertEquals(
          batchStatusOf(batch(SAMPLE_START_EVENT, JOB_EVENT_WITHOUT_JOB_NAME)),
          HttpStatus.FORBIDDEN);
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  /** A malformed event is a 400 on the single path whoever asks, so it reveals nothing. */
  @Test
  public void testMalformedBatchEventIsReportedToANonWriter() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockTypeLevelWrite(false)) {
      LineageBatchResult result = controller.postEventBatchRaw(batch("1")).getBody();
      assertEquals(failedIndexes(result), List.of(0));
    }
  }

  /**
   * A converter bug is a server fault: reporting it as a non-retriable per-event failure would make
   * the producer drop an event a fixed server could store.
   */
  @Test
  public void testConverterBugFailsTheWholeBatch() {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0);
        MockedConstruction<RunEventMapper> mapper =
            Mockito.mockConstruction(
                RunEventMapper.class,
                (mock, ctx) ->
                    when(mock.map(any(OpenLineage.RunEvent.class), any()))
                        .thenThrow(new NullPointerException()))) {
      expectThrows(
          NullPointerException.class,
          () -> controller.postEventBatchRaw(batch(SAMPLE_START_EVENT)));
      verify(entityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  /**
   * The write context allows system authentication, so its actor context is the system actor. The
   * audit stamp and the 403 have to name the caller instead, or every batched write would be
   * attributed to DataHub itself.
   */
  @Test
  public void testBatchStampsAndNamesTheCallerNotTheSystemActor() {
    postBatch(batch(SAMPLE_START_EVENT, SAMPLE_DATASET_EVENT));
    for (BatchItem item : ingestedBatch().getItems()) {
      assertEquals(item.getAuditStamp().getActor().toString(), TEST_USER, item.getUrn().toString());
    }

    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(1)) {
      UnauthorizedException e =
          expectThrows(
              UnauthorizedException.class,
              () -> controller.postEventBatchRaw(batch(SAMPLE_START_EVENT)));
      assertTrue(e.getMessage().contains(TEST_USER), e.getMessage());
    }
  }

  /**
   * The response is the spec's wire contract, and Lombok's getter names are camelCase, so the
   * snake_case field names have to survive serialization.
   */
  @Test
  public void testResultSerializesWithTheSpecFieldNames() throws Exception {
    String json =
        new com.fasterxml.jackson.databind.ObjectMapper()
            .writeValueAsString(
                LineageBatchResult.of(
                    2, 1, List.of(new LineageBatchResult.FailedEvent(1, "nope", false))));

    assertTrue(json.contains("\"failed_events\""), json);
    assertTrue(json.contains("\"non_retriable\""), json);
  }

  /** Posts the batch as a caller allowed to write everything it touches. */
  private LineageBatchResult postBatch(String body) {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0)) {
      allowTypeLevelWrite(authUtil, true);
      ResponseEntity<LineageBatchResult> response = controller.postEventBatchRaw(body);
      assertEquals(response.getStatusCode(), HttpStatus.OK);
      return response.getBody();
    }
  }

  /** Posts the batch and maps any exception to the status the global handler would return. */
  private HttpStatusCode batchStatusOf(String body) {
    try {
      return controller.postEventBatchRaw(body).getStatusCode();
    } catch (UnauthorizedException e) {
      return GlobalControllerExceptionHandler.handleUnauthorizedException(e).getStatusCode();
    } catch (UnprocessableEntityException e) {
      return GlobalControllerExceptionHandler.handleUnprocessableEntityException(e).getStatusCode();
    } catch (IllegalArgumentException e) {
      return GlobalControllerExceptionHandler.handleUrnException(e).getStatusCode();
    }
  }

  /** Posts the event alone and returns the "urn aspect" pairs it writes. */
  private Set<String> writtenAlone(String event) {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0)) {
      controller.postRunEventRaw(event);
    }
    Set<String> written = written(ingestedBatch());
    Mockito.clearInvocations(entityService);
    return written;
  }

  private static Set<String> written(AspectsBatch batch) {
    return batch.getItems().stream()
        .map(item -> item.getUrn() + " " + item.getAspectName())
        .collect(Collectors.toSet());
  }

  private static Set<String> urnsOf(AspectsBatch batch) {
    return batch.getItems().stream()
        .map(item -> item.getUrn().toString())
        .collect(Collectors.toSet());
  }

  private static List<Integer> failedIndexes(LineageBatchResult result) {
    return result.getFailedEvents().stream()
        .map(LineageBatchResult.FailedEvent::getIndex)
        .collect(Collectors.toList());
  }

  private AspectsBatch ingestedBatch() {
    ArgumentCaptor<AspectsBatch> captured = ArgumentCaptor.forClass(AspectsBatch.class);
    verify(entityService, times(1)).ingestProposal(any(), captured.capture(), anyBoolean());
    return captured.getValue();
  }

  private static String batch(String... events) {
    return "[" + String.join(",", events) + "]";
  }

  /** Posts the event, expects one ingested batch, and returns the entity types it wrote. */
  private Set<String> assertDispatched(String body) {
    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0)) {
      ResponseEntity<Void> response = controller.postRunEventRaw(body);

      assertEquals(response.getStatusCode(), HttpStatus.CREATED);
      ArgumentCaptor<AspectsBatch> batch = ArgumentCaptor.forClass(AspectsBatch.class);
      verify(entityService, times(1)).ingestProposal(any(), batch.capture(), anyBoolean());
      return batch.getValue().getItems().stream()
          .map(item -> item.getUrn().getEntityType())
          .collect(Collectors.toSet());
    }
  }

  @Test
  public void testRepeatedProposalIsNotMistakenForADroppedOne() {
    // A dataset listed as both input and output yields the same aspect twice. The batch keeps
    // one of them, which is not a validation failure. Equal system metadata makes the repeat
    // deterministic: without it each item is stamped with the millisecond it was built in.
    MetadataChangeProposal status =
        statusProposal(ChangeType.UPSERT).setSystemMetadata(fixedSystemMetadata());
    MetadataChangeProposal sameStatus =
        statusProposal(ChangeType.UPSERT).setSystemMetadata(fixedSystemMetadata());

    try (MockedStatic<AuthenticationContext> authContext = mockAuthentication();
        MockedStatic<EntityAuthorizationUtils> authUtil = mockIngestAuthorization(0);
        MockedConstruction<RunEventMapper> mapper =
            Mockito.mockConstruction(
                RunEventMapper.class,
                (mock, ctx) ->
                    when(mock.map(any(OpenLineage.RunEvent.class), any()))
                        .thenReturn(Stream.of(status, sameStatus)))) {
      assertEquals(statusOf(SAMPLE_START_EVENT), HttpStatus.CREATED);
      verify(entityService, times(1)).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());
    }
  }

  private static SystemMetadata fixedSystemMetadata() {
    return new SystemMetadata().setRunId("run").setLastObserved(1L);
  }

  private static MetadataChangeProposal statusProposal(ChangeType changeType) {
    return new MetadataChangeProposal()
        .setEntityType("dataset")
        .setEntityUrn(UrnUtils.getUrn(SAMPLE_DATASET_URN))
        .setChangeType(changeType)
        .setAspectName("status")
        .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
  }

  /** Posts the event and maps any exception to the status the global handler would return. */
  private HttpStatusCode statusOf(String event) {
    try {
      return controller.postRunEventRaw(event).getStatusCode();
    } catch (UnauthorizedException e) {
      return GlobalControllerExceptionHandler.handleUnauthorizedException(e).getStatusCode();
    } catch (UnprocessableEntityException e) {
      return GlobalControllerExceptionHandler.handleUnprocessableEntityException(e).getStatusCode();
    } catch (IllegalArgumentException e) {
      return GlobalControllerExceptionHandler.handleUrnException(e).getStatusCode();
    }
  }

  private MockedStatic<AuthenticationContext> mockAuthentication() {
    MockedStatic<AuthenticationContext> authContext =
        Mockito.mockStatic(AuthenticationContext.class);
    authContext.when(AuthenticationContext::getAuthentication).thenReturn(authentication);
    return authContext;
  }

  /** Allows every proposal except the first {@code deniedCount}. */
  private static MockedStatic<EntityAuthorizationUtils> mockIngestAuthorization(int deniedCount) {
    MockedStatic<EntityAuthorizationUtils> authUtil =
        Mockito.mockStatic(EntityAuthorizationUtils.class);
    authUtil
        .when(() -> EntityAuthorizationUtils.isAPIAuthorizedIngest(any(), any(), any()))
        .thenAnswer(inv -> authorize(inv.getArgument(2), deniedCount));
    return authUtil;
  }

  private static MockedStatic<EntityAuthorizationUtils> mockTypeLevelWrite(boolean allowed) {
    MockedStatic<EntityAuthorizationUtils> authUtil =
        Mockito.mockStatic(EntityAuthorizationUtils.class);
    allowTypeLevelWrite(authUtil, allowed);
    return authUtil;
  }

  private static void allowTypeLevelWrite(
      MockedStatic<EntityAuthorizationUtils> authUtil, boolean allowed) {
    authUtil
        .when(() -> EntityAuthorizationUtils.isAPIAuthorizedWriteEntityTypes(any(), any(), any()))
        .thenReturn(allowed);
  }

  private static List<Pair<MetadataChangeProposal, Integer>> authorize(
      java.util.Collection<MetadataChangeProposal> mcps, int deniedCount) {
    List<MetadataChangeProposal> ordered = List.copyOf(mcps);
    return IntStream.range(0, ordered.size())
        .mapToObj(
            i ->
                Pair.of(
                    ordered.get(i),
                    i < deniedCount
                        ? com.linkedin.restli.common.HttpStatus.S_403_FORBIDDEN.getCode()
                        : com.linkedin.restli.common.HttpStatus.S_200_OK.getCode()))
        .collect(Collectors.toList());
  }
}
