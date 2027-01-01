package com.linkedin.datahub.upgrade.restoreindices;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import io.ebean.Database;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SendMAEStepTest {

  @Mock private EntityService<?> mockEntityService;

  @Mock private UpgradeContext mockContext;

  @Mock private UpgradeReport mockReport;

  @Mock private OperationContext mockOpContext;

  // Use a real H2 database instead of mocking
  private Database database;
  private SendMAEStep sendMAEStep;
  private Map<String, Optional<String>> parsedArgs;

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);

    // Create a real H2 in-memory database for testing with a unique name to avoid conflicts
    String instanceId = "sendmae_" + UUID.randomUUID().toString().replace("-", "");
    String serverName = "sendmae_test_" + UUID.randomUUID().toString().replace("-", "");
    database = EbeanTestUtils.createNamedTestServer(instanceId, serverName);

    // Setup the test database with required schema if needed
    setupTestDatabase();

    // Create the real SendMAEStep with the test database
    sendMAEStep = new SendMAEStep(database, mockEntityService);

    parsedArgs = new HashMap<>();

    when(mockContext.parsedArgs()).thenReturn(parsedArgs);
    when(mockContext.report()).thenReturn(mockReport);
    when(mockContext.opContext()).thenReturn(mockOpContext);

    // Setup default result for entityService
    RestoreIndicesResult mockResult = new RestoreIndicesResult();
    mockResult.rowsMigrated = 0;
    mockResult.ignored = 0;

    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(mockResult));
  }

  @AfterMethod
  public void cleanup() {
    if (database != null) {
      database.shutdown();
    }
  }

  private void setupTestDatabase() {
    // Insert a few test rows
    insertTestRow("urn:li:test:1", "testAspect", 0, Instant.now(), "testUser");
  }

  private void insertTestRow(
      String urn, String aspect, long version, Instant createdTime, String createdBy) {
    EbeanAspectV2 aspectV2 = new EbeanAspectV2();
    aspectV2.setUrn(urn);
    aspectV2.setAspect(aspect);
    aspectV2.setVersion(version);
    aspectV2.setMetadata("{}"); // Required field
    // Set the required createdOn timestamp
    aspectV2.setCreatedOn(Timestamp.from(createdTime));
    // Set the required createdBy field
    aspectV2.setCreatedBy(createdBy);
    // createdFor is nullable, so we can leave it null
    database.save(aspectV2);
  }

  private void clearTestRows() {
    // Use truncate for faster cleanup between tests
    database.truncate(EbeanAspectV2.class);
  }

  private void insertTestRows(int count, String aspectName) {
    clearTestRows();
    Instant now = Instant.now();
    for (int i = 0; i < count; i++) {
      // Create test rows with different timestamps for testing time-based queries
      Instant timestamp = now.minusSeconds(i * 3600); // Each row 1 hour apart
      insertTestRow(
          "urn:li:test:" + i,
          aspectName != null ? aspectName : "testAspect",
          0,
          timestamp,
          "testUser");
    }
  }

  private void mockAspectCount(int count) {
    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(count);
  }

  /** Enables createdOn pagination with one row per batch and returns a migrated first batch. */
  private RestoreIndicesResult setupSingleRowCreatedOnBatch() {
    parsedArgs.put(RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.BATCH_SIZE_ARG_NAME, Optional.of("1"));

    RestoreIndicesResult batch = new RestoreIndicesResult();
    batch.rowsMigrated = 1;
    batch.lastCreatedOn = Timestamp.from(Instant.parse("2026-12-17T00:00:01Z"));
    batch.lastUrn = "urn:li:test:1";
    batch.lastAspect = "aspectA";
    return batch;
  }

  @Test
  public void testId() {
    assertEquals(sendMAEStep.id(), "SendMAEStep");
  }

  @Test
  public void testRetryCount() {
    assertEquals(sendMAEStep.retryCount(), 0);
  }

  @Test
  public void testExecutableWithDefaultArgs() {
    // Insert a few test rows
    insertTestRows(5, null);

    // Mock countAspect to return 5 rows
    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(5);

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify
    assertTrue(result instanceof DefaultUpgradeStepResult);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(result.stepId(), sendMAEStep.id());
    assertEquals(result.action(), UpgradeStepResult.Action.CONTINUE);

    // Verify argument defaults using a capture
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());

    RestoreIndicesArgs capturedArgs = argsCaptor.getValue();
    assertEquals(capturedArgs.batchSize, 1000);
    assertEquals(capturedArgs.limit, 1000);
    assertEquals(capturedArgs.numThreads, 1);
    assertEquals(capturedArgs.batchDelayMs, 250);
    assertEquals(capturedArgs.start, 0);
    assertFalse(capturedArgs.urnBasedPagination);
    assertFalse(capturedArgs.latestVersionIndexHint);
    assertFalse(capturedArgs.createDefaultAspects);
  }

  @Test
  public void testExecutableWithCustomArgs() {
    // Setup custom args
    parsedArgs.put(RestoreIndices.BATCH_SIZE_ARG_NAME, Optional.of("500"));
    parsedArgs.put(RestoreIndices.NUM_THREADS_ARG_NAME, Optional.of("2"));
    parsedArgs.put(RestoreIndices.BATCH_DELAY_MS_ARG_NAME, Optional.of("100"));
    parsedArgs.put(RestoreIndices.STARTING_OFFSET_ARG_NAME, Optional.of("100"));
    parsedArgs.put(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.CREATE_DEFAULT_ASPECTS_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.ASPECT_NAME_ARG_NAME, Optional.of("testAspect"));
    parsedArgs.put(RestoreIndices.URN_ARG_NAME, Optional.of("testUrn"));

    // Insert some test data
    insertTestRows(5, "testAspect");

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(5);

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify
    assertTrue(result instanceof DefaultUpgradeStepResult);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(result.stepId(), sendMAEStep.id());
    assertEquals(result.action(), UpgradeStepResult.Action.CONTINUE);

    // Verify custom args
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());

    RestoreIndicesArgs capturedArgs = argsCaptor.getValue();
    assertEquals(capturedArgs.batchSize, 500);
    assertEquals(capturedArgs.limit, 500);
    assertEquals(capturedArgs.numThreads, 2);
    assertEquals(capturedArgs.batchDelayMs, 100);
    assertEquals(capturedArgs.start, 100);
    assertTrue(capturedArgs.urnBasedPagination);
    assertTrue(capturedArgs.latestVersionIndexHint);
    assertTrue(capturedArgs.createDefaultAspects);
    assertEquals(capturedArgs.aspectName, "testAspect");
    assertEquals(capturedArgs.urn, "testUrn");
  }

  @Test
  public void testExecutableWithUrnLike() {
    // Setup
    parsedArgs.put(RestoreIndices.URN_LIKE_ARG_NAME, Optional.of("urn:li:test:%"));

    // Insert data that matches the URN pattern
    insertTestRows(3, null);

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(3);

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify urn like parameter
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());

    RestoreIndicesArgs capturedArgs = argsCaptor.getValue();
    assertEquals(capturedArgs.urnLike, "urn:li:test:%");
  }

  @Test
  public void testExecutableWithPitEpochMs() {
    // Setup time range query parameters
    long currentTimeMs = System.currentTimeMillis();
    long oneHourAgoMs = currentTimeMs - (60 * 60 * 1000);

    parsedArgs.put(
        RestoreIndices.LE_PIT_EPOCH_MS_ARG_NAME, Optional.of(String.valueOf(currentTimeMs)));
    parsedArgs.put(
        RestoreIndices.GE_PIT_EPOCH_MS_ARG_NAME, Optional.of(String.valueOf(oneHourAgoMs)));

    // Add some test data with timestamps that fall within the time range
    Instant now = Instant.now();
    Instant oneHourAgo = now.minusSeconds(3600);
    Instant twoHoursAgo = now.minusSeconds(7200);

    clearTestRows();
    insertTestRow("urn:li:test:1", "testAspect", 0, now, "testUser"); // Within range
    insertTestRow("urn:li:test:2", "testAspect", 0, oneHourAgo, "testUser"); // Edge of range
    insertTestRow("urn:li:test:3", "testAspect", 0, twoHoursAgo, "testUser"); // Outside range

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(2);

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify pit epoch parameters
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());

    RestoreIndicesArgs capturedArgs = argsCaptor.getValue();
    assertEquals(capturedArgs.lePitEpochMs, currentTimeMs);
    assertEquals(capturedArgs.gePitEpochMs, oneHourAgoMs);
  }

  @Test
  public void testExecutableWithAspectNames() {
    // Setup
    parsedArgs.put(RestoreIndices.ASPECT_NAMES_ARG_NAME, Optional.of("aspect1,aspect2,aspect3"));

    // Add test data for these aspects
    Instant now = Instant.now();
    clearTestRows();
    insertTestRow("urn:li:test:1", "aspect1", 0, now, "testUser");
    insertTestRow("urn:li:test:2", "aspect2", 0, now, "testUser");
    insertTestRow("urn:li:test:3", "aspect3", 0, now, "testUser");

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(3);

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());
    RestoreIndicesArgs capturedArgs = argsCaptor.getValue();
    assertEquals(capturedArgs.aspectNames.size(), 3);
    assertTrue(capturedArgs.aspectNames.contains("aspect1"));
    assertTrue(capturedArgs.aspectNames.contains("aspect2"));
    assertTrue(capturedArgs.aspectNames.contains("aspect3"));
  }

  @Test(timeOut = 10000) // 10 second timeout
  public void testExecutableWithUrnBasedPagination() {
    // Setup
    parsedArgs.put(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.BATCH_SIZE_ARG_NAME, Optional.of("2"));

    // Insert enough rows to trigger pagination
    insertTestRows(5, null);

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(5);

    // Setup sequential results for pagination
    RestoreIndicesResult firstResult = new RestoreIndicesResult();
    firstResult.rowsMigrated = 2;
    firstResult.ignored = 0;
    firstResult.lastUrn = "urn:li:test:1";
    firstResult.lastAspect = "testAspect";

    RestoreIndicesResult secondResult = new RestoreIndicesResult();
    secondResult.rowsMigrated = 2;
    secondResult.ignored = 0;
    secondResult.lastUrn = "urn:li:test:3";
    secondResult.lastAspect = "testAspect";

    RestoreIndicesResult thirdResult = new RestoreIndicesResult();
    thirdResult.rowsMigrated = 1;
    thirdResult.ignored = 0;
    thirdResult.lastUrn = "urn:li:test:4";
    thirdResult.lastAspect = "testAspect";

    // Mock the sequential calls with different results
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(firstResult))
        .thenReturn(Collections.singletonList(secondResult))
        .thenReturn(Collections.singletonList(thirdResult));

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify it succeeded
    assertTrue(result instanceof DefaultUpgradeStepResult);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(result.stepId(), sendMAEStep.id());
    assertEquals(result.action(), UpgradeStepResult.Action.CONTINUE);

    // The third batch is shorter than batchSize, so there is no fourth query
    verify(mockEntityService, times(3))
        .restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any());

    // Verify the args used for each call
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService, times(3))
        .restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());

    RestoreIndicesArgs firstCallArgs = argsCaptor.getAllValues().get(0);
    RestoreIndicesArgs secondCallArgs = argsCaptor.getAllValues().get(1);
    RestoreIndicesArgs thirdCallArgs = argsCaptor.getAllValues().get(2);

    // First call should have null for lastUrn and lastAspect
    assertEquals(firstCallArgs.lastUrn, "");
    assertEquals(firstCallArgs.lastAspect, "");

    // Second call should have the values from firstResult
    assertEquals(secondCallArgs.lastUrn, "urn:li:test:1");
    assertEquals(secondCallArgs.lastAspect, "testAspect");

    // Third call should have the values from secondResult
    assertEquals(thirdCallArgs.lastUrn, "urn:li:test:3");
    assertEquals(thirdCallArgs.lastAspect, "testAspect");
  }

  @Test
  public void testContainsKey() {
    Map<String, Optional<String>> map = new HashMap<>();
    map.put("key1", Optional.of("value1"));
    map.put("key2", Optional.empty());

    assertTrue(sendMAEStep.containsKey(map, "key1"));
    assertFalse(sendMAEStep.containsKey(map, "key2"));
    assertFalse(sendMAEStep.containsKey(map, "nonExistentKey"));
  }

  @Test
  public void testExecutableWithError() {
    // Insert rows so the query returns data
    insertTestRows(10, null);

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(10);

    // Force the service to throw an exception
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenThrow(new RuntimeException("Test exception"));

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify failure
    assertTrue(result instanceof DefaultUpgradeStepResult);
    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(result.stepId(), sendMAEStep.id());
  }

  @Test
  public void testUrnBasedPaginationExecutableWithError() {
    parsedArgs.put(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME, Optional.of("true"));

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(10);

    // Force the service to throw an exception
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenThrow(new RuntimeException("Test exception"));

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify failure
    assertTrue(result instanceof DefaultUpgradeStepResult);
    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(result.stepId(), sendMAEStep.id());

    // verify exception reported
    verify(mockReport, atLeastOnce()).addLine(anyString(), any(Exception.class));
  }

  @Test
  public void testReportAddedLines() {
    // Insert some test data
    insertTestRows(1, null);

    // Execute
    sendMAEStep.executable().apply(mockContext);

    // Verify report lines are added
    verify(mockReport, atLeastOnce()).addLine(anyString());
  }

  @Test
  public void testExecutableWithCreateDefaultAspects() {
    // Setup
    parsedArgs.put(RestoreIndices.CREATE_DEFAULT_ASPECTS_ARG_NAME, Optional.of("true"));

    // Insert test data
    insertTestRows(3, null);

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(3);

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify result
    assertTrue(result instanceof DefaultUpgradeStepResult);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(result.stepId(), sendMAEStep.id());
    assertEquals(result.action(), UpgradeStepResult.Action.CONTINUE);

    // Verify createDefaultAspects parameter
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());

    RestoreIndicesArgs capturedArgs = argsCaptor.getValue();
    assertTrue(capturedArgs.createDefaultAspects);
  }

  @Test
  public void testExecutableWithNullResultFromFuture() {
    // Insert test data to trigger processing
    insertTestRows(5, null);

    // Enable URN-based pagination to hit log.error in URN-based pagination path
    parsedArgs.put(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME, Optional.of("true"));

    // Mock the entity service to throw an exception (not NoSuchElementException)
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenThrow(new RuntimeException("Test exception"));

    // Execute
    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    // Verify failure when exception is thrown in URN-based pagination
    // This tests the log.error in the URN-based pagination path
    assertTrue(result instanceof DefaultUpgradeStepResult);
    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(result.stepId(), sendMAEStep.id());
    assertEquals(result.action(), UpgradeStepResult.Action.CONTINUE);
  }

  @Test
  public void testExecutableWithOrderByCreatedOnPagination() {
    parsedArgs.put(RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.BATCH_SIZE_ARG_NAME, Optional.of("2"));
    parsedArgs.put(RestoreIndices.GE_PIT_EPOCH_MS_ARG_NAME, Optional.of("1700000000000"));
    parsedArgs.put(RestoreIndices.LE_PIT_EPOCH_MS_ARG_NAME, Optional.of("1700000099000"));

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(3);

    Timestamp t1 = Timestamp.from(Instant.parse("2026-12-17T00:00:01.123456Z"));
    Timestamp t2 = Timestamp.from(Instant.parse("2026-12-17T00:00:02.654321Z"));

    RestoreIndicesResult batch1 = new RestoreIndicesResult();
    batch1.rowsMigrated = 2;
    batch1.lastCreatedOn = t1;
    batch1.lastUrn = "urn:li:test:1";
    batch1.lastAspect = "aspectA";

    RestoreIndicesResult batch2 = new RestoreIndicesResult();
    batch2.rowsMigrated = 1;
    batch2.lastCreatedOn = t2;
    batch2.lastUrn = "urn:li:test:2";
    batch2.lastAspect = "aspectB";

    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(batch1))
        .thenReturn(Collections.singletonList(batch2));

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService, times(2))
        .restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());

    var calls = argsCaptor.getAllValues();
    assertTrue(calls.get(0).orderByCreatedOn);
    assertFalse(calls.get(0).latestVersionIndexHint);
    assertNull(calls.get(0).lastCreatedOn);
    assertEquals(calls.get(0).lastUrn, "");
    assertEquals(calls.get(0).lastAspect, "");
    assertEquals(calls.get(0).start, 0);

    assertEquals(calls.get(1).lastCreatedOn, t1);
    assertEquals(calls.get(1).lastUrn, "urn:li:test:1");
    assertEquals(calls.get(1).lastAspect, "aspectA");
    assertEquals(calls.get(1).start, 0);
  }

  @Test
  public void testExecutableWithOrderByCreatedOnResumeArgs() {
    String isoCursor = "2026-12-17T01:02:03.456789Z";
    parsedArgs.put(RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.LAST_CREATED_ON_ARG_NAME, Optional.of(isoCursor));
    parsedArgs.put(RestoreIndices.LAST_URN_ARG_NAME, Optional.of("urn:li:test:resume"));
    parsedArgs.put(RestoreIndices.LAST_ASPECT_ARG_NAME, Optional.of("resumeAspect"));

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(0);
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.emptyList());

    UpgradeStepResult isoResult = sendMAEStep.executable().apply(mockContext);
    assertEquals(isoResult.result(), DataHubUpgradeState.SUCCEEDED);

    ArgumentCaptor<RestoreIndicesArgs> isoCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), isoCaptor.capture(), any());
    assertEquals(isoCaptor.getValue().lastCreatedOn, Timestamp.from(Instant.parse(isoCursor)));
    assertEquals(isoCaptor.getValue().lastUrn, "urn:li:test:resume");
    assertEquals(isoCaptor.getValue().lastAspect, "resumeAspect");

    // Also verify numeric epoch-ms resume cursor
    reset(mockEntityService);
    long epochMs = 1_700_000_005_000L;
    parsedArgs.put(RestoreIndices.LAST_CREATED_ON_ARG_NAME, Optional.of(Long.toString(epochMs)));
    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(0);
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.emptyList());

    UpgradeStepResult epochResult = sendMAEStep.executable().apply(mockContext);
    assertEquals(epochResult.result(), DataHubUpgradeState.SUCCEEDED);

    ArgumentCaptor<RestoreIndicesArgs> epochCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), epochCaptor.capture(), any());
    assertEquals(
        epochCaptor.getValue().lastCreatedOn, Timestamp.from(Instant.ofEpochMilli(epochMs)));
  }

  @Test
  public void testExecutableWithOrderByCreatedOnNonAdvancingCursorFails() {
    RestoreIndicesResult stalled = setupSingleRowCreatedOnBatch();

    mockAspectCount(2);
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(stalled))
        .thenReturn(Collections.singletonList(stalled));

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);
    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(mockEntityService, times(2)).restoreIndices(eq(mockOpContext), any(), any());
  }

  @Test
  public void testExecutableOrderByCreatedOnPrecedenceOverUrnBasedPagination() {
    parsedArgs.put(RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME, Optional.of("true"));

    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(0);
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.emptyList());

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    verify(mockReport)
        .addLine(
            "Both orderByCreatedOn and urnBasedPagination are enabled; orderByCreatedOn takes precedence.");
  }

  @DataProvider(name = "paginationModes")
  public Object[][] paginationModes() {
    return new Object[][] {
      {RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME},
      {RestoreIndices.URN_BASED_PAGINATION_ARG_NAME},
      {null}
    };
  }

  @Test(dataProvider = "paginationModes")
  public void testFailedBatchFailsTheStepInEveryPaginationMode(String modeArg) {
    if (modeArg != null) {
      parsedArgs.put(modeArg, Optional.of("true"));
    }
    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(5);

    RestoreIndicesResult failedBatch = new RestoreIndicesResult();
    failedBatch.failed = true;
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(failedBatch));

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testKeysetFailedBatchReportsTheCursorItStartsAfter() {
    RestoreIndicesResult first = setupSingleRowCreatedOnBatch();
    RestoreIndicesResult failedBatch = new RestoreIndicesResult();
    failedBatch.failed = true;

    mockAspectCount(5);
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(first))
        .thenReturn(Collections.singletonList(failedBatch));

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(mockReport)
        .addLine(
            "The failed batch starts after lastCreatedOn=2026-12-17T00:00:01Z, "
                + "lastUrn=urn:li:test:1, lastAspect=aspectA. Resuming from here hits the same "
                + "batch again until the offending row is fixed or excluded.");
  }

  @Test
  public void testUrnPaginationFailedBatchReportsTheCursorItStartsAfter() {
    parsedArgs.put(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.BATCH_SIZE_ARG_NAME, Optional.of("1"));
    RestoreIndicesResult first = new RestoreIndicesResult();
    first.rowsMigrated = 1;
    first.lastUrn = "urn:li:test:1";
    first.lastAspect = "aspectA";
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(first))
        .thenThrow(new RuntimeException("Statement cancelled due to timeout"));

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(mockReport)
        .addLine(
            startsWith(
                "Exception while processing batch. Rerun with the original args, set only the"
                    + " cursor -a urnBasedPagination=true -a 'lastUrn=urn:li:test:1'"
                    + " -a 'lastAspect=aspectA', and drop -a clean (clean would drop the rows"
                    + " already sent)."),
            any(Exception.class));
  }

  @Test
  public void testUrnPaginationFirstBatchFailureReportsNoCursor() {
    parsedArgs.put(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME, Optional.of("true"));
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenThrow(new RuntimeException("Statement cancelled due to timeout"));

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(mockReport)
        .addLine(
            startsWith("Exception while processing batch. The first batch failed"),
            any(Exception.class));
  }

  @Test
  public void testShellQuoteBodyEscapesApostrophe() {
    assertEquals(
        SendMAEStep.shellQuoteBody("urn:li:corpuser:o'brien"), "urn:li:corpuser:o'\\''brien");
    assertEquals(SendMAEStep.shellQuoteBody(null), "");
  }

  @Test
  public void testDescribeUrnPaginationFailureFirstBatch() {
    RestoreIndicesArgs args = new RestoreIndicesArgs();
    args.lastUrn = "";
    args.lastAspect = "";
    args.queryTimeoutSeconds = 120;
    assertEquals(
        SendMAEStep.describeUrnPaginationFailure(args),
        "Exception while processing batch. The first batch failed, so there is no cursor to"
            + " resume from. Rerun with the original args. The next run repeats the same query:"
            + " if it timed out, raise queryTimeoutSeconds (currently 120).");
  }

  @Test
  public void testDescribeUrnPaginationFailureQuotesCursor() {
    RestoreIndicesArgs args = new RestoreIndicesArgs();
    args.lastUrn = "urn:li:corpuser:o'brien";
    args.lastAspect = "status";
    args.queryTimeoutSeconds = 30;
    assertEquals(
        SendMAEStep.describeUrnPaginationFailure(args),
        "Exception while processing batch. Rerun with the original args, set only the cursor"
            + " -a urnBasedPagination=true -a 'lastUrn=urn:li:corpuser:o'\\''brien'"
            + " -a 'lastAspect=status', and drop -a clean (clean would drop the rows already"
            + " sent). The cursor is the start of the failed batch, so a row that always fails"
            + " fails again. The next run repeats the same query: if it timed out, raise"
            + " queryTimeoutSeconds (currently 30).");
  }

  @Test
  public void testFullLastBatchIsFollowedByAnEmptyOne() {
    parsedArgs.put(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.BATCH_SIZE_ARG_NAME, Optional.of("2"));
    // One migrated and one ignored row still fill the batch.
    RestoreIndicesResult full = new RestoreIndicesResult();
    full.rowsMigrated = 1;
    full.ignored = 1;
    full.lastUrn = "urn:li:test:1";
    full.lastAspect = "aspectA";
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(full))
        .thenReturn(Collections.emptyList());

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(mockEntityService, times(2)).restoreIndices(eq(mockOpContext), any(), any());
  }

  @DataProvider(name = "queryTimeouts")
  public Object[][] queryTimeouts() {
    return new Object[][] {{null, 1800}, {"60", 60}, {"0", 0}};
  }

  @Test(dataProvider = "queryTimeouts")
  public void testQueryTimeoutArg(String arg, int expected) {
    if (arg != null) {
      parsedArgs.put(RestoreIndices.QUERY_TIMEOUT_SECONDS_ARG_NAME, Optional.of(arg));
    }
    when(mockEntityService.countAspect(
            any(OperationContext.class), any(RestoreIndicesArgs.class), any()))
        .thenReturn(1);

    sendMAEStep.executable().apply(mockContext);

    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(mockEntityService).restoreIndices(eq(mockOpContext), argsCaptor.capture(), any());
    assertEquals(argsCaptor.getValue().queryTimeoutSeconds, expected);
  }

  @Test
  public void testIgnoredRowsAreNotReportedAsUnsent() {
    parsedArgs.put(RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME, Optional.of("true"));
    Timestamp t1 = Timestamp.from(Instant.parse("2026-12-17T00:00:01Z"));
    RestoreIndicesResult allIgnored = new RestoreIndicesResult();
    allIgnored.ignored = 2;
    allIgnored.lastCreatedOn = t1;
    allIgnored.lastUrn = "urn:li:test:1";
    allIgnored.lastAspect = "aspectA";

    mockAspectCount(2);
    when(mockEntityService.restoreIndices(eq(mockOpContext), any(RestoreIndicesArgs.class), any()))
        .thenReturn(Collections.singletonList(allIgnored))
        .thenReturn(Collections.singletonList(new RestoreIndicesResult()));

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(mockReport, never()).addLine(startsWith("Failed to send MAEs"));
  }

  @DataProvider(name = "invalidKeysetCursors")
  public Object[][] invalidKeysetCursors() {
    String createdOn = "2026-12-17T01:02:03Z";
    return new Object[][] {
      {true, createdOn, null, null},
      {true, createdOn, "urn:li:test:1", null},
      {true, null, "urn:li:test:1", "aspectA"},
      {true, null, "urn:li:test:1", null},
      {false, createdOn, "urn:li:test:1", "aspectA"},
    };
  }

  @Test(dataProvider = "invalidKeysetCursors")
  public void testPartialOrMisplacedKeysetCursorIsRejected(
      boolean orderByCreatedOn, String lastCreatedOn, String lastUrn, String lastAspect) {
    if (orderByCreatedOn) {
      parsedArgs.put(RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME, Optional.of("true"));
    }
    if (lastCreatedOn != null) {
      parsedArgs.put(RestoreIndices.LAST_CREATED_ON_ARG_NAME, Optional.of(lastCreatedOn));
    }
    if (lastUrn != null) {
      parsedArgs.put(RestoreIndices.LAST_URN_ARG_NAME, Optional.of(lastUrn));
    }
    if (lastAspect != null) {
      parsedArgs.put(RestoreIndices.LAST_ASPECT_ARG_NAME, Optional.of(lastAspect));
    }

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(mockEntityService, never()).restoreIndices(any(), any(RestoreIndicesArgs.class), any());
  }

  @Test
  public void testMalformedLastCreatedOnFailsTheStepInsteadOfThrowing() {
    parsedArgs.put(RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME, Optional.of("true"));
    parsedArgs.put(RestoreIndices.LAST_CREATED_ON_ARG_NAME, Optional.of("not-a-timestamp"));

    UpgradeStepResult result = sendMAEStep.executable().apply(mockContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(mockReport).addLine(eq("Invalid argument"), any(Exception.class));
  }
}
