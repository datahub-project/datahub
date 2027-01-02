package com.linkedin.metadata.search.elasticsearch.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClusterAccess;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.mockito.ArgumentCaptor;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.core.CountResponse;
import org.opensearch.client.tasks.GetTaskRequest;
import org.opensearch.client.tasks.GetTaskResponse;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.AbstractBulkByScrollRequest;
import org.opensearch.index.reindex.BulkByScrollTask;
import org.opensearch.index.reindex.DeleteByQueryRequest;
import org.opensearch.index.reindex.UpdateByQueryRequest;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;
import org.opensearch.tasks.TaskInfo;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ThrottledDeleteByQueryTest {

  private static final String TASK = "node-1:42";
  private static final Script CLEAR_VIA =
      new Script(
          ScriptType.INLINE, Script.DEFAULT_SCRIPT_LANG, "ctx._source.remove('via')", Map.of());
  private static final ByQueryChange UPDATE = ByQueryChange.update(CLEAR_VIA);
  private static final DeleteByQueryTarget TARGET =
      new DeleteByQueryTarget(
          SearchComponent.SEARCH_V3,
          List.of("primaryindex_v3", "defaultindex_v3"),
          QueryBuilders.termQuery("_entityType", "dataJob"));

  private SearchClientShim<?> client;
  private OperationContext opContext;
  private final AtomicLong now = new AtomicLong();
  private final List<Long> sleeps = new ArrayList<>();

  @BeforeMethod
  public void setup() throws IOException {
    client = mock(SearchClientShim.class);
    opContext = mock(OperationContext.class);
    SearchContext searchContext = mock(SearchContext.class);
    when(opContext.getSearchContext()).thenReturn(searchContext);
    when(searchContext.requireSearchClusterAccess()).thenReturn(SearchClusterAccess.fixed(client));
    when(client.submitDeleteByQueryTask(any(), any(DeleteByQueryRequest.class), any()))
        .thenReturn(TASK);
    when(client.submitUpdateByQueryTask(any(), any(UpdateByQueryRequest.class), any()))
        .thenReturn(TASK);
    now.set(0);
    sleeps.clear();
  }

  @Test
  public void testRunsAThrottledSlicedTaskThatCarriesOnPastConflicts() throws IOException {
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(rawTaskResponse(false, "deleted", 3)))
        .thenReturn(Optional.of(rawTaskResponse(true, "deleted", 10)));
    counts(0);
    List<String> polls = new ArrayList<>();

    ThrottledDeleteByQuery.Outcome outcome =
        deleter(settings(2, 0))
            .run(opContext, TARGET, ByQueryChange.DELETE, () -> polls.add("renew"));

    assertEquals(outcome, new ThrottledDeleteByQuery.Outcome(10, 0, 1));
    assertTrue(outcome.isComplete());
    assertEquals(polls, List.of("renew"));
    assertEquals(sleeps, List.of(100L));
    ArgumentCaptor<DeleteByQueryRequest> request =
        ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    verify(client).submitDeleteByQueryTask(any(), request.capture(), any());
    assertEquals(List.of(request.getValue().indices()), TARGET.indices());
    assertSame(request.getValue().getSearchRequest().source().query(), TARGET.query());
    assertEquals(request.getValue().getSlices(), AbstractBulkByScrollRequest.AUTO_SLICES);
    assertEquals(request.getValue().getRequestsPerSecond(), 50f);
    assertEquals(request.getValue().getBatchSize(), 500);
    assertFalse(request.getValue().isAbortOnVersionConflict());
    assertTrue(request.getValue().isRefresh());
    ArgumentCaptor<GetTaskRequest> taskRequest = ArgumentCaptor.forClass(GetTaskRequest.class);
    verify(client, times(2)).getTask(taskRequest.capture(), any());
    assertEquals(taskRequest.getValue().getNodeId(), "node-1");
    assertEquals(taskRequest.getValue().getTaskId(), 42L);
    verify(client, never()).performLowLevelRequest(any(), any());
  }

  @Test
  public void testRunsAnotherTaskWhileDocumentsStillMatch() throws IOException {
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(bulkTaskResponse(0, 7)))
        .thenReturn(Optional.of(bulkTaskResponse(0, 2)));
    counts(2, 0);

    ThrottledDeleteByQuery.Outcome outcome =
        deleter(settings(1, 0)).run(opContext, TARGET, ByQueryChange.DELETE, () -> {});

    assertEquals(outcome, new ThrottledDeleteByQuery.Outcome(9, 0, 2));
    verify(client, times(2)).submitDeleteByQueryTask(any(), any(), any());
  }

  @Test
  public void testStopsAfterTheRetriesAndReportsWhatStillMatches() throws IOException {
    when(client.getTask(any(), any())).thenReturn(Optional.of(bulkTaskResponse(0, 1)));
    counts(3);

    ThrottledDeleteByQuery.Outcome outcome =
        deleter(settings(1, 0)).run(opContext, TARGET, ByQueryChange.DELETE, () -> {});

    assertEquals(outcome, new ThrottledDeleteByQuery.Outcome(2, 3, 2));
    assertFalse(outcome.isComplete());
  }

  @Test
  public void testATaskTheEngineNoLongerKnowsHasEnded() throws IOException {
    when(client.getTask(any(), any())).thenReturn(Optional.empty());
    counts(0);

    ThrottledDeleteByQuery.Outcome outcome =
        deleter(settings(0, 0)).run(opContext, TARGET, ByQueryChange.DELETE, () -> {});

    assertEquals(outcome, new ThrottledDeleteByQuery.Outcome(0, 0, 1));
    verify(client, never()).performLowLevelRequest(any(), any());
  }

  @Test
  public void testCancelsATaskThatRunsPastTheTimeout() throws IOException {
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(rawTaskResponse(false, "deleted", 1)));

    IllegalStateException e =
        expectThrows(
            IllegalStateException.class,
            () -> deleter(settings(0, 250)).run(opContext, TARGET, ByQueryChange.DELETE, () -> {}));

    assertTrue(e.getMessage().contains(TASK));
    assertCancelled();
  }

  @Test
  public void testCancelsTheTaskWhenTheCallerStopsWaiting() throws IOException {
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(rawTaskResponse(false, "deleted", 1)));
    IllegalStateException lockLost = new IllegalStateException("lock lost");

    IllegalStateException e =
        expectThrows(
            IllegalStateException.class,
            () ->
                deleter(settings(0, 0))
                    .run(
                        opContext,
                        TARGET,
                        ByQueryChange.DELETE,
                        () -> {
                          throw lockLost;
                        }));

    assertSame(e, lockLost);
    assertCancelled();
    verify(client, never()).count(any(), any(), any());
  }

  @Test
  public void testATargetWithoutIndicesTouchesNothing() throws IOException {
    DeleteByQueryTarget none =
        new DeleteByQueryTarget(SearchComponent.GRAPH, List.of(), QueryBuilders.matchAllQuery());

    assertEquals(deleter(settings(0, 0)).count(opContext, none), 0);
    assertEquals(
        deleter(settings(0, 0)).run(opContext, none, ByQueryChange.DELETE, () -> {}),
        new ThrottledDeleteByQuery.Outcome(0, 0, 0));
    verify(client, never()).submitDeleteByQueryTask(any(), any(), any());
    verify(client, never()).count(any(), any(), any());
  }

  @Test
  public void testCountsWithTheTargetsQuery() throws IOException {
    counts(12);

    assertEquals(deleter(settings(0, 0)).count(opContext, TARGET), 12);

    ArgumentCaptor<CountRequest> request = ArgumentCaptor.forClass(CountRequest.class);
    verify(client).count(any(), request.capture(), any());
    assertEquals(List.of(request.getValue().indices()), TARGET.indices());
    assertSame(request.getValue().query(), TARGET.query());
  }

  @Test
  public void testRejectsSettingsThatCouldNotFinish() {
    expectThrows(
        IllegalArgumentException.class,
        () -> new ThrottledDeleteByQuery.Settings(0, 0, 1f, 1, 1, 0));
    expectThrows(
        IllegalArgumentException.class,
        () -> new ThrottledDeleteByQuery.Settings(1, 0, 1f, 1, 0, 0));
    expectThrows(
        IllegalArgumentException.class,
        () -> new ThrottledDeleteByQuery.Settings(1, 0, 1f, 1, 1, -1));
  }

  @Test
  public void testNoThrottleWhenRequestsPerSecondIsNotPositive() throws IOException {
    when(client.getTask(any(), any())).thenReturn(Optional.of(bulkTaskResponse(0, 0)));
    counts(0);

    new ThrottledDeleteByQuery(
            new ThrottledDeleteByQuery.Settings(10, 3, 0f, 100, 1000, 0), now::get, sleeps::add)
        .run(opContext, TARGET, ByQueryChange.DELETE, () -> {});

    ArgumentCaptor<DeleteByQueryRequest> request =
        ArgumentCaptor.forClass(DeleteByQueryRequest.class);
    verify(client).submitDeleteByQueryTask(any(), request.capture(), any());
    assertEquals(request.getValue().getRequestsPerSecond(), Float.POSITIVE_INFINITY);
    assertEquals(request.getValue().getSlices(), 3);
  }

  @Test
  public void testRunsAnUpdateTaskWithTheScriptAndTheSameSettings() throws IOException {
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(rawTaskResponse(false, "updated", 1)))
        .thenReturn(Optional.of(rawTaskResponse(true, "updated", 6)));
    counts(0);
    List<String> polls = new ArrayList<>();

    ThrottledDeleteByQuery.Outcome outcome =
        deleter(settings(2, 0)).run(opContext, TARGET, UPDATE, () -> polls.add("renew"));

    assertEquals(outcome, new ThrottledDeleteByQuery.Outcome(6, 0, 1));
    assertEquals(polls, List.of("renew"));
    ArgumentCaptor<UpdateByQueryRequest> request =
        ArgumentCaptor.forClass(UpdateByQueryRequest.class);
    verify(client).submitUpdateByQueryTask(any(), request.capture(), any());
    assertEquals(List.of(request.getValue().indices()), TARGET.indices());
    assertSame(request.getValue().getSearchRequest().source().query(), TARGET.query());
    assertSame(request.getValue().getScript(), CLEAR_VIA);
    assertEquals(request.getValue().getSlices(), AbstractBulkByScrollRequest.AUTO_SLICES);
    assertEquals(request.getValue().getRequestsPerSecond(), 50f);
    assertEquals(request.getValue().getBatchSize(), 500);
    assertFalse(request.getValue().isAbortOnVersionConflict());
    assertTrue(request.getValue().isRefresh());
    verify(client, never()).submitDeleteByQueryTask(any(), any(), any());
  }

  @Test
  public void testAnUpdateCountsWhatItUpdatedAndRetriesWhileDocumentsStillMatch()
      throws IOException {
    // The typed status counts both; an update reports its updated counter, not deleted.
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(bulkTaskResponse(4, 9)))
        .thenReturn(Optional.of(bulkTaskResponse(1, 9)));
    counts(1, 0);

    ThrottledDeleteByQuery.Outcome outcome =
        deleter(settings(1, 0)).run(opContext, TARGET, UPDATE, () -> {});

    assertEquals(outcome, new ThrottledDeleteByQuery.Outcome(5, 0, 2));
    verify(client, times(2)).submitUpdateByQueryTask(any(), any(), any());
  }

  @Test
  public void testCancelsAnUpdateTaskThatRunsPastTheTimeout() throws IOException {
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(rawTaskResponse(false, "updated", 1)));

    IllegalStateException e =
        expectThrows(
            IllegalStateException.class,
            () -> deleter(settings(0, 250)).run(opContext, TARGET, UPDATE, () -> {}));

    assertTrue(e.getMessage().contains(TASK));
    assertCancelled();
  }

  @Test
  public void testATaskThatCanNotBeReadIsCancelled() throws IOException {
    when(client.getTask(any(), any())).thenThrow(new IOException("connection reset"));

    IllegalStateException e =
        expectThrows(
            IllegalStateException.class,
            () -> deleter(settings(0, 0)).run(opContext, TARGET, UPDATE, () -> {}));

    assertTrue(e.getCause() instanceof IOException);
    assertCancelled();
  }

  @Test
  public void testAnInterruptedWaitCancelsTheTaskAndKeepsTheInterrupt() throws IOException {
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(rawTaskResponse(false, "updated", 1)));
    ThrottledDeleteByQuery interrupted =
        new ThrottledDeleteByQuery(
            settings(0, 0),
            now::get,
            millis -> {
              throw new InterruptedException();
            });

    try {
      expectThrows(
          IllegalStateException.class, () -> interrupted.run(opContext, TARGET, UPDATE, () -> {}));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    assertCancelled();
  }

  @Test
  public void testFailsWhenATaskCanNotStartOrHasNoId() throws IOException {
    when(client.submitUpdateByQueryTask(any(), any(), any()))
        .thenThrow(new IOException("rejected"))
        .thenReturn("");

    IllegalStateException notStarted =
        expectThrows(
            IllegalStateException.class,
            () -> deleter(settings(0, 0)).run(opContext, TARGET, UPDATE, () -> {}));
    expectThrows(
        IllegalStateException.class,
        () -> deleter(settings(0, 0)).run(opContext, TARGET, UPDATE, () -> {}));

    assertTrue(notStarted.getCause() instanceof IOException);
    verify(client, never()).getTask(any(), any());
    verify(client, never()).performLowLevelRequest(any(), any());
  }

  private void assertCancelled() throws IOException {
    ArgumentCaptor<Request> cancel = ArgumentCaptor.forClass(Request.class);
    verify(client).performLowLevelRequest(any(), cancel.capture());
    assertEquals(cancel.getValue().getMethod(), "POST");
    assertEquals(cancel.getValue().getEndpoint(), "/_tasks/" + TASK + "/_cancel");
  }

  @Test
  public void testLooksSoonAtANewTaskThenBacksOffToThePollInterval() throws IOException {
    when(client.getTask(any(), any()))
        .thenReturn(Optional.of(rawTaskResponse(false, "deleted", 0)))
        .thenReturn(Optional.of(rawTaskResponse(false, "deleted", 0)))
        .thenReturn(Optional.of(rawTaskResponse(false, "deleted", 0)))
        .thenReturn(Optional.of(rawTaskResponse(false, "deleted", 0)))
        .thenReturn(Optional.of(rawTaskResponse(false, "deleted", 0)))
        .thenReturn(Optional.of(rawTaskResponse(true, "deleted", 4)));
    counts(0);

    new ThrottledDeleteByQuery(
            new ThrottledDeleteByQuery.Settings(
                500, AbstractBulkByScrollRequest.AUTO_SLICES, 50f, 1000, 1_000_000, 0),
            now::get,
            millis -> {
              sleeps.add(millis);
              now.addAndGet(millis);
            })
        .run(opContext, TARGET, ByQueryChange.DELETE, () -> {});

    assertEquals(sleeps, List.of(100L, 200L, 400L, 800L, 1000L));
  }

  /** Each poll's sleep moves the clock, so a timeout is reached after a few polls. */
  private ThrottledDeleteByQuery deleter(ThrottledDeleteByQuery.Settings settings) {
    return new ThrottledDeleteByQuery(
        settings,
        now::get,
        millis -> {
          sleeps.add(millis);
          now.addAndGet(millis);
        });
  }

  /**
   * @param timeoutMs 0 for a timeout no test reaches
   */
  private static ThrottledDeleteByQuery.Settings settings(int retries, long timeoutMs) {
    return new ThrottledDeleteByQuery.Settings(
        500,
        AbstractBulkByScrollRequest.AUTO_SLICES,
        50f,
        100,
        timeoutMs > 0 ? timeoutMs : 1_000_000,
        retries);
  }

  private void counts(long first, long... rest) throws IOException {
    CountResponse firstResponse = countResponse(first);
    CountResponse[] others = new CountResponse[rest.length];
    for (int i = 0; i < rest.length; i++) {
      others[i] = countResponse(rest[i]);
    }
    when(client.count(any(), any(CountRequest.class), any(RequestOptions.class)))
        .thenReturn(firstResponse, others);
  }

  private static CountResponse countResponse(long count) {
    CountResponse response = mock(CountResponse.class);
    when(response.getCount()).thenReturn(count);
    return response;
  }

  /**
   * As the OpenSearch REST client parses it: the status is kept as raw fields.
   *
   * @param counter the counter the task reports, {@code deleted} or {@code updated}
   */
  private static GetTaskResponse rawTaskResponse(boolean completed, String counter, long value)
      throws IOException {
    String json =
        "{\"completed\":"
            + completed
            + ",\"task\":{\"node\":\"node-1\",\"id\":42,\"type\":\"transport\","
            + "\"action\":\"indices:data/write/delete/byquery\","
            + "\"status\":{\"total\":10,\""
            + counter
            + "\":"
            + value
            + ",\"batches\":1,\"version_conflicts\":2,\"noops\":0},"
            + "\"start_time_in_millis\":1,\"running_time_in_nanos\":1,"
            + "\"cancellable\":true,\"cancelled\":false,\"headers\":{}}}";
    try (XContentParser parser =
        JsonXContent.jsonXContent.createParser(
            NamedXContentRegistry.EMPTY, DeprecationHandler.THROW_UNSUPPORTED_OPERATION, json)) {
      return GetTaskResponse.fromXContent(parser);
    }
  }

  /** A finished task whose status is a typed bulk-by-scroll status. */
  private static GetTaskResponse bulkTaskResponse(long updated, long deleted) {
    BulkByScrollTask.Status status =
        new BulkByScrollTask.Status(
            null,
            updated + deleted,
            updated,
            0,
            deleted,
            1,
            0,
            0,
            0,
            0,
            TimeValue.ZERO,
            -1f,
            null,
            TimeValue.ZERO);
    TaskInfo info =
        new TaskInfo(
            new TaskId("node-1", 42),
            "transport",
            "indices:data/write/delete/byquery",
            null,
            status,
            1,
            1,
            true,
            false,
            TaskId.EMPTY_TASK_ID,
            Map.of(),
            null);
    return new GetTaskResponse(true, info);
  }
}
