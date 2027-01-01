package com.linkedin.datahub.upgrade.config;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.retired.RetiredAspectStoreHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredNeo4jGraphHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredSearchStoreHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredStoreSkippedHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstone;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneRun;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.search.elasticsearch.retired.ByQueryChange;
import com.linkedin.metadata.search.elasticsearch.retired.DeleteByQueryTarget;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClusterAccess;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.mockito.ArgumentCaptor;
import org.opensearch.client.indices.GetIndexRequest;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class DeleteRetiredEntitiesSearchConfigTest {

  private final DeleteRetiredEntitiesSearchConfig config = new DeleteRetiredEntitiesSearchConfig();
  private final RolloutFinishedCheck rollout = mock(RolloutFinishedCheck.class);

  @Test
  public void testOutOfRangeDeleteSettingsDoNotStopTheJob() {
    ThrottledDeleteByQuery deleter = config.retiredEntitiesDeleteByQuery(0, -1f);

    assertNotNull(deleter);
  }

  @Test
  public void testGraphEdgesInAnotherStoreAreLeftWithAReason() {
    RetiredTombstoneHandler handler =
        config.retiredGraphEdgesHandler(
            mock(ThrottledDeleteByQuery.class), rollout, graphService(null), "dgraph");
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            "run-1",
            RetiredTombstone.ofEntityType("constraint", false),
            false,
            Map.of(),
            () -> true);

    handler.handle(run);

    assertEquals(handler.id(), "deleteGraphEdges");
    assertEquals(run.getReport().keySet(), Set.of("graphEdges.skipReason"));
    assertTrue(run.getReport().get("graphEdges.skipReason").contains("dgraph"));
  }

  @Test
  public void testViaOnNeo4jEdgesIsLeftWithAReason() {
    RetiredTombstoneHandler handler =
        config.retiredGraphViaHandler(mock(ThrottledDeleteByQuery.class), rollout, "neo4j");
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            "run-1",
            RetiredTombstone.ofEntityType("constraint", false),
            false,
            Map.of(),
            () -> true);

    handler.handle(run);

    assertEquals(handler.id(), "clearGraphVia");
    assertEquals(run.getReport().keySet(), Set.of("graphVia.skipReason"));
    assertTrue(run.getReport().get("graphVia.skipReason").contains("neo4j"));
  }

  @Test
  public void testViaOnEdgesInTheSearchIndexIsCleared() {
    RetiredTombstoneHandler handler =
        config.retiredGraphViaHandler(mock(ThrottledDeleteByQuery.class), rollout, "elasticsearch");

    assertEquals(handler.id(), "clearGraphVia");
    assertTrue(handler instanceof RetiredSearchStoreHandler);
  }

  @Test
  public void testGraphEdgesInTheSearchIndexAreDeleted() {
    assertTrue(
        config.retiredGraphEdgesHandler(
                mock(ThrottledDeleteByQuery.class), rollout, graphService(null), "Elasticsearch")
            instanceof RetiredSearchStoreHandler);
  }

  @Test
  public void testAnAspectsGraphEdgesInNeo4jAreLeftWithAReason() {
    RetiredTombstoneHandler handler =
        config.retiredAspectGraphEdgesHandler(mock(ThrottledDeleteByQuery.class), rollout, "neo4j");
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            "run-1",
            RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of("OldRel")),
            false,
            Map.of(),
            () -> true);

    handler.handle(run);

    assertEquals(handler.id(), "deleteAspectGraphEdges");
    assertEquals(run.getReport().keySet(), Set.of("graphEdges.skipReason"));
    assertTrue(run.getReport().get("graphEdges.skipReason").contains("neo4j"));
  }

  @Test
  public void testTheAspectHandlersTargetOnlyTheAspectsOwnNames() throws IOException {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    when(client.getIndex(any(), any(GetIndexRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String pattern = invocation.getArgument(1, GetIndexRequest.class).indices()[0];
              GetIndexResponse response = mock(GetIndexResponse.class);
              when(response.getIndices())
                  .thenReturn(pattern.endsWith("*") ? new String[0] : new String[] {pattern});
              return response;
            });
    when(client.indexExists(any(), any(GetIndexRequest.class), any())).thenReturn(true);
    OperationContext opContext =
        TestOperationContexts.withFixedSearchClient(
            TestOperationContexts.systemContextNoSearchAuthorization(), client);
    ThrottledDeleteByQuery runner = mock(ThrottledDeleteByQuery.class);
    when(runner.run(eq(opContext), any(), any(), any()))
        .thenReturn(new ThrottledDeleteByQuery.Outcome(0, 0, 1));
    // The test registry's dataset declares "name" and "DownstreamOf" in other aspects.
    RetiredTombstone tombstone =
        RetiredTombstone.ofAspect(
            "dataset", "oldAspect", List.of("oldField", "name"), List.of("OldRel", "DownstreamOf"));

    for (RetiredTombstoneHandler handler :
        List.of(
            config.retiredAspectSearchFieldsHandler(runner, rollout),
            config.retiredAspectGraphEdgesHandler(runner, rollout, "elasticsearch"),
            config.retiredAspectSystemMetadataHandler(runner, rollout))) {
      handler.handle(
          new RetiredTombstoneRun(opContext, "run-1", tombstone, false, Map.of(), () -> true));
    }

    ArgumentCaptor<DeleteByQueryTarget> targets =
        ArgumentCaptor.forClass(DeleteByQueryTarget.class);
    ArgumentCaptor<ByQueryChange> changes = ArgumentCaptor.forClass(ByQueryChange.class);
    verify(runner, times(5)).run(eq(opContext), targets.capture(), changes.capture(), any());
    assertEquals(
        targets.getAllValues().stream().map(DeleteByQueryTarget::component).toList(),
        List.of(
            SearchComponent.SEARCH_V2,
            SearchComponent.SEMANTIC,
            SearchComponent.SEARCH_V3,
            SearchComponent.GRAPH,
            SearchComponent.SYSTEM_METADATA));
    Map<String, Object> v2Params =
        ((ByQueryChange.Update) changes.getAllValues().get(0)).script().getParams();
    assertEquals(v2Params.get("fields"), List.of("oldField"));
    String edges = targets.getAllValues().get(3).query().toString();
    assertTrue(edges.contains("OldRel"), edges);
    assertFalse(edges.contains("DownstreamOf"), edges);
    assertEquals(changes.getAllValues().get(3), ByQueryChange.DELETE);
    assertTrue(targets.getAllValues().get(4).query().toString().contains("oldAspect"));
  }

  @Test
  public void testTheAspectHandlersRemoveByQuery() {
    ThrottledDeleteByQuery deleter = mock(ThrottledDeleteByQuery.class);

    assertTrue(
        config.retiredAspectGraphEdgesHandler(deleter, rollout, "elasticsearch")
            instanceof RetiredAspectStoreHandler);
    assertEquals(
        config.retiredAspectSearchFieldsHandler(deleter, rollout).id(), "clearSearchFields");
    assertEquals(
        config.retiredAspectSystemMetadataHandler(deleter, rollout).id(),
        "deleteAspectSystemMetadata");
  }

  @Test
  public void testNeo4jNodesAndEdgesAreDeletedWithTheNeo4jService() {
    assertTrue(
        config.retiredGraphEdgesHandler(
                mock(ThrottledDeleteByQuery.class),
                rollout,
                graphService(mock(Neo4jGraphService.class)),
                "neo4j")
            instanceof RetiredNeo4jGraphHandler);
  }

  @Test
  public void testNeo4jWithoutTheNeo4jServiceIsLeftWithAReason() {
    RetiredTombstoneHandler handler =
        config.retiredGraphEdgesHandler(
            mock(ThrottledDeleteByQuery.class), rollout, graphService(null), "neo4j");

    assertTrue(handler instanceof RetiredStoreSkippedHandler);
  }

  @DataProvider(name = "deleteByQueryHandlers")
  public Object[][] deleteByQueryHandlers() {
    return new Object[][] {
      {"deleteSearchDocuments"}, {"deleteGraphEdges"}, {"clearGraphVia"}, {"deleteSystemMetadata"}
    };
  }

  /** Every handler that runs a delete- or update-by-query renews the lock while the task runs. */
  @Test(dataProvider = "deleteByQueryHandlers")
  public void testDeleteByQueryHandlersRenewTheLockBetweenPolls(String handlerId)
      throws IOException {
    ThrottledDeleteByQuery deleter = mock(ThrottledDeleteByQuery.class);
    when(deleter.run(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              invocation.<Runnable>getArgument(3).run();
              invocation.<Runnable>getArgument(3).run();
              return new ThrottledDeleteByQuery.Outcome(0, 0, 1);
            });
    RetiredTombstoneHandler handler =
        Stream.of(
                config.retiredSearchDocumentsHandler(deleter, rollout),
                config.retiredGraphEdgesHandler(
                    deleter, rollout, graphService(null), "elasticsearch"),
                config.retiredGraphViaHandler(deleter, rollout, "elasticsearch"),
                config.retiredSystemMetadataHandler(deleter, rollout))
            .filter(candidate -> candidate.id().equals(handlerId))
            .findFirst()
            .orElseThrow();
    AtomicInteger renewals = new AtomicInteger();
    RetiredTombstoneRun run =
        new RetiredTombstoneRun(
            withSearchClient(TestOperationContexts.systemContextNoSearchAuthorization()),
            "run-1",
            RetiredTombstone.ofEntityType("constraint", false),
            false,
            Map.of(),
            () -> {
              renewals.incrementAndGet();
              return true;
            });

    handler.handle(run);

    assertEquals(renewals.get(), 2);
  }

  /** The handlers look up which indices exist; a mocked client says none do. */
  private static OperationContext withSearchClient(OperationContext base) throws IOException {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    GetIndexResponse noIndices = mock(GetIndexResponse.class);
    when(noIndices.getIndices()).thenReturn(new String[0]);
    when(client.getIndex(any(), any(GetIndexRequest.class), any())).thenReturn(noIndices);
    SearchContext searchContext = spy(base.getSearchContext());
    doReturn(SearchClusterAccess.fixed(client)).when(searchContext).requireSearchClusterAccess();
    OperationContext opContext = spy(base);
    doReturn(searchContext).when(opContext).getSearchContext();
    return opContext;
  }

  private static ObjectProvider<GraphService> graphService(@Nullable GraphService graphService) {
    StaticListableBeanFactory beans = new StaticListableBeanFactory();
    if (graphService != null) {
      beans.addBean("graphService", graphService);
    }
    return beans.getBeanProvider(GraphService.class);
  }
}
