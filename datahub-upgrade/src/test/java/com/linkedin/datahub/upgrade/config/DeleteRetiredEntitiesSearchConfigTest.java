package com.linkedin.datahub.upgrade.config;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.retired.RetiredNeo4jGraphHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredSearchStoreHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredStoreSkippedHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstone;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneRun;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import com.linkedin.metadata.search.elasticsearch.retired.ThrottledDeleteByQuery;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClusterAccess;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import javax.annotation.Nullable;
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
            RetiredTombstone.ofEntityType("constraint"),
            false,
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
            RetiredTombstone.ofEntityType("constraint"),
            false,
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
  public void testDeleteByQueryHandlersRenewTheLockBetweenPolls(String handlerId) {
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
            RetiredTombstone.ofEntityType("constraint"),
            false,
            () -> {
              renewals.incrementAndGet();
              return true;
            });

    handler.handle(run);

    assertEquals(renewals.get(), 2);
  }

  /** The handlers look up which indices exist; a mocked client says none do. */
  private static OperationContext withSearchClient(OperationContext base) {
    SearchContext searchContext = spy(base.getSearchContext());
    doReturn(SearchClusterAccess.fixed(mock(SearchClientShim.class)))
        .when(searchContext)
        .requireSearchClusterAccess();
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
