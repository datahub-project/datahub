package com.linkedin.datahub.upgrade.config;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.retired.RetiredNeo4jGraphHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredSearchStoreHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredStoreSkippedHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.neo4j.Neo4jGraphService;
import java.util.List;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Every graph backend gets exactly one graph handler, at its place between the search documents and
 * the system metadata, and the one for its store. The graph service is registered as a {@link
 * GraphService}, the type its factories declare.
 */
public class DeleteRetiredEntitiesGraphWiringTest {

  private static final String SETTINGS = DeleteRetiredEntitiesConfig.SETTINGS;

  @DataProvider(name = "backends")
  public Object[][] backends() {
    Supplier<GraphService> neo4j = () -> mock(Neo4jGraphService.class);
    Supplier<GraphService> other = () -> mock(GraphService.class);
    return new Object[][] {
      {"elasticsearch", null, RetiredSearchStoreHandler.class},
      {"neo4j", neo4j, RetiredNeo4jGraphHandler.class},
      {"Neo4j", neo4j, RetiredNeo4jGraphHandler.class},
      {"neo4j", other, RetiredStoreSkippedHandler.class},
      {"dgraph", other, RetiredStoreSkippedHandler.class},
    };
  }

  @Test(dataProvider = "backends")
  public void testOneGraphHandlerForTheBackend(
      String graphServiceType,
      @Nullable Supplier<GraphService> graphService,
      Class<?> expectedHandler) {
    ApplicationContextRunner runner =
        new ApplicationContextRunner()
            .withBean(
                ApplicationArguments.class,
                () -> new DefaultApplicationArguments("-u", "SystemUpdateNonBlocking"))
            .withBean(RolloutFinishedCheck.class, () -> mock(RolloutFinishedCheck.class))
            .withPropertyValues(
                "graphService.type=" + graphServiceType,
                SETTINGS + "searchDeleteBatchSize=1000",
                SETTINGS + "searchDeleteRequestsPerSecond=1000")
            .withUserConfiguration(DeleteRetiredEntitiesSearchConfig.class);
    if (graphService != null) {
      runner = runner.withBean("graphService", GraphService.class, graphService);
    }

    runner.run(
        context -> {
          List<RetiredTombstoneHandler> handlers =
              context.getBeanProvider(RetiredTombstoneHandler.class).orderedStream().toList();
          List<String> ids = handlers.stream().map(RetiredTombstoneHandler::id).toList();
          List<RetiredTombstoneHandler> graphHandlers =
              handlers.stream().filter(h -> h.id().equals("deleteGraphEdges")).toList();

          assertEquals(graphHandlers.size(), 1);
          assertEquals(graphHandlers.get(0).getClass(), expectedHandler);
          assertTrue(ids.indexOf("deleteSearchDocuments") < ids.indexOf("deleteGraphEdges"));
          assertTrue(ids.indexOf("deleteGraphEdges") < ids.indexOf("deleteSystemMetadata"));
        });
  }
}
