package com.linkedin.datahub.upgrade.config;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.config.search.BulkDeleteConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import io.datahubproject.metadata.context.OperationContext;
import org.testng.annotations.Test;

public class NonBlockingConfigsRemoveQueryEdgesTest {

  @Test
  public void testRunsWhenTheGraphIsOnElasticsearch() {
    NonBlockingSystemUpgrade upgrade = removeQueryEdges(mock(ElasticSearchGraphService.class));

    assertEquals(upgrade.steps().size(), 1);
  }

  @Test
  public void testDisabledWhenTheGraphIsNotOnElasticsearch() {
    // e.g. Neo4j: the edges are not in the Elasticsearch graph index, so there is nothing to delete
    NonBlockingSystemUpgrade upgrade = removeQueryEdges(mock(GraphService.class));

    assertTrue(upgrade.steps().isEmpty());
  }

  @Test
  public void testTheConfigFlagDisablesItWhateverBacksTheGraph() {
    assertTrue(removeQueryEdges(mock(ElasticSearchGraphService.class), false).steps().isEmpty());
    assertTrue(removeQueryEdges(mock(GraphService.class), false).steps().isEmpty());
  }

  private static NonBlockingSystemUpgrade removeQueryEdges(GraphService graphService) {
    return removeQueryEdges(graphService, true);
  }

  private static NonBlockingSystemUpgrade removeQueryEdges(
      GraphService graphService, boolean enabled) {
    ConfigurationProvider configurationProvider = mock(ConfigurationProvider.class);
    ElasticSearchConfiguration elasticSearch = new ElasticSearchConfiguration();
    elasticSearch.setBulkDelete(BulkDeleteConfiguration.builder().build());
    when(configurationProvider.getElasticSearch()).thenReturn(elasticSearch);

    return new NonBlockingConfigs()
        .removeQueryEdges(
            mock(OperationContext.class),
            configurationProvider,
            mock(EntityService.class),
            mock(ESWriteDAO.class),
            graphService,
            enabled,
            1);
  }
}
