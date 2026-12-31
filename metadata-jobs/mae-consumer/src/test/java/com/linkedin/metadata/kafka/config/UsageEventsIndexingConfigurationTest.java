package com.linkedin.metadata.kafka.config;

import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.gms.factory.common.IndexConventionFactory;
import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.metadata.kafka.elasticsearch.ElasticsearchConnectorFactory;
import com.linkedin.metadata.kafka.usage.ElasticsearchDataHubUsageEventIndexer;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.testng.annotations.Test;

/** The Elasticsearch usage event indexer steps aside for another usage events implementation. */
public class UsageEventsIndexingConfigurationTest {

  private final ApplicationContextRunner contextRunner =
      new ApplicationContextRunner()
          .withBean(
              SearchClusterRegistry.class,
              () -> mock(SearchClusterRegistry.class, RETURNS_DEEP_STUBS))
          .withBean(
              IndexConventionFactory.INDEX_CONVENTION_BEAN,
              IndexConvention.class,
              () -> mock(IndexConvention.class))
          .withUserConfiguration(
              UsageEventsIndexingConfiguration.class, ElasticsearchConnectorFactory.class);

  @Test
  public void testElasticsearchIndexerRegistersWhenPropertyIsAbsent() {
    contextRunner.run(
        context -> {
          assertTrue(
              context.getBean("dataHubUsageEventIndexer")
                  instanceof ElasticsearchDataHubUsageEventIndexer);
          assertTrue(context.containsBean("elasticsearchConnector"));
        });
  }

  @Test
  public void testElasticsearchIndexerStepsAsideForAnotherValue() {
    contextRunner
        .withPropertyValues("platformAnalytics.usageEvents.impl=custom")
        .run(
            context -> {
              assertFalse(context.containsBean("dataHubUsageEventIndexer"));
              assertFalse(context.containsBean("elasticsearchConnector"));
            });
  }
}
