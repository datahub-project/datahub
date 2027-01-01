package com.linkedin.gms.factory.search;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertSame;

import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchConfiguration;
import org.testng.annotations.Test;

/** The search configuration is validated when the factory builds the ElasticSearch config. */
public class ElasticSearchServiceFactoryValidateTest {

  @Test
  public void testValidatesTheSearchConfiguration() {
    SearchConfiguration search = spy(new SearchConfiguration());
    search.setMaxTermBucketSize(60);
    search.setDefaultMaxAggValues(100);
    ElasticSearchConfiguration elasticSearch =
        ElasticSearchConfiguration.builder().search(search).build();
    ConfigurationProvider configurationProvider = mock(ConfigurationProvider.class);
    when(configurationProvider.getElasticSearch()).thenReturn(elasticSearch);

    ElasticSearchConfiguration built =
        new ElasticSearchServiceFactory()
            .elasticSearchConfiguration(configurationProvider, mock(SearchV3ReadHold.class));

    assertSame(built, elasticSearch);
    verify(search, times(1)).validate();
  }

  @Test
  public void testToleratesAMissingSearchConfiguration() {
    ElasticSearchConfiguration elasticSearch = ElasticSearchConfiguration.builder().build();
    ConfigurationProvider configurationProvider = mock(ConfigurationProvider.class);
    when(configurationProvider.getElasticSearch()).thenReturn(elasticSearch);

    assertSame(
        new ElasticSearchServiceFactory()
            .elasticSearchConfiguration(configurationProvider, mock(SearchV3ReadHold.class)),
        elasticSearch);
  }
}
