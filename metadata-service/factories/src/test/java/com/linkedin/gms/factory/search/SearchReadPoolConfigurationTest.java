package com.linkedin.gms.factory.search;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;

import com.linkedin.metadata.config.MaeConsumerConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchClusterSettings;
import com.linkedin.metadata.config.search.SearchReadPoolConfiguration;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim.ShimConfiguration;
import java.util.Map;
import org.testng.annotations.Test;

/** Unit tests for {@code elasticsearch.readPool} resolution and validation. */
public class SearchReadPoolConfigurationTest {

  @Test
  public void disabledReadPoolReturnsNull() {
    ElasticSearchConfiguration esConfig = baseConfig();
    esConfig.setReadPool(SearchReadPoolConfiguration.builder().enabled(false).build());
    assertNull(
        SearchClientShimFactory.resolveReadPoolSettings(esConfig, esConfig.getPrimaryCluster()));

    esConfig.setReadPool(null);
    assertNull(
        SearchClientShimFactory.resolveReadPoolSettings(esConfig, esConfig.getPrimaryCluster()));
  }

  @Test
  public void defaultSizesGiveFourReadAndTwoWriteConnections() {
    ElasticSearchConfiguration esConfig = baseConfig();
    esConfig.setThreadCount(2);
    esConfig.setReadPool(SearchReadPoolConfiguration.builder().enabled(true).build());

    ShimConfiguration.ReadPoolSettings read =
        SearchClientShimFactory.resolveReadPoolSettings(esConfig, esConfig.getPrimaryCluster());
    assertNotNull(read);
    assertEquals(read.threadCount(), 2);
    assertEquals(read.maxConnections(), 4);
    assertEquals(read.connectionRequestTimeout(), 5000);
    assertEquals(read.socketTimeout(), 30000);
    assertEquals(ShimConfiguration.maxConnectionsPerRoute(esConfig.getThreadCount()), 2);
  }

  @Test
  public void inheritsClusterThreadCountAndScalesMaxConnections() {
    ElasticSearchConfiguration esConfig = baseConfig();
    esConfig.setThreadCount(2);
    SearchClusterSettings secondary =
        SearchClusterSettings.builder().uri("http://secondary:9200").threadCount(6).build();
    esConfig.setReadPool(SearchReadPoolConfiguration.builder().enabled(true).build());

    ShimConfiguration.ReadPoolSettings read =
        SearchClientShimFactory.resolveReadPoolSettings(esConfig, secondary);
    assertNotNull(read);
    assertEquals(read.threadCount(), 6);
    assertEquals(read.maxConnections(), 12);
  }

  @Test
  public void explicitOverridesWin() {
    ElasticSearchConfiguration esConfig = baseConfig();
    esConfig.setReadPool(
        SearchReadPoolConfiguration.builder()
            .enabled(true)
            .threadCount(4)
            .maxConnections(24)
            .connectionRequestTimeout(2500)
            .socketTimeout(15000)
            .build());

    ShimConfiguration.ReadPoolSettings read =
        SearchClientShimFactory.resolveReadPoolSettings(esConfig, esConfig.getPrimaryCluster());
    assertNotNull(read);
    assertEquals(read.threadCount(), 4);
    assertEquals(read.maxConnections(), 24);
    assertEquals(read.connectionRequestTimeout(), 2500);
    assertEquals(read.socketTimeout(), 15000);
  }

  @Test
  public void maeTimeoutsApplyToWritePoolOnlyNotReadPool() {
    ElasticSearchConfiguration esConfig = baseConfig();
    esConfig.setConnectionRequestTimeout(5000);
    esConfig.setSocketTimeout(30000);
    esConfig.setReadPool(SearchReadPoolConfiguration.builder().enabled(true).build());

    MaeConsumerConfiguration mae = new MaeConsumerConfiguration();
    mae.setEnabled(true);
    MaeConsumerConfiguration.Elasticsearch maeEs = new MaeConsumerConfiguration.Elasticsearch();
    maeEs.setSocketTimeoutMs(120000);
    maeEs.setConnectionRequestTimeoutMs(10000);
    mae.setElasticsearch(maeEs);

    int writeSocketMs =
        SearchClientShimFactory.mergeRestClientSocketTimeoutMs(esConfig.getSocketTimeout(), mae);
    int writeConnMs =
        SearchClientShimFactory.mergeRestClientConnectionRequestTimeoutMs(
            esConfig.getConnectionRequestTimeout(), mae);
    ShimConfiguration.ReadPoolSettings read =
        SearchClientShimFactory.resolveReadPoolSettings(esConfig, esConfig.getPrimaryCluster());

    assertEquals(writeSocketMs, 120000);
    assertEquals(writeConnMs, 10000);
    assertNotNull(read);
    assertEquals(read.socketTimeout(), 30000);
    assertEquals(read.connectionRequestTimeout(), 5000);
  }

  @Test
  public void normalizeClustersRejectsInvalidReadPoolValues() {
    ElasticSearchConfiguration badThreads = baseConfig();
    badThreads.setReadPool(
        SearchReadPoolConfiguration.builder().enabled(true).threadCount(0).build());
    assertThrows(IllegalArgumentException.class, badThreads::normalizeClusters);

    ElasticSearchConfiguration badMaxConn = baseConfig();
    badMaxConn.setReadPool(
        SearchReadPoolConfiguration.builder().enabled(true).maxConnections(-1).build());
    assertThrows(IllegalArgumentException.class, badMaxConn::normalizeClusters);

    ElasticSearchConfiguration badConnTimeout = baseConfig();
    badConnTimeout.setReadPool(
        SearchReadPoolConfiguration.builder().enabled(true).connectionRequestTimeout(-1).build());
    assertThrows(IllegalArgumentException.class, badConnTimeout::normalizeClusters);

    ElasticSearchConfiguration badSocketTimeout = baseConfig();
    badSocketTimeout.setReadPool(
        SearchReadPoolConfiguration.builder().enabled(true).socketTimeout(-5).build());
    assertThrows(IllegalArgumentException.class, badSocketTimeout::normalizeClusters);
  }

  @Test
  public void zeroTimeoutsAllowedWhenInheritedOrExplicit() {
    ElasticSearchConfiguration inheritedZero = baseConfig();
    inheritedZero.setConnectionRequestTimeout(0);
    inheritedZero.setSocketTimeout(0);
    inheritedZero.setReadPool(SearchReadPoolConfiguration.builder().enabled(true).build());

    ShimConfiguration.ReadPoolSettings read =
        SearchClientShimFactory.resolveReadPoolSettings(
            inheritedZero, inheritedZero.getPrimaryCluster());
    assertNotNull(read);
    assertEquals(read.connectionRequestTimeout(), 0);
    assertEquals(read.socketTimeout(), 0);

    ElasticSearchConfiguration explicitZero = baseConfig();
    explicitZero.setReadPool(
        SearchReadPoolConfiguration.builder()
            .enabled(true)
            .connectionRequestTimeout(0)
            .socketTimeout(0)
            .build());
    explicitZero.normalizeClusters();
    ShimConfiguration.ReadPoolSettings readExplicit =
        SearchClientShimFactory.resolveReadPoolSettings(
            explicitZero, explicitZero.getPrimaryCluster());
    assertNotNull(readExplicit);
    assertEquals(readExplicit.connectionRequestTimeout(), 0);
    assertEquals(readExplicit.socketTimeout(), 0);
  }

  private static ElasticSearchConfiguration baseConfig() {
    return ElasticSearchConfiguration.builder()
        .threadCount(2)
        .connectionRequestTimeout(5000)
        .socketTimeout(30000)
        .clusters(
            Map.of(
                ElasticSearchConfiguration.PRIMARY_CLUSTER,
                SearchClusterSettings.builder().uri("http://localhost:9200").build()))
        .build();
  }
}
