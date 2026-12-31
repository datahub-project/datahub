package com.linkedin.gms.factory.search;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.config.search.SearchClusterIndexSettings;
import com.linkedin.metadata.config.search.SearchClusterSettings;
import com.linkedin.metadata.config.search.SearchConfiguration;
import java.util.Map;
import org.testng.annotations.Test;

/** Covers the configuration the search and browse DAOs read Search V3 with. */
public class ElasticSearchServiceFactorySearchV3ReadTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  public void testReadsWithTheV3BlockOfTheClusterServingV3() {
    ElasticSearchConfiguration shared = sharedWithSecondaryAnalyzer("os3_analyzer.yaml");
    ElasticSearchConfiguration secondary =
        SearchClusterRegistryFactory.effectiveConfig(MAPPER, shared, "secondary");

    ElasticSearchConfiguration read =
        ElasticSearchServiceFactory.searchV3ReadConfiguration(shared, secondary);

    assertEquals(read.getEntityIndex().getV3().getAnalyzerConfig(), "os3_analyzer.yaml");
    assertSame(read.getEntityIndex().getV3(), secondary.getEntityIndex().getV3());
    assertSame(read.getEntityIndex().getV2(), shared.getEntityIndex().getV2());
    assertSame(read.getSearch(), shared.getSearch());
    assertSame(read.getIndex(), shared.getIndex());
    assertEquals(shared.getEntityIndex().getV3().getAnalyzerConfig(), "shared_analyzer.yaml");
  }

  @Test
  public void testClusterWithoutItsOwnFilesReadsWithTheSharedConfiguration() {
    ElasticSearchConfiguration shared = sharedWithSecondaryAnalyzer("os3_analyzer.yaml");
    ElasticSearchConfiguration primary =
        SearchClusterRegistryFactory.effectiveConfig(MAPPER, shared, "primary");

    assertSame(ElasticSearchServiceFactory.searchV3ReadConfiguration(shared, primary), shared);
  }

  private static ElasticSearchConfiguration sharedWithSecondaryAnalyzer(String analyzerConfig) {
    EntityIndexConfiguration entityIndex =
        EntityIndexConfiguration.builder()
            .v2(EntityIndexVersionConfiguration.builder().enabled(true).build())
            .v3(
                EntityIndexVersionConfiguration.builder()
                    .enabled(true)
                    .analyzerConfig("shared_analyzer.yaml")
                    .build())
            .build();
    return ElasticSearchConfiguration.builder()
        .clusters(
            Map.of(
                "primary",
                SearchClusterSettings.builder().uri("http://search:9200").build(),
                "secondary",
                SearchClusterSettings.builder()
                    .uri("http://search2:9200")
                    .index(
                        SearchClusterIndexSettings.builder().analyzerConfig(analyzerConfig).build())
                    .build()))
        .index(IndexConfiguration.builder().prefix("prod").build())
        .search(new SearchConfiguration())
        .entityIndex(entityIndex)
        .build();
  }
}
