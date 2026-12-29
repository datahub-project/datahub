package com.linkedin.datahub.upgrade.system.elasticsearch.migration;

import static org.testng.Assert.assertEquals;

import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.metadata.config.search.CopySettings;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.config.search.SearchClusterIndexSettings;
import com.linkedin.metadata.config.search.SearchClusterSettings;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.ToIntFunction;
import org.testng.annotations.Test;

public class CopierFactoryTest {

  @Test
  public void testBatchSizesResolveAgainstSourceClusterPrefixOverlay() {
    Map<String, SearchClusterSettings> clusters = new LinkedHashMap<>();
    clusters.put(
        "primary",
        SearchClusterSettings.builder()
            .uri("http://primary:9200")
            .index(SearchClusterIndexSettings.builder().prefix("tenant_a").build())
            .build());
    ElasticSearchConfiguration config =
        ElasticSearchConfiguration.builder()
            .clusters(clusters)
            .index(
                IndexConfiguration.builder()
                    .prefix("shared")
                    .batchSizeOverrides("{\"dataset_v2\": 75}")
                    .build())
            .entityIndex(
                EntityIndexConfiguration.builder()
                    .v2(EntityIndexVersionConfiguration.builder().enabled(true).build())
                    .build())
            .build();
    SearchClusterRegistry.ClusterConnection source =
        new SearchClusterRegistry.ClusterConnection("primary", config, null, null, null);
    CopySettings copy = CopySettings.builder().batchSize(1000).build();

    ToIntFunction<String> resolver = CopierFactory.batchSizesFor(source, copy);

    assertEquals(resolver.applyAsInt("tenant_a_datajob_datahubingestioncheckpointaspect_v1"), 10);
    assertEquals(resolver.applyAsInt("tenant_a_dataset_v2"), 75);
    assertEquals(resolver.applyAsInt("tenant_a_other_v1"), 1000);
  }
}
