package com.linkedin.metadata.shared;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.config.SystemMetadataServiceConfig;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

/** The global indices each Elasticsearch-indexed service reports to the upgrade jobs. */
public class ElasticSearchIndexedGlobalIndexNamesTest {

  // A deploy-wide prefix, with a per-cluster overlay for system metadata, so each service must
  // resolve its name through its own search component.
  private static final IndexConvention CONVENTION =
      new IndexConventionImpl(
          IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
          new ConfiguredIndexPrefixResolver("acme"),
          new EntityIndexConfiguration(),
          Map.of(SearchComponent.SYSTEM_METADATA, "meta"));

  private final OperationContext opContext = TestOperationContexts.systemContextNoValidate();

  @Test
  public void testGraphServiceOwnsItsPrefixedGraphIndex() {
    ElasticSearchGraphService graphService =
        new ElasticSearchGraphService(
            mock(LineageRegistry.class),
            mock(ESBulkProcessor.class),
            CONVENTION,
            mock(ESGraphWriteDAO.class),
            mock(ESGraphQueryDAO.class),
            mock(ESIndexBuilder.class),
            "MD5");

    assertEquals(graphService.getGlobalIndexNames(opContext), Set.of("acme_graph_service_v1"));
  }

  @Test
  public void testSystemMetadataServiceOwnsItsPrefixedSystemMetadataIndex() {
    ElasticSearchSystemMetadataService systemMetadataService =
        new ElasticSearchSystemMetadataService(
            mock(ESBulkProcessor.class),
            CONVENTION,
            mock(ESSystemMetadataDAO.class),
            mock(ESIndexBuilder.class),
            "MD5",
            mock(SystemMetadataServiceConfig.class));

    assertEquals(
        systemMetadataService.getGlobalIndexNames(opContext),
        Set.of("meta_system_metadata_service_v1"));
  }

  @Test
  public void testAServiceWithoutGlobalIndicesOwnsNone() {
    // Per-entity and per-aspect services (entity search, timeseries) keep the default.
    ElasticSearchIndexed perEntityService =
        new ElasticSearchIndexed() {
          @Override
          public List<ReindexConfig> buildReindexConfigs(
              @Nonnull OperationContext opContext,
              Collection<Pair<Urn, StructuredPropertyDefinition>> properties) {
            return List.of();
          }

          @Override
          public ESIndexBuilder getIndexBuilder() {
            return mock(ESIndexBuilder.class);
          }

          @Override
          public void reindexAll(
              @Nonnull OperationContext opContext,
              Collection<Pair<Urn, StructuredPropertyDefinition>> properties) {}
        };

    assertTrue(perEntityService.getGlobalIndexNames(opContext).isEmpty());
  }
}
