package com.linkedin.metadata.search.elasticsearch.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.utils.elasticsearch.ConfiguredIndexPrefixResolver;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.GetIndexResponse;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.search.SearchTestUtils;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.opensearch.client.indices.GetIndexRequest;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredAspectSearchTargetsTest {

  private SearchClientShim<?> client;
  private OperationContext opContext;

  @BeforeMethod
  public void setup() throws IOException {
    client = mock(SearchClientShim.class);
    IndexConventionImpl convention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver("acme"),
            SearchTestUtils.V2_V3_ENABLED_ENTITY_INDEX_CONFIGURATION);
    opContext =
        TestOperationContexts.withFixedSearchClient(
            TestOperationContexts.systemContextNoSearchAuthorization(
                TestOperationContexts.defaultEntityRegistry(),
                SearchContext.EMPTY.toBuilder().indexConvention(convention).build()),
            client);
    // Every index exists under its own name and has no copies.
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
  }

  @Test
  public void testClearsV2AndSemanticFieldsAndTheV3Aspect() {
    List<ByQueryJob> jobs =
        RetiredAspectSearchTargets.searchFields(opContext, "dataset", "oldAspect", List.of("f"));

    assertEquals(
        jobs.stream().map(job -> job.target().component()).toList(),
        List.of(SearchComponent.SEARCH_V2, SearchComponent.SEMANTIC, SearchComponent.SEARCH_V3));
    assertEquals(jobs.get(0).target().indices(), List.of("acme_datasetindex_v2"));
    assertEquals(jobs.get(1).target().indices(), List.of("acme_datasetindex_v2_semantic"));
    assertEquals(
        params(jobs.get(0).change()),
        Map.of(RetiredAspectSearchTargets.FIELDS_PARAM, List.of("f")));
    assertEquals(
        params(jobs.get(2).change()),
        Map.of(
            RetiredAspectSearchTargets.ASPECT_PARAM,
            "oldAspect",
            RetiredAspectSearchTargets.FIELDS_PARAM,
            List.of("f")));
  }

  @Test
  public void testWithEveryFieldSharedOnlyTheV3AspectIsCleared() {
    List<ByQueryJob> jobs =
        RetiredAspectSearchTargets.searchFields(opContext, "dataset", "oldAspect", List.of());

    assertEquals(jobs.size(), 1);
    assertEquals(jobs.get(0).target().component(), SearchComponent.SEARCH_V3);
    assertTrue(jobs.get(0).target().query().toString().contains("_aspects.oldAspect"));
  }

  @Test
  public void testAnUnregisteredTypeSearchesTheIndexKeyedByTheType() {
    ByQueryJob v3 =
        RetiredAspectSearchTargets.searchFields(opContext, "retiredType", "oldAspect", List.of())
            .get(0);

    assertEquals(
        Set.copyOf(v3.target().indices()),
        Set.of(
            opContext
                .getSearchContext()
                .getIndexConvention()
                .getEntityIndexNameV3(opContext, "retiredType")));
  }

  @Test
  public void testAnAspectWithNoRelationshipsHasNoEdgesToDelete() {
    assertTrue(
        RetiredAspectSearchTargets.graphEdges(opContext, "dataset", "oldAspect", List.of())
            .indices()
            .isEmpty());
    assertEquals(
        RetiredAspectSearchTargets.graphEdges(opContext, "dataset", "oldAspect", List.of("OldRel"))
            .indices()
            .size(),
        1);
    // inputFields also writes column edges under a relationship it doesn't declare.
    assertEquals(
        RetiredAspectSearchTargets.graphEdges(opContext, "chart", "inputFields", List.of())
            .indices()
            .size(),
        1);
  }

  @Test
  public void testGraphAndSystemMetadataTargetsCoverTheIndexCopies() throws IOException {
    String graph = "acme_graph_service_v1";
    String systemMetadata = "acme_system_metadata_service_v1";
    // After a reindex the name is an alias of a backing index, and a swap-back copy is kept. Other
    // names the wildcard matches aren't copies.
    Map<String, String[]> expansions =
        Map.of(
            graph,
            new String[] {graph + "_1712345678900"},
            graph + "*",
            new String[] {graph + "_1712345678900", graph + "_1712345678901", graph + "_old"},
            systemMetadata,
            new String[] {systemMetadata},
            systemMetadata + "*",
            new String[] {systemMetadata, systemMetadata + "_1712345678901"});
    when(client.getIndex(any(), any(GetIndexRequest.class), any()))
        .thenAnswer(
            invocation -> {
              String pattern = invocation.getArgument(1, GetIndexRequest.class).indices()[0];
              GetIndexResponse response = mock(GetIndexResponse.class);
              when(response.getIndices())
                  .thenReturn(expansions.getOrDefault(pattern, new String[0]));
              return response;
            });

    assertEquals(
        RetiredAspectSearchTargets.graphEdges(opContext, "dataset", "oldAspect", List.of("OldRel"))
            .indices(),
        List.of(graph + "_1712345678900", graph + "_1712345678901"));
    assertEquals(
        RetiredAspectSearchTargets.systemMetadata(opContext, "dataset", "oldAspect").indices(),
        List.of(systemMetadata, systemMetadata + "_1712345678901"));
    assertEquals(
        RetiredEntityTypeSearchTargets.graphEdges(opContext, "dataset").indices(),
        List.of(graph + "_1712345678900", graph + "_1712345678901"));
    assertEquals(
        RetiredEntityTypeSearchTargets.systemMetadata(opContext, "dataset").indices(),
        List.of(systemMetadata, systemMetadata + "_1712345678901"));
  }

  private static Map<String, Object> params(ByQueryChange change) {
    return ((ByQueryChange.Update) change).script().getParams();
  }
}
