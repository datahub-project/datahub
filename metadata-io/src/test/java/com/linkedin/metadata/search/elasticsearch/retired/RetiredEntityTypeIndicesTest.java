package com.linkedin.metadata.search.elasticsearch.retired;

import static com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices.Family.ENTITY;
import static com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices.Family.SEMANTIC;
import static com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices.Family.TIMESERIES;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.search.elasticsearch.retired.RetiredEntityTypeIndices.OwnIndex;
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
import java.util.Optional;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.indices.delete.DeleteIndexRequest;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.core.rest.RestStatus;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredEntityTypeIndicesTest {

  private static final String ENTITY_ALIAS = "acme_fooindex_v2";
  private static final String SEMANTIC_ALIAS = "acme_fooindex_v2_semantic";
  private static final String TIMESERIES_HEAD = "acme_foo_";

  private SearchClientShim<?> client;
  private OperationContext opContext;

  @BeforeMethod
  public void setup() {
    client = mock(SearchClientShim.class);
    IndexConventionImpl convention =
        new IndexConventionImpl(
            IndexConventionImpl.IndexConventionConfig.builder().hashIdAlgo("MD5").build(),
            new ConfiguredIndexPrefixResolver("acme"),
            SearchTestUtils.DEFAULT_ENTITY_INDEX_CONFIGURATION);
    opContext =
        TestOperationContexts.withFixedSearchClient(
            TestOperationContexts.systemContextNoSearchAuthorization(
                TestOperationContexts.defaultEntityRegistry(),
                SearchContext.EMPTY.toBuilder().indexConvention(convention).build()),
            client);
  }

  @Test
  public void testAcceptsTheIndexAndItsBackingAndRollbackCopies() {
    assertTrue(RetiredEntityTypeIndices.isIndexOrCopy(ENTITY_ALIAS, ENTITY_ALIAS));
    assertTrue(
        RetiredEntityTypeIndices.isIndexOrCopy(ENTITY_ALIAS, ENTITY_ALIAS + "_1712345678901"));
    assertTrue(
        RetiredEntityTypeIndices.isIndexOrCopy(
            ENTITY_ALIAS, ENTITY_ALIAS + "_2_5_0rc1-cloud_1712345678901"));
    assertTrue(
        RetiredEntityTypeIndices.isIndexOrCopy(ENTITY_ALIAS, ENTITY_ALIAS + "_next_1712345678901"));
  }

  @Test
  public void testRejectsNamesThatOnlyStartLikeTheIndex() {
    // Another type whose name starts with this one.
    assertFalse(RetiredEntityTypeIndices.isIndexOrCopy(ENTITY_ALIAS, "acme_foobarindex_v2"));
    // The type's semantic index and its copies belong to another family.
    assertFalse(RetiredEntityTypeIndices.isIndexOrCopy(ENTITY_ALIAS, SEMANTIC_ALIAS));
    assertFalse(RetiredEntityTypeIndices.isIndexOrCopy(ENTITY_ALIAS, SEMANTIC_ALIAS + "_17123"));
    // A suffix that isn't a copy's.
    assertFalse(RetiredEntityTypeIndices.isIndexOrCopy(ENTITY_ALIAS, ENTITY_ALIAS + "_old"));
    // Another tenant whose prefix is this index's name.
    assertFalse(
        RetiredEntityTypeIndices.isIndexOrCopy(ENTITY_ALIAS, ENTITY_ALIAS + "_barindex_v2"));
  }

  @Test
  public void testClassifiesTheTypesIndicesAndNothingElse() {
    Map<String, Optional<RetiredEntityTypeIndices.Family>> expected =
        Map.ofEntries(
            Map.entry(ENTITY_ALIAS, Optional.of(ENTITY)),
            Map.entry(ENTITY_ALIAS + "_1712345678901", Optional.of(ENTITY)),
            Map.entry(SEMANTIC_ALIAS, Optional.of(SEMANTIC)),
            Map.entry(SEMANTIC_ALIAS + "_1712345678901", Optional.of(SEMANTIC)),
            Map.entry("acme_foo_foostatsaspect_v1", Optional.of(TIMESERIES)),
            Map.entry("acme_foo_foostatsaspect_v1_1712345678901", Optional.of(TIMESERIES)),
            Map.entry("acme_foo_usageaspectaspect_v1", Optional.of(TIMESERIES)),
            // Another type that starts like this one.
            Map.entry("acme_foobarindex_v2", Optional.empty()),
            Map.entry("acme_foobarindex_v2_semantic", Optional.empty()),
            Map.entry("acme_foobar_xaspect_v1", Optional.empty()),
            // Another tenant whose prefix starts like this one.
            Map.entry("acme_corp_fooindex_v2", Optional.empty()),
            Map.entry("acme_foo_dataset_datasetprofileaspect_v1", Optional.empty()),
            Map.entry("acme_foo_fooindex_v2", Optional.empty()),
            // Not an index of this naming at all.
            Map.entry("acme_foo_stats", Optional.empty()));

    expected.forEach(
        (name, family) ->
            assertEquals(
                RetiredEntityTypeIndices.classify(
                    name, ENTITY_ALIAS, SEMANTIC_ALIAS, TIMESERIES_HEAD),
                family,
                name));
  }

  @Test
  public void testFindsTheTypesIndicesUnderTheOperationsPrefix() throws IOException {
    indices(
        "acme_fooindex_v2*",
        "acme_fooindex_v2_1712345678901",
        "acme_fooindex_v2_semantic",
        "acme_fooindex_v2_99");
    indices("acme_fooindex_v2_semantic*", "acme_fooindex_v2_semantic");
    indices(
        "acme_foo_*aspect_v1*",
        "acme_foo_foostatsaspect_v1",
        "acme_foo_dataset_datasetprofileaspect_v1");

    RetiredEntityTypeIndices.Found found = new RetiredEntityTypeIndices().find(opContext, "foo");

    assertEquals(
        found.indices(),
        List.of(
            new OwnIndex(TIMESERIES, "acme_foo_foostatsaspect_v1"),
            new OwnIndex(ENTITY, "acme_fooindex_v2_1712345678901"),
            new OwnIndex(ENTITY, "acme_fooindex_v2_99"),
            new OwnIndex(SEMANTIC, "acme_fooindex_v2_semantic")));
    assertEquals(found.ignored(), List.of("acme_foo_dataset_datasetprofileaspect_v1"));
  }

  @Test
  public void testFindsAnAspectsTimeseriesIndexBehindItsAliasAndItsCopies() throws IOException {
    indices("acme_foo_foostatsaspect_v1", "acme_foo_foostatsaspect_v1_1712345678900");
    indices(
        "acme_foo_foostatsaspect_v1*",
        "acme_foo_foostatsaspect_v1_1712345678900",
        "acme_foo_foostatsaspect_v1_1712345678901",
        "acme_foo_foostatsaspect_v1_old");

    RetiredEntityTypeIndices.Found found =
        new RetiredEntityTypeIndices().findTimeseries(opContext, "foo", "fooStats");

    assertEquals(
        found.indices(),
        List.of(
            new OwnIndex(TIMESERIES, "acme_foo_foostatsaspect_v1_1712345678900"),
            new OwnIndex(TIMESERIES, "acme_foo_foostatsaspect_v1_1712345678901")));
    assertEquals(found.ignored(), List.of("acme_foo_foostatsaspect_v1_old"));
  }

  @Test
  public void testFindsNothingWhenNoIndexMatches() throws IOException {
    when(client.getIndex(any(), any(GetIndexRequest.class), any()))
        .thenThrow(
            new OpenSearchStatusException(
                "OpenSearch exception [type=index_not_found_exception, reason=no such index]",
                RestStatus.NOT_FOUND));

    RetiredEntityTypeIndices.Found found =
        new RetiredEntityTypeIndices().find(opContext, "glossaryTerm");

    assertTrue(found.indices().isEmpty());
    assertTrue(found.ignored().isEmpty());
  }

  @Test
  public void testAListingErrorFailsTheFind() throws IOException {
    when(client.getIndex(any(), any(GetIndexRequest.class), any()))
        .thenThrow(new IOException("connection refused"));

    expectThrows(
        IllegalStateException.class, () -> new RetiredEntityTypeIndices().find(opContext, "foo"));
  }

  @Test
  public void testDropCountsAGoneIndexAsDroppedAndReportsFailures() throws IOException {
    when(client.deleteIndex(any(), argThat(request -> named(request, "a")), any()))
        .thenReturn(null);
    when(client.deleteIndex(any(), argThat(request -> named(request, "b")), any()))
        .thenThrow(
            new OpenSearchStatusException(
                "OpenSearch exception [type=index_not_found_exception, reason=no such index [b]]",
                RestStatus.NOT_FOUND));
    when(client.deleteIndex(any(), argThat(request -> named(request, "c")), any()))
        .thenThrow(new IOException("cluster blocked"));

    RetiredEntityTypeIndices.Dropped dropped =
        new RetiredEntityTypeIndices()
            .drop(
                opContext,
                List.of(
                    new OwnIndex(ENTITY, "a"),
                    new OwnIndex(SEMANTIC, "b"),
                    new OwnIndex(TIMESERIES, "c")));

    assertEquals(dropped.dropped(), List.of("a", "b"));
    assertEquals(dropped.failed(), Map.of("c", "cluster blocked"));
  }

  private void indices(String pattern, String... names) throws IOException {
    GetIndexResponse response = mock(GetIndexResponse.class);
    when(response.getIndices()).thenReturn(names);
    when(client.getIndex(
            any(),
            argThat(request -> request != null && request.indices()[0].equals(pattern)),
            any()))
        .thenReturn(response);
  }

  private static boolean named(DeleteIndexRequest request, String name) {
    return request != null && request.indices().length == 1 && request.indices()[0].equals(name);
  }
}
