package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.ErrorResponse;
import co.elastic.clients.elasticsearch.indices.ElasticsearchIndicesClient;
import co.elastic.clients.elasticsearch.indices.GetAliasRequest;
import co.elastic.clients.elasticsearch.indices.GetAliasResponse;
import co.elastic.clients.elasticsearch.indices.get_alias.IndexAliases;
import co.elastic.clients.transport.TransportOptions;
import com.datahub.context.OperationFingerprint;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.mockito.ArgumentCaptor;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.RequestOptions;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class Es8SearchClientShimAliasLookupTest {

  private static final OperationFingerprint OP = OperationFingerprint.EMPTY;

  private ElasticsearchIndicesClient indicesClient;
  private Es8SearchClientShim shim;

  @BeforeMethod
  public void setUp() {
    ElasticsearchClient client = mock(ElasticsearchClient.class);
    when(client.withTransportOptions(any(TransportOptions.class))).thenReturn(client);
    indicesClient = mock(ElasticsearchIndicesClient.class);
    when(client.indices()).thenReturn(indicesClient);
    shim = Es8SearchClientShim.forTest(client);
  }

  private GetAliasRequest sentRequest() throws IOException {
    ArgumentCaptor<GetAliasRequest> sent = ArgumentCaptor.forClass(GetAliasRequest.class);
    verify(indicesClient).getAlias(sent.capture());
    return sent.getValue();
  }

  @Test
  public void aliasLookupByNameNamesTheIndexAndReturnsTheBackingIndex() throws Exception {
    when(indicesClient.getAlias(any(GetAliasRequest.class)))
        .thenReturn(
            new GetAliasResponse.Builder()
                .result(
                    Map.of(
                        "my_index_v3_1700000000",
                        IndexAliases.of(i -> i.aliases("my_index_v3", a -> a))))
                .build());

    GetAliasesResponse response =
        shim.getIndexAliases(OP, new GetAliasesRequest("my_index_v3"), RequestOptions.DEFAULT);

    GetAliasRequest sent = sentRequest();
    assertEquals(sent.name(), List.of("my_index_v3"));
    assertEquals(sent.index(), List.of("my_index_v3"));
    assertEquals(response.getAliases().keySet(), Set.of("my_index_v3_1700000000"));
  }

  @Test
  public void aliasLookupByNameReturnsEmptyOnNotFound() throws Exception {
    ErrorResponse notFound =
        ErrorResponse.of(
            e ->
                e.status(404)
                    .error(
                        c ->
                            c.type("index_not_found_exception")
                                .reason("no such index [my_index]")));
    when(indicesClient.getAlias(any(GetAliasRequest.class)))
        .thenThrow(new ElasticsearchException("es/indices.get_alias", notFound));

    GetAliasesResponse response =
        shim.getIndexAliases(OP, new GetAliasesRequest("my_index_v3"), RequestOptions.DEFAULT);

    assertTrue(response.getAliases().isEmpty());
  }

  @DataProvider(name = "requestsKeepingTheirShape")
  public Object[][] requestsKeepingTheirShape() {
    return new Object[][] {
      {new GetAliasesRequest(), List.of(), List.of()},
      {new GetAliasesRequest().indices("my_index_v3"), List.of(), List.of("my_index_v3")},
      {
        new GetAliasesRequest("my_alias").indices("my_index_*"),
        List.of("my_alias"),
        List.of("my_index_*")
      },
      {new GetAliasesRequest("my_index_*"), List.of("my_index_*"), List.of()},
      {new GetAliasesRequest("alias_a", "alias_b"), List.of("alias_a", "alias_b"), List.of()}
    };
  }

  @Test(dataProvider = "requestsKeepingTheirShape")
  public void aliasLookupsThatAreNotSingleNameKeepTheirRequestShape(
      GetAliasesRequest request, List<String> expectedNames, List<String> expectedIndices)
      throws Exception {
    when(indicesClient.getAlias(any(GetAliasRequest.class)))
        .thenReturn(new GetAliasResponse.Builder().build());

    shim.getIndexAliases(OP, request, RequestOptions.DEFAULT);

    GetAliasRequest sent = sentRequest();
    assertEquals(nullToEmpty(sent.name()), expectedNames);
    assertEquals(nullToEmpty(sent.index()), expectedIndices);
  }

  private static List<String> nullToEmpty(List<String> values) {
    if (values == null) {
      return List.of();
    }
    return values;
  }
}
