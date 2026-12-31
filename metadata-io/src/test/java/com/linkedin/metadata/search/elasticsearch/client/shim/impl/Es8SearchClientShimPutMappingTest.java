package com.linkedin.metadata.search.elasticsearch.client.shim.impl;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.indices.ElasticsearchIndicesClient;
import co.elastic.clients.elasticsearch.indices.PutMappingRequest;
import co.elastic.clients.elasticsearch.indices.PutMappingResponse;
import co.elastic.clients.json.JsonpUtils;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import com.datahub.context.OperationFingerprint;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.mockito.ArgumentCaptor;
import org.opensearch.client.RequestOptions;
import org.testng.annotations.Test;

/**
 * The index migration stamp is written as a top-level {@code _meta} mapping. It must reach
 * Elasticsearch as {@code _meta}, not as a field named {@code _meta} under {@code properties}.
 */
public class Es8SearchClientShimPutMappingTest {

  private static final Map<String, Object> META = Map.of("migration", "complete");

  @Test
  public void metaOnlyBodyIsSentAsMeta() throws IOException {
    PutMappingRequest sent = putMapping(Map.of("_meta", META));

    assertEquals(sent.meta().get("migration").to(String.class), "complete");
    assertFalse(sent.properties().containsKey("_meta"));
  }

  @Test
  public void propertiesWrappedBodyKeepsMetaAndUnwrapsProperties() throws IOException {
    PutMappingRequest sent =
        putMapping(Map.of("properties", Map.of("urn", Map.of("type", "keyword")), "_meta", META));

    assertEquals(sent.meta().get("migration").to(String.class), "complete");
    assertEquals(sent.properties().keySet(), Set.of("urn"));
  }

  @Test
  public void fieldDefinitionsAreSentAsPropertiesWithoutMeta() throws IOException {
    PutMappingRequest sent = putMapping(Map.of("urn", Map.of("type", "keyword")));

    assertEquals(sent.properties().keySet(), Set.of("urn"));
    assertFalse(sent.meta() != null && sent.meta().containsKey("urn"));
  }

  @Test
  public void nullMetaEntriesSerializeCleanly() throws IOException {
    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("owner", null);
    meta.put("migration", "complete");

    PutMappingRequest sent = putMapping(Map.of("_meta", meta));

    String serialized = JsonpUtils.toJsonString(sent, new JacksonJsonpMapper());
    assertTrue(serialized.contains("\"_meta\""));
    assertTrue(serialized.contains("\"owner\":null"));
    assertTrue(serialized.contains("\"migration\":\"complete\""));
  }

  private static PutMappingRequest putMapping(Map<String, Object> body) throws IOException {
    ElasticsearchClient mockClient = mock(ElasticsearchClient.class);
    ElasticsearchIndicesClient indices = mock(ElasticsearchIndicesClient.class);
    when(mockClient.indices()).thenReturn(indices);
    ArgumentCaptor<PutMappingRequest> captor = ArgumentCaptor.forClass(PutMappingRequest.class);
    when(indices.putMapping(captor.capture()))
        .thenReturn(PutMappingResponse.of(r -> r.acknowledged(true)));
    Es8SearchClientShim shim = Es8SearchClientShim.forTest(mockClient);

    shim.putIndexMapping(
        OperationFingerprint.EMPTY,
        new org.opensearch.client.indices.PutMappingRequest("test_index").source(body),
        RequestOptions.DEFAULT);

    return captor.getValue();
  }
}
