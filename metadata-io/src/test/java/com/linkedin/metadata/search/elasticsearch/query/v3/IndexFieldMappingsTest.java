package com.linkedin.metadata.search.elasticsearch.query.v3;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.google.common.base.Ticker;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.elasticsearch.query.v3.IndexFieldMappings.Coverage;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.SearchClusterAccess;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.client.indices.GetMappingsResponse;
import org.opensearch.cluster.metadata.MappingMetadata;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class IndexFieldMappingsTest {
  private static final EntitySpec MAPPED = spec("mapped");
  private static final EntitySpec UNMAPPED = spec("unmapped");

  private final Map<String, Map<String, Object>> propertiesByIndex = new HashMap<>();
  private final AtomicBoolean unavailable = new AtomicBoolean();
  private final AtomicLong nanos = new AtomicLong();
  private final Ticker ticker =
      new Ticker() {
        @Override
        public long read() {
          return nanos.get();
        }
      };
  private SearchClientShim<?> client;
  private OperationContext opContext;

  @BeforeMethod
  public void setUp() throws IOException {
    propertiesByIndex.clear();
    unavailable.set(false);
    nanos.set(0);
    client = mock(SearchClientShim.class);
    when(client.getIndexMapping(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              if (unavailable.get()) {
                throw new IOException("unavailable");
              }
              String index = ((GetMappingsRequest) invocation.getArgument(1)).indices()[0];
              Map<String, Object> properties = propertiesByIndex.get(index);
              if (properties == null) {
                return new GetMappingsResponse(Map.of());
              }
              Map<String, Object> mapping =
                  Map.of(
                      "properties",
                      Map.of(
                          "structuredProperties",
                          Map.of("properties", properties),
                          "usagePercentile30d",
                          Map.of("type", "long"),
                          "lastModifiedAt",
                          Map.of("type", "date"),
                          "name",
                          Map.of(
                              "type",
                              "keyword",
                              "fields",
                              Map.of("length", Map.of("type", "integer")))));
              return new GetMappingsResponse(Map.of(index, new MappingMetadata("_doc", mapping)));
            });
    IndexConvention convention = mock(IndexConvention.class);
    when(convention.getEntityIndexNameV3(any(), anyString()))
        .thenAnswer(invocation -> index(invocation.getArgument(1, String.class)));
    opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(
            TestOperationContexts.systemContextNoSearchAuthorization()
                .getSearchContext()
                .toBuilder()
                .indexConvention(convention)
                .searchClusterAccess(SearchClusterAccess.fixed(client))
                .build());
  }

  @Test
  public void testAFieldCountsOnlyWhereEverySearchedIndexMapsItAsANumber() {
    propertiesByIndex.put(
        index("mapped"),
        Map.of(
            "rank",
            Map.of("type", "double"),
            "label",
            Map.of("type", "keyword"),
            "_versioned",
            Map.of(
                "properties",
                Map.of(
                    "score",
                    Map.of(
                        "properties",
                        Map.of(
                            "v1",
                            Map.of("properties", Map.of("number", Map.of("type", "double")))))))));
    IndexFieldMappings mappings = mappings();

    assertEquals(numeric(mappings, List.of(MAPPED), "structuredProperties.rank"), Coverage.MAPPED);
    assertEquals(
        numeric(mappings, List.of(MAPPED), "structuredProperties._versioned.score.v1.number"),
        Coverage.MAPPED);
    assertEquals(
        numeric(mappings, List.of(MAPPED), "structuredProperties.label"), Coverage.UNMAPPED);
    assertEquals(
        numeric(mappings, List.of(MAPPED), "structuredProperties.missing"), Coverage.UNMAPPED);
    // An object level is not itself a number
    assertEquals(
        numeric(mappings, List.of(MAPPED), "structuredProperties._versioned.score"),
        Coverage.UNMAPPED);
    assertEquals(
        numeric(mappings, List.of(MAPPED, UNMAPPED), "structuredProperties.rank"),
        Coverage.UNMAPPED);
  }

  /** A registry field reads from the index root, a number as a number and a date as a date. */
  @Test
  public void testARegistryFieldNeedsTheTypeTheSignalReads() {
    propertiesByIndex.put(index("mapped"), Map.of());
    IndexFieldMappings mappings = mappings();

    assertEquals(numeric(mappings, List.of(MAPPED), "usagePercentile30d"), Coverage.MAPPED);
    assertEquals(date(mappings, List.of(MAPPED), "lastModifiedAt"), Coverage.MAPPED);
    assertEquals(numeric(mappings, List.of(MAPPED), "lastModifiedAt"), Coverage.UNMAPPED);
    assertEquals(numeric(mappings, List.of(MAPPED), "missingField"), Coverage.UNMAPPED);
    // A multi-field is not a path a signal reads
    assertEquals(numeric(mappings, List.of(MAPPED), "name.length"), Coverage.UNMAPPED);
    assertEquals(
        numeric(mappings, List.of(MAPPED, UNMAPPED), "usagePercentile30d"), Coverage.UNMAPPED);
  }

  @Test
  public void testAMappingIsReadOnceForEveryLookup() throws IOException {
    propertiesByIndex.put(index("mapped"), Map.of("rank", Map.of("type", "double")));
    IndexFieldMappings mappings = mappings();

    for (int i = 0; i < 5; i++) {
      assertEquals(
          numeric(mappings, List.of(MAPPED), "structuredProperties.rank"), Coverage.MAPPED);
      assertEquals(date(mappings, List.of(MAPPED), "lastModifiedAt"), Coverage.MAPPED);
    }
    verify(client, times(1)).getIndexMapping(any(), any(), any());
  }

  /**
   * A mapping that cannot be read is told apart from a field that is not mapped, and each index is
   * read again only once the unreadable window has passed, however many searches look it up
   * meanwhile.
   */
  @Test
  public void testAMappingThatCannotBeReadIsReadOncePerIndexPerWindow() throws IOException {
    unavailable.set(true);
    IndexFieldMappings mappings = mappings();

    for (int i = 0; i < 5; i++) {
      assertEquals(
          numeric(mappings, List.of(MAPPED), "structuredProperties.rank"), Coverage.UNREADABLE);
    }
    verify(client, times(1)).getIndexMapping(any(), any(), any());
    for (int i = 0; i < 5; i++) {
      assertEquals(numeric(mappings, List.of(UNMAPPED), "usagePercentile30d"), Coverage.UNREADABLE);
    }
    verify(client, times(2)).getIndexMapping(any(), any(), any());

    nanos.addAndGet(TimeUnit.SECONDS.toNanos(IndexFieldMappings.UNREADABLE_SECONDS - 1));
    assertEquals(numeric(mappings, List.of(MAPPED), "usagePercentile30d"), Coverage.UNREADABLE);
    verify(client, times(2)).getIndexMapping(any(), any(), any());

    nanos.addAndGet(TimeUnit.SECONDS.toNanos(1));
    for (int i = 0; i < 5; i++) {
      assertEquals(numeric(mappings, List.of(MAPPED), "usagePercentile30d"), Coverage.UNREADABLE);
    }
    verify(client, times(3)).getIndexMapping(any(), any(), any());
  }

  @Test
  public void testAnIndexThatAnswersAgainIsReadAfterTheWindow() {
    propertiesByIndex.put(index("mapped"), Map.of());
    unavailable.set(true);
    IndexFieldMappings mappings = mappings();
    assertEquals(numeric(mappings, List.of(MAPPED), "usagePercentile30d"), Coverage.UNREADABLE);

    unavailable.set(false);
    assertEquals(numeric(mappings, List.of(MAPPED), "usagePercentile30d"), Coverage.UNREADABLE);
    nanos.addAndGet(TimeUnit.SECONDS.toNanos(IndexFieldMappings.UNREADABLE_SECONDS));
    assertEquals(numeric(mappings, List.of(MAPPED), "usagePercentile30d"), Coverage.MAPPED);
  }

  private IndexFieldMappings mappings() {
    return new IndexFieldMappings(300, ticker);
  }

  private Coverage numeric(IndexFieldMappings mappings, List<EntitySpec> specs, String field) {
    return mappings.coverage(opContext, specs, field, IndexFieldMappings.NUMERIC_TYPES);
  }

  private Coverage date(IndexFieldMappings mappings, List<EntitySpec> specs, String field) {
    return mappings.coverage(opContext, specs, field, IndexFieldMappings.DATE_TYPES);
  }

  private static EntitySpec spec(String name) {
    EntitySpec spec = mock(EntitySpec.class);
    when(spec.getName()).thenReturn(name);
    return spec;
  }

  private static String index(String key) {
    return key + "index_v3";
  }
}
