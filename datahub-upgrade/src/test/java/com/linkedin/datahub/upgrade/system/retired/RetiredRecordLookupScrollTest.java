package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.upgrade.system.retired.DeprecationReplacementPlaceTest.SearchPages;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredRecordLookupScrollTest {

  private static final String SOURCE = Constants.INGESTION_SOURCE_ENTITY_NAME;
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String CHART = "urn:li:chart:(looker,b)";
  private static final String SOURCE_URN = "urn:li:dataHubIngestionSource:c";
  private static final Filter FILTER =
      newFilter(buildCriterion("ownerTypes", Condition.START_WITH, "urn:li:oldThing:"));

  private SearchService searchService;
  private AtomicInteger renewals;
  private RetiredTombstoneRun run;

  @BeforeMethod
  public void setup() {
    searchService = mock(SearchService.class);
    // Search as it behaves with view authorization off: ingestion sources only on their own.
    // Datasets and charts come in two pages.
    when(searchService.scrollAcrossEntities(
            any(), anyList(), eq("*"), eq(FILTER), isNull(), any(), isNull(), anyInt()))
        .thenAnswer(
            invocation -> {
              List<String> entityNames = invocation.getArgument(1);
              String scrollId = invocation.getArgument(5);
              if (entityNames.contains(SOURCE) && entityNames.size() > 1) {
                throw new RuntimeException(
                    "Can't apply access control filters by ingestion source entity type with"
                        + " another entity types: "
                        + entityNames);
              }
              if (entityNames.contains(SOURCE)) {
                return SearchPages.page(SOURCE_URN);
              }
              return scrollId == null
                  ? SearchPages.page(DATASET).setScrollId("next")
                  : SearchPages.page(CHART);
            });
    renewals = new AtomicInteger();
    run =
        new RetiredTombstoneRun(
            GraphEdgeReferenceLookupTest.OP_CONTEXT,
            "run-1",
            RetiredTombstone.ofEntityType("oldThing", false),
            false,
            Map.of(),
            () -> renewals.incrementAndGet() > 0);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testSearchesIngestionSourcesApartFromTheOtherTypes() {
    List<Urn> found = new ArrayList<>();

    RetiredRecordLookup.scroll(
        run, searchService, List.of("chart", SOURCE, "dataset"), FILTER, found::addAll);

    assertEquals(found.stream().map(Urn::toString).toList(), List.of(DATASET, CHART, SOURCE_URN));
    ArgumentCaptor<List<String>> searched = ArgumentCaptor.forClass(List.class);
    ArgumentCaptor<String> scrollIds = ArgumentCaptor.forClass(String.class);
    verify(searchService, times(3))
        .scrollAcrossEntities(
            any(),
            searched.capture(),
            eq("*"),
            eq(FILTER),
            isNull(),
            scrollIds.capture(),
            isNull(),
            anyInt());
    searched
        .getAllValues()
        .forEach(
            entityNames ->
                assertTrue(
                    entityNames.equals(List.of(SOURCE)) || !entityNames.contains(SOURCE),
                    "Searched " + entityNames));
    assertEquals(
        searched.getAllValues(),
        List.of(List.of("chart", "dataset"), List.of("chart", "dataset"), List.of(SOURCE)));
    // The ingestion sources' search starts from its own first page.
    assertEquals(scrollIds.getAllValues(), Arrays.asList(null, "next", null));
    // Between pages, the search for ingestion sources included.
    assertEquals(renewals.get(), 2);
  }

  @Test
  public void testRunsOneSearchWhenTheTypesAreAllOneKind() {
    assertEquals(
        RetiredRecordLookup.searches(List.of("chart", "dataset")),
        List.of(List.of("chart", "dataset")));
    assertEquals(RetiredRecordLookup.searches(List.of(SOURCE)), List.of(List.of(SOURCE)));
    assertTrue(RetiredRecordLookup.searches(List.of()).isEmpty());
  }

  @Test
  public void testAnEmptyListSearchesNothing() {
    RetiredRecordLookup.scroll(
        run,
        searchService,
        List.of(),
        FILTER,
        urns -> {
          throw new AssertionError("Found " + urns);
        });

    verifyNoInteractions(searchService);
  }
}
