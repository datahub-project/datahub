package com.linkedin.metadata.search;

import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_TYPE;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.config.search.SearchServiceConfiguration;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.cache.EntityDocCountCache;
import com.linkedin.metadata.search.client.CachingEntitySearchService;
import com.linkedin.metadata.search.ranker.SearchRanker;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Entity types only a newer version knows (e.g. requested by a client built for it, after a
 * rollback) are dropped from a search instead of failing it; none left means an empty result, never
 * a search across every type.
 */
public class SearchServiceUnknownEntityTypeTest {

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private final SearchService searchService =
      new SearchService(
          mock(EntityDocCountCache.class),
          mock(CachingEntitySearchService.class),
          mock(SearchRanker.class),
          mock(SearchServiceConfiguration.class));

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testUnknownEntityTypesAreDropped() {
    assertEquals(
        searchService.getEntitiesToSearch(
            opContext, List.of("dataset", "entityFromNewerBuild"), 10),
        List.of("dataset"));
  }

  @Test
  public void testNamesMatchCaseInsensitivelyButUnderscoredAliasesAreUnknown() {
    // ESSearchDAO resolves names with getEntitySpec, which ignores case but has no "data_product"
    // alias; keeping the alias would fail the search downstream.
    assertEquals(
        searchService.getEntitiesToSearch(
            opContext, List.of("dataProduct", "DATAPRODUCT", "data_product"), 10),
        List.of("dataproduct", "dataproduct"));
  }

  @Test
  public void testOnlyUnknownEntityTypesGiveNothingToSearch() {
    assertTrue(
        searchService
            .getEntitiesToSearch(opContext, List.of("entityFromNewerBuild"), 10)
            .isEmpty());
  }

  @Test
  public void testStrictHandlingPassesUnknownEntityTypesThrough() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    assertEquals(
        searchService.getEntitiesToSearch(
            opContext, List.of("Dataset", "entityFromNewerBuild"), 10),
        List.of("dataset", "entityfromnewerbuild"));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiredEntityTypesAreDroppedWhateverTheFlags(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    final OperationContext retiring = retiringContext();

    assertEquals(
        searchService.getEntitiesToSearch(retiring, List.of("dataset", RETIRED_ENTITY_TYPE), 10),
        List.of("dataset"));
    assertTrue(
        searchService.getEntitiesToSearch(retiring, List.of(RETIRED_ENTITY_TYPE), 10).isEmpty());
  }

  private OperationContext retiringContext() {
    final EntityRegistry registry = spy(opContext.getEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    return TestOperationContexts.systemContextNoSearchAuthorization(registry);
  }
}
