package com.linkedin.metadata.search.elasticsearch.query;

import static io.datahubproject.test.search.SearchTestUtils.TEST_OS_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.config.search.SearchV3Configuration;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.Sha256UrnEntityDocumentIdHasher;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateBootstrap;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRegistry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFixtures;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateGates;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLoader;
import com.linkedin.metadata.search.hybrid.HybridSearchResultReranker;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateWordList;
import com.linkedin.search.template.SearchTemplateWordListMap;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ForkJoinPool;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ESSearchDAOAutocompleteV3Test {
  private OperationContext opContext;
  private ESSearchDAO dao;

  @BeforeMethod
  public void setup() {
    opContext =
        TestOperationContexts.withFixedSearchClient(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            mock(SearchClientShim.class));
    dao =
        new ESSearchDAO(
            false,
            TEST_OS_SEARCH_CONFIG,
            null,
            QueryFilterRewriteChain.EMPTY,
            false,
            TEST_SEARCH_SERVICE_CONFIG,
            new Sha256UrnEntityDocumentIdHasher(),
            mock(HybridSearchResultReranker.class),
            null);
  }

  @Test
  public void testDefaultNameFieldKeepsWholeNamePrefix() {
    String omitted = prefixQuery(null);
    String explicitName = prefixQuery("name");

    assertTrue(omitted.contains("name.lowercase"), omitted);
    assertTrue(explicitName.contains("name.lowercase"), explicitName);
    assertTrue(omitted.contains("\"email\""), omitted);
    assertTrue(explicitName.contains("\"email\""), explicitName);
  }

  @Test
  public void testCustomFieldKeepsAnalyzedPrefixOnly() {
    String query = prefixQuery("description");

    assertFalse(query.contains("name.lowercase"), query);
    assertFalse(query.contains("\"email\""), query);
  }

  @Test
  public void testEmailFieldPrefixesTheKeyword() {
    String query =
        dao.buildV3AutocompleteRequest(
                opContext, Constants.CORP_USER_ENTITY_NAME, "ada", "email", null, 10)
            .source()
            .query()
            .toString();

    assertFalse(query.contains("name.lowercase"), query);
    assertTrue(query.contains("\"email\""), query);
  }

  /** The autocomplete body renders with the template's word lists, as a search body does. */
  @Test
  public void testTheAutocompleteBodyReadsTheTemplateWordLists() {
    Map<String, SearchTemplateProperties> catalog = new HashMap<>();
    for (String urn : SearchTemplateBootstrap.urns()) {
      catalog.put(urn, SearchTemplateBootstrap.get(urn));
    }
    SearchTemplateProperties autocomplete =
        SearchTemplateBootstrap.get(Constants.SEARCH_TEMPLATE_AUTOCOMPLETE_URN);
    autocomplete.setLists(
        new SearchTemplateWordListMap(
            Map.of(
                "marks",
                new SearchTemplateWordList()
                    .setValues(new StringArray(List.of("alpha", "beta"))))));
    autocomplete.setQuery("{ \"terms\": { \"urn\": {{&listsJson.marks}} } }");
    catalog.put(Constants.SEARCH_TEMPLATE_AUTOCOMPLETE_URN, autocomplete);
    SearchTemplateConfiguration templates = new SearchTemplateConfiguration();
    templates.setEnabled(true);
    SearchTemplateFixtures.setShippedLimits(templates);
    OperationContext listed =
        opContext.withSearchTemplateRuntime(
            new SearchTemplateCoordinator(
                TEST_OS_SEARCH_CONFIG.toBuilder()
                    .search(
                        TEST_OS_SEARCH_CONFIG.getSearch().toBuilder()
                            .v3(new SearchV3Configuration().setTemplates(templates))
                            .build())
                    .build(),
                null,
                new SearchTemplateLoader(0, SearchTemplateSource.CLASSPATH, catalog),
                ForkJoinPool.commonPool(),
                SearchTemplateComponentRegistry.empty(),
                SearchTemplateGates.none()));

    String query =
        dao.buildV3AutocompleteRequest(
                listed, Constants.DATASET_ENTITY_NAME, "orders", null, null, 10)
            .source()
            .query()
            .toString();

    assertTrue(query.contains("alpha") && query.contains("beta"), query);
  }

  private String prefixQuery(String field) {
    return dao.buildV3AutocompleteRequest(
            opContext, Constants.DATASET_ENTITY_NAME, "orders", field, null, 10)
        .source()
        .query()
        .toString();
  }
}
