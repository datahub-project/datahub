package com.linkedin.metadata.search.elasticsearch.query;

import static io.datahubproject.test.search.SearchTestUtils.TEST_OS_SEARCH_CONFIG;
import static io.datahubproject.test.search.SearchTestUtils.TEST_SEARCH_SERVICE_CONFIG;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.config.search.SearchTemplateSource;
import com.linkedin.metadata.config.search.SearchV3Configuration;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.Sha256UrnEntityDocumentIdHasher;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.template.MergedSearchTemplate;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateBootstrap;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateComponentRegistry;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCoordinator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFixtures;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateGates;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLoader;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateSeeds;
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
    dao = dao(TEST_OS_SEARCH_CONFIG);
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
    String autocompleteUrn = "urn:li:searchTemplate:autocomplete";
    SearchTemplateProperties autocomplete = SearchTemplateBootstrap.get(autocompleteUrn);
    autocomplete.setLists(
        new SearchTemplateWordListMap(
            Map.of(
                "marks",
                new SearchTemplateWordList()
                    .setValues(new StringArray(List.of("alpha", "beta"))))));
    autocomplete.setQuery("{ \"terms\": { \"urn\": {{&listsJson.marks}} } }");
    catalog.put(autocompleteUrn, autocomplete);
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
        dao(withAutocomplete(autocompleteUrn))
            .buildV3AutocompleteRequest(
                listed, Constants.DATASET_ENTITY_NAME, "orders", null, null, 10)
            .source()
            .query()
            .toString();

    assertTrue(query.contains("alpha") && query.contains("beta"), query);
  }

  /**
   * Several words, or text that looks like an ID, find every ID that starts so. One plain word
   * finds only the ID of an asset without a name.
   */
  @Test
  public void testTheDefaultFieldSuggestsByIdForEveryType() {
    for (String type : List.of(Constants.DATASET_ENTITY_NAME, Constants.CHART_ENTITY_NAME)) {
      for (String typed : List.of("orders", "orders_d", "sales.ord", "lake/ord", "sales ord")) {
        String query = prefixQuery(type, typed, null).replaceAll("\\s", "");
        assertTrue(query.contains("\"id.lowercase\":{") && query.contains("\"id.text\":{"), query);
        assertEquals(
            query.contains("\"exists\":{\"field\":\"name."), typed.equals("orders"), query);
      }
    }
    String otherField = prefixQuery("description");
    assertFalse(otherField.contains("\"id.text\""), otherField);
  }

  private String prefixQuery(String field) {
    return prefixQuery(Constants.DATASET_ENTITY_NAME, "orders", field);
  }

  private String prefixQuery(String entityName, String typed, String field) {
    return dao.buildV3AutocompleteRequest(opContext, entityName, typed, field, null, 10)
        .source()
        .query()
        .toString();
  }

  @Test
  public void testTheConfiguredTemplateIsLoadedThroughTheCoordinator() {
    String configured = "urn:li:searchTemplate:myAutocomplete";
    SearchTemplateCoordinator coordinator = mock(SearchTemplateCoordinator.class);
    MergedSearchTemplate template = mock(MergedSearchTemplate.class);
    when(template.getQuery()).thenReturn("{ \"prefix\": { \"marker\": \"x\" } }");
    when(coordinator.find(any(), eq(configured))).thenReturn(template);

    String query =
        dao(withAutocomplete(configured))
            .buildV3AutocompleteRequest(
                opContext.withSearchTemplateRuntime(coordinator),
                Constants.DATASET_ENTITY_NAME,
                "orders",
                null,
                null,
                10)
            .source()
            .query()
            .toString();

    assertTrue(query.contains("marker"), query);
  }

  @Test
  public void testAnEngineSlotWithoutATemplateFallsBackToTheDefault() {
    String engineUrn = "urn:li:searchTemplate:autocompleteOs2";
    String defaultUrn = "urn:li:searchTemplate:autocomplete";
    MergedSearchTemplate defaultTemplate = template("{ \"prefix\": { \"marker\": \"x\" } }", null);
    SearchTemplateCoordinator coordinator = mock(SearchTemplateCoordinator.class);
    when(coordinator.find(any(), eq(engineUrn))).thenReturn(null);
    when(coordinator.find(any(), eq(defaultUrn))).thenReturn(defaultTemplate);

    String query =
        dao(withAutocompleteSlots(Map.of("opensearch2", engineUrn, "default", defaultUrn)))
            .buildV3AutocompleteRequest(
                openSearch2Context(coordinator),
                Constants.DATASET_ENTITY_NAME,
                "orders",
                null,
                null,
                10)
            .source()
            .query()
            .toString();

    assertTrue(query.contains("marker"), query);
  }

  @Test
  public void testAnEngineSlotInAnotherDialectFallsBackToTheDefault() {
    String engineUrn = "urn:li:searchTemplate:autocompletePostgres";
    String defaultUrn = "urn:li:searchTemplate:autocomplete";
    MergedSearchTemplate engineTemplate =
        template("{ \"prefix\": { \"marker\": \"postgres\" } }", "postgres");
    MergedSearchTemplate defaultTemplate = template("{ \"prefix\": { \"marker\": \"x\" } }", null);
    SearchTemplateCoordinator coordinator = mock(SearchTemplateCoordinator.class);
    when(coordinator.find(any(), eq(engineUrn))).thenReturn(engineTemplate);
    when(coordinator.find(any(), eq(defaultUrn))).thenReturn(defaultTemplate);

    String query =
        dao(withAutocompleteSlots(Map.of("opensearch2", engineUrn, "default", defaultUrn)))
            .buildV3AutocompleteRequest(
                openSearch2Context(coordinator),
                Constants.DATASET_ENTITY_NAME,
                "orders",
                null,
                null,
                10)
            .source()
            .query()
            .toString();

    assertTrue(query.contains("marker"), query);
    assertFalse(query.contains("postgres"), query);
  }

  private OperationContext openSearch2Context(SearchTemplateCoordinator coordinator) {
    SearchClientShim<?> client = mock(SearchClientShim.class);
    when(client.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    return TestOperationContexts.withFixedSearchClient(
            TestOperationContexts.systemContextNoSearchAuthorization(), client)
        .withSearchTemplateRuntime(coordinator);
  }

  private static MergedSearchTemplate template(String query, String dialect) {
    MergedSearchTemplate template = mock(MergedSearchTemplate.class);
    when(template.getQuery()).thenReturn(query);
    when(template.getDialect()).thenReturn(dialect);
    return template;
  }

  @Test
  public void testTheShippedFallbackReadsTheConfiguredTemplate() {
    String configured = "urn:li:searchTemplate:notShipped";

    SearchTemplateException missing =
        expectThrows(
            SearchTemplateException.class,
            () ->
                dao(withAutocomplete(configured))
                    .buildV3AutocompleteRequest(
                        opContext, Constants.DATASET_ENTITY_NAME, "orders", null, null, 10));

    assertTrue(missing.getMessage().contains(configured), missing.getMessage());
  }

  @Test
  public void testAnUnsetTemplateNamesTheSetting() {
    SearchTemplateException unset =
        expectThrows(
            SearchTemplateException.class,
            () ->
                dao(withAutocomplete(null))
                    .buildV3AutocompleteRequest(
                        opContext, Constants.DATASET_ENTITY_NAME, "orders", null, null, 10));

    assertTrue(
        unset.getMessage().contains("elasticsearch.search.v3.templates.defaults.autocomplete"),
        unset.getMessage());
  }

  private static ESSearchDAO dao(ElasticSearchConfiguration config) {
    return new ESSearchDAO(
        false,
        config,
        null,
        QueryFilterRewriteChain.EMPTY,
        false,
        TEST_SEARCH_SERVICE_CONFIG,
        new Sha256UrnEntityDocumentIdHasher(),
        mock(HybridSearchResultReranker.class),
        null);
  }

  /** The test configuration with the autocomplete seed's default set to {@code urn}, or unset. */
  private static ElasticSearchConfiguration withAutocomplete(String urn) {
    Map<String, Object> slots = new HashMap<>();
    if (urn != null) {
      slots.put(SearchTemplateSeeds.DEFAULT_SLOT, urn);
    }
    return withAutocompleteSlots(slots);
  }

  private static ElasticSearchConfiguration withAutocompleteSlots(Map<String, Object> slots) {
    SearchTemplateConfiguration templates = new SearchTemplateConfiguration();
    templates.setDefaults(Map.of(SearchTemplateSeeds.AUTOCOMPLETE, slots));
    SearchV3Configuration v3 = new SearchV3Configuration();
    v3.setTemplates(templates);
    return TEST_OS_SEARCH_CONFIG.toBuilder()
        .search(TEST_OS_SEARCH_CONFIG.getSearch().toBuilder().v3(v3).build())
        .build();
  }
}
