package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class SearchTemplateSeedsTest {
  private static final String DEFAULT = "urn:li:searchTemplate:typeahead";
  private static final String OPENSEARCH2 = "urn:li:searchTemplate:typeaheadOs2";

  @Test
  public void testTheEngineSlotIsTriedBeforeTheDefault() {
    SearchTemplateConfiguration templates =
        configured(Map.of("default", DEFAULT, "opensearch2", OPENSEARCH2));

    assertEquals(
        SearchTemplateSeeds.candidates(
            templates,
            SearchTemplateSeeds.AUTOCOMPLETE,
            SearchClientShim.SearchEngineType.OPENSEARCH_2),
        List.of(OPENSEARCH2, DEFAULT));
    assertEquals(
        SearchTemplateSeeds.candidates(
            templates,
            SearchTemplateSeeds.AUTOCOMPLETE,
            SearchClientShim.SearchEngineType.ELASTICSEARCH_8),
        List.of(DEFAULT));
    assertEquals(
        SearchTemplateSeeds.candidates(templates, SearchTemplateSeeds.AUTOCOMPLETE, null),
        List.of(DEFAULT));
  }

  @Test
  public void testAnEngineSlotNamingTheDefaultIsTriedOnce() {
    SearchTemplateConfiguration templates =
        configured(Map.of("default", DEFAULT, "opensearch2", DEFAULT));

    assertEquals(
        SearchTemplateSeeds.candidates(
            templates,
            SearchTemplateSeeds.AUTOCOMPLETE,
            SearchClientShim.SearchEngineType.OPENSEARCH_2),
        List.of(DEFAULT));
  }

  @Test
  public void testAnUnsetOrBlankSeedHasNoCandidates() {
    SearchTemplateConfiguration blank = configured(Map.of("default", " "));

    assertEquals(
        SearchTemplateSeeds.candidates(blank, SearchTemplateSeeds.AUTOCOMPLETE, null), List.of());
    assertEquals(
        SearchTemplateSeeds.candidates(
            new SearchTemplateConfiguration(), SearchTemplateSeeds.AUTOCOMPLETE, null),
        List.of());
    expectThrows(
        IllegalStateException.class,
        () -> SearchTemplateSeeds.requireDefault(blank, SearchTemplateSeeds.AUTOCOMPLETE));
    assertEquals(
        SearchTemplateSeeds.requireDefault(
            configured(Map.of("default", DEFAULT)), SearchTemplateSeeds.AUTOCOMPLETE),
        DEFAULT);
  }

  private static SearchTemplateConfiguration configured(Map<String, Object> slots) {
    SearchTemplateConfiguration templates = new SearchTemplateConfiguration();
    Map<String, Map<String, Object>> defaults = new HashMap<>();
    defaults.put(SearchTemplateSeeds.AUTOCOMPLETE, new HashMap<>(slots));
    templates.setDefaults(defaults);
    return templates;
  }
}
