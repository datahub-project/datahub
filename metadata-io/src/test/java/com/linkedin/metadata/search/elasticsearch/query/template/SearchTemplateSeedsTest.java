package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import java.util.HashMap;
import java.util.Map;
import org.testng.annotations.Test;

public class SearchTemplateSeedsTest {
  private static final String DEFAULT = "urn:li:searchTemplate:typeahead";
  private static final String OPENSEARCH2 = "urn:li:searchTemplate:typeaheadOs2";

  @Test
  public void testTheEngineSlotWinsOverTheDefault() {
    SearchTemplateConfiguration templates =
        configured(Map.of("default", DEFAULT, "opensearch2", OPENSEARCH2));

    assertEquals(
        SearchTemplateSeeds.urn(
            templates,
            SearchTemplateSeeds.AUTOCOMPLETE,
            SearchClientShim.SearchEngineType.OPENSEARCH_2),
        OPENSEARCH2);
    assertEquals(
        SearchTemplateSeeds.urn(
            templates,
            SearchTemplateSeeds.AUTOCOMPLETE,
            SearchClientShim.SearchEngineType.ELASTICSEARCH_8),
        DEFAULT);
    assertEquals(
        SearchTemplateSeeds.urn(templates, SearchTemplateSeeds.AUTOCOMPLETE, null), DEFAULT);
  }

  @Test
  public void testAnUnsetOrBlankSeedHasNoTemplate() {
    SearchTemplateConfiguration blank = configured(Map.of("default", " "));

    assertNull(SearchTemplateSeeds.urn(blank, SearchTemplateSeeds.AUTOCOMPLETE, null));
    assertNull(
        SearchTemplateSeeds.urn(
            new SearchTemplateConfiguration(), SearchTemplateSeeds.AUTOCOMPLETE, null));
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
