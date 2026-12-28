package com.linkedin.metadata.config.search;

import static org.testng.Assert.assertEquals;

import java.io.IOException;
import java.util.Map;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SearchTemplateDefaultsConfigurationTest {

  private static final String PREFIX = "elasticsearch.search.v3.templates.";

  @DataProvider
  public Object[][] templateDefaults() {
    return new Object[][] {
      {"defaults.fulltext.default", "FULLTEXT", "search"},
      {"defaults.structured.default", "STRUCTURED", "structured"},
      {"defaults.autocomplete.default", "AUTOCOMPLETE", "autocomplete"},
      {"surfaces.searchEntities.fulltext.default", "SEARCH_ENTITIES", "searchLight"},
      {"surfaces.scrollEntities.fulltext.default", "SCROLL_ENTITIES", "search"},
      {"surfaces.aggregateEntities.fulltext.default", "AGGREGATE_ENTITIES", "search"},
      {"surfaces.semanticSearch.fulltext.default", "SEMANTIC_SEARCH", "semantic"}
    };
  }

  @Test(dataProvider = "templateDefaults")
  public void testTemplateDefaultCanBeReplacedByEnvironment(
      String property, String suffix, String shipped) throws IOException {
    StandardEnvironment environment = new StandardEnvironment();
    new YamlPropertySourceLoader()
        .load("application", new ClassPathResource("application.yaml"))
        .forEach(environment.getPropertySources()::addLast);

    assertEquals(
        environment.getRequiredProperty(PREFIX + property), "urn:li:searchTemplate:" + shipped);

    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "override",
                Map.of("SEARCH_V3_TEMPLATES_DEFAULT_" + suffix, "urn:li:searchTemplate:custom")));

    assertEquals(
        environment.getRequiredProperty(PREFIX + property), "urn:li:searchTemplate:custom");
  }
}
