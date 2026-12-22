package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;

import java.util.LinkedHashMap;
import java.util.Map;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SearchTemplateSeparatedWordsTest {

  @DataProvider
  public Object[][] queries() {
    return new Object[][] {
      {"adopted pet", "adopted pet", "adopted?pet"},
      {"adopted_pet", "adopted pet", "adopted?pet"},
      {"Adopted-Pet", "adopted pet", "adopted?pet"},
      {"db.schema.adopted_pet", "db schema adopted pet", "db?schema?adopted?pet"},
      {"  adopted   __ pet  ", "adopted pet", "adopted?pet"},
      {"\"adopted pet\"", "adopted pet", "adopted?pet"},
      {"Café Perches", "cafe perches", "cafe?perches"},
      {"orders2017", "orders2017", "orders2017"},
      {"kibble", "kibble", "kibble"},
      // A wildcard character typed in the query separates words and never reaches the pattern
      {"pet*", "pet", "pet"},
      {"adopted?pet", "adopted pet", "adopted?pet"},
      {"adopted\\pet*food", "adopted pet food", "adopted?pet?food"},
    };
  }

  @Test(dataProvider = "queries")
  public void testWordsAndPattern(String query, String words, String pattern) {
    SearchTemplateQueryShape shape = SearchTemplateQueryShape.of(query);
    assertEquals(shape.separatedWords, words);
    assertEquals(shape.separatedPattern, pattern);
  }

  @DataProvider
  public Object[][] wordless() {
    return new Object[][] {{null}, {""}, {"   "}, {"*"}, {"?*\\"}, {"_-."}};
  }

  @Test(dataProvider = "wordless")
  public void testQueryWithNoWordHasNeither(String query) {
    SearchTemplateQueryShape shape = SearchTemplateQueryShape.of(query);
    assertNull(shape.separatedWords);
    assertNull(shape.separatedPattern);
    // A context filled for an earlier query does not keep that query's words
    Map<String, Object> context = new LinkedHashMap<>();
    SearchTemplateQueryShape.of("adopted pet").putContext(context, 0, null);
    shape.putContext(context, 0, null);
    assertFalse(context.containsKey(SearchTemplateContextVariables.SEPARATED_WORDS));
    assertFalse(context.containsKey(SearchTemplateContextVariables.SEPARATED_PATTERN));
  }

  @Test
  public void testPatternRendersAsWildcardValue() {
    Map<String, Object> context = new LinkedHashMap<>();
    SearchTemplateQueryShape.of("Adopted_Pet").putContext(context, 0, null);
    String body =
        "{{#separatedPattern}}{\"wildcard\":{\"name.lowercase\":{\"value\":\"{{separatedPattern}}*\"}}}"
            + "{{/separatedPattern}}";
    assertEquals(
        SearchTemplateMustache.render(body, context),
        "{\"wildcard\":{\"name.lowercase\":{\"value\":\"adopted?pet*\"}}}");
    assertEquals(SearchTemplateMustache.render(body, new LinkedHashMap<>()), "");
  }
}
