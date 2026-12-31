package com.linkedin.metadata.aspect.validation;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.testng.annotations.Test;

/** How many templates reference a template, when the index holds more than one page of them. */
public class SearchTemplateReferrersTest {
  private static final Urn TARGET = UrnUtils.getUrn("urn:li:searchTemplate:target");

  @Test
  public void testReferrersPastEitherPageAreCounted() {
    // Templates not yet rewritten are found only through parent, the others only through
    // referencedTemplates: 150 of each, of which each search reads 100
    RetrieverContext context =
        context(
            Map.of(
                "referencedTemplates", templates("rewritten", 150),
                "parent", templates("legacy", 150)));

    SearchTemplateReferrers.Found found = SearchTemplateReferrers.templates(TARGET, context);

    assertEquals(found.urns().size(), 200);
    assertEquals(found.unread(), 100);
  }

  @Test
  public void testTheTemplateItselfIsNotAnUnreadReferrer() {
    List<Urn> referrers = new ArrayList<>(templates("child", 2));
    referrers.add(TARGET);
    RetrieverContext context = context(Map.of("referencedTemplates", referrers));

    SearchTemplateReferrers.Found found = SearchTemplateReferrers.templates(TARGET, context);

    assertFalse(found.urns().contains(TARGET));
    assertEquals(found.urns().size(), 2);
    assertEquals(found.unread(), 0);
  }

  /** Answers each field's search with its first page and the full hit count. */
  private static RetrieverContext context(Map<String, List<Urn>> byField) {
    SearchRetriever search =
        (entities, filters, scrollId, count, sortCriteria, searchFlags) -> {
          String field = filters.getOr().get(0).getAnd().get(0).getField();
          List<Urn> hits = byField.getOrDefault(field, List.of());
          SearchEntityArray page = new SearchEntityArray();
          hits.stream().limit(count).forEach(urn -> page.add(new SearchEntity().setEntity(urn)));
          return new ScrollResult()
              .setEntities(page)
              .setNumEntities(hits.size())
              .setPageSize(page.size());
        };
    RetrieverContext context = mock(RetrieverContext.class);
    when(context.getSearchRetriever()).thenReturn(search);
    return context;
  }

  private static List<Urn> templates(String prefix, int count) {
    return IntStream.range(0, count)
        .mapToObj(i -> UrnUtils.getUrn("urn:li:searchTemplate:" + prefix + i))
        .toList();
  }
}
