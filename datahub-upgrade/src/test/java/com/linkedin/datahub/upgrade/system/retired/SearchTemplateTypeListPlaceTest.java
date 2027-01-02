package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.run;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.ref;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.util.RecordUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.Rows;
import com.linkedin.search.template.SearchTemplateProperties;
import java.util.List;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SearchTemplateTypeListPlaceTest {

  private static final String TEMPLATE = "urn:li:searchTemplate:t";
  private static final String PROPERTIES = "searchTemplateProperties";

  private Rows rows;
  private SearchTemplateTypeListPlace place;

  @BeforeMethod
  public void setup() {
    rows = new Rows();
    place = new SearchTemplateTypeListPlace(rows.aspectDao);
  }

  @Test
  public void testEveryTypeListIsFoundAndLeft() {
    rows.put(
        TEMPLATE,
        PROPERTIES,
        "{\"ranking\":{"
            + "\"signals\":[{\"name\":\"a\",\"entityTypes\":[\"dataset\",\"oldThing\"],"
            + "\"excludedEntityTypes\":[\"oldThing\"]}],"
            + "\"add\":[{\"name\":\"b\",\"entityTypes\":[\"oldThing\"],"
            + "\"excludedEntityTypes\":[\"oldThing\"]}]},"
            + "\"entityTypeBoosts\":[{\"entityType\":\"oldThing\",\"weight\":2.0}],"
            + "\"routes\":[{\"queryRegex\":\".*\",\"template\":\"urn:li:searchTemplate:x\","
            + "\"match\":{\"entityTypes\":[\"dataset\",\"oldThing\"]}}]}");

    List<Referrer> referrers = place.resolve(run(), List.of(ref(TEMPLATE, PROPERTIES)));

    assertEquals(referrers.size(), 1);
    Referrer referrer = referrers.get(0);
    assertEquals(referrer.removal(), Removal.LEAVE);
    assertEquals(referrer.reason(), SearchTemplateTypeListPlace.LEAVE_REASON);
    assertEquals(
        referrer.fields(),
        List.of(
            "searchTemplateProperties.ranking.signals.entityTypes",
            "searchTemplateProperties.ranking.signals.excludedEntityTypes",
            "searchTemplateProperties.ranking.add.entityTypes",
            "searchTemplateProperties.ranking.add.excludedEntityTypes",
            "searchTemplateProperties.entityTypeBoosts.entityType",
            "searchTemplateProperties.routes.match.entityTypes"));
    SearchTemplateProperties stored =
        RecordUtils.toRecordTemplate(
            SearchTemplateProperties.class, rows.get(TEMPLATE, PROPERTIES));
    String before = RecordUtils.toJsonString(stored);
    expectThrows(IllegalStateException.class, () -> place.edit(run(), referrer).apply(stored));
    assertEquals(RecordUtils.toJsonString(stored), before);
  }

  @Test
  public void testATemplateWithoutTheTypeIsLeftOut() {
    rows.put(
        TEMPLATE,
        PROPERTIES,
        "{\"ranking\":{\"signals\":[{\"name\":\"a\",\"entityTypes\":[\"dataset\"]}]},"
            + "\"entityTypeBoosts\":[{\"entityType\":\"glossaryTerm\",\"weight\":2.0}]}");

    assertTrue(place.resolve(run(), List.of(ref(TEMPLATE, PROPERTIES))).isEmpty());
    assertTrue(place.scan(run()).naming().isEmpty());
  }
}
