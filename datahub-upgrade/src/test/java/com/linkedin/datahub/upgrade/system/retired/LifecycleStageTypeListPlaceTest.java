package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.run;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.listAt;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.ref;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.Rows;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import java.util.List;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LifecycleStageTypeListPlaceTest {

  private static final String STAGE = "urn:li:lifecycleStageType:draft";
  private static final String INFO = "lifecycleStageTypeInfo";

  private Rows rows;
  private LifecycleStageTypeListPlace place;

  @BeforeMethod
  public void setup() {
    rows = new Rows();
    place = new LifecycleStageTypeListPlace(rows.aspectDao);
  }

  @Test
  public void testRemovesTheTypesNameAsSearchComparesIt() {
    rows.put(STAGE, INFO, "{\"name\":\"Draft\",\"entityTypes\":[\"document\",\"OLD_THING\"]}");

    List<Referrer> referrers = place.resolve(run(), List.of(ref(STAGE, INFO)));

    assertEquals(referrers.size(), 1);
    assertEquals(referrers.get(0).removal(), Removal.EDIT);
    assertEquals(referrers.get(0).fields(), List.of("lifecycleStageTypeInfo.entityTypes"));
    assertEquals(edited(referrers.get(0)), List.of("document"));
  }

  @Test
  public void testAnOnlyEntryLeavesAnEmptyListNotAnAbsentOne() {
    rows.put(STAGE, INFO, "{\"name\":\"Draft\",\"entityTypes\":[\"oldThing\"]}");

    Referrer referrer = place.resolve(run(), List.of(ref(STAGE, INFO))).get(0);

    // An absent list applies the stage to every type; an empty one to none.
    assertEquals(edited(referrer), List.of());
  }

  @Test
  public void testAStageForEveryTypeHasNothingToRemove() {
    rows.put(STAGE, INFO, "{\"name\":\"Draft\"}");

    assertTrue(place.resolve(run(), List.of(ref(STAGE, INFO))).isEmpty());
    assertTrue(place.scan(run()).naming().isEmpty());
  }

  private List<Object> edited(Referrer referrer) {
    LifecycleStageTypeInfo stored =
        RecordUtils.toRecordTemplate(LifecycleStageTypeInfo.class, rows.get(STAGE, INFO));
    assertTrue(place.edit(run(), referrer).apply(stored));
    return listAt(RecordUtils.toJsonString(stored), "entityTypes");
  }
}
