package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import com.datahub.util.RecordUtils;
import com.linkedin.common.BrowsePathEntry;
import com.linkedin.common.BrowsePathsV2;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import java.util.List;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class BrowsePathPlaceTest {

  private static final String ASPECT = "browsePathsV2";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String CHART = "urn:li:chart:(looker,b)";
  private static final String DASHBOARD = "urn:li:dashboard:(looker,c)";

  private StoredRows rows;
  private BrowsePathPlace place;

  @BeforeMethod
  public void setup() {
    rows = new StoredRows();
    place = new BrowsePathPlace(rows.aspectDao);
    rows.put(
        DATASET,
        ASPECT,
        "{\"path\":[{\"id\":\"urn:li:container:c1\",\"urn\":\"urn:li:container:c1\"},"
            + "{\"id\":\"urn:li:oldThing:x\",\"urn\":\"urn:li:oldThing:x\"},{\"id\":\"folder\"}]}");
    // An entry with only an id that is a urn of the type goes too.
    rows.put(CHART, ASPECT, "{\"path\":[{\"id\":\"urn:li:oldThing:y\"}]}");
    rows.put(
        DASHBOARD,
        ASPECT,
        "{\"path\":[{\"id\":\"urn:li:container:c2\",\"urn\":\"urn:li:container:c2\"}]}");
  }

  @Test
  public void testScansEachEntityTypeWithTheAspect() {
    RetiredReferenceFindings findings =
        new PlaceReferenceLookup(place, "browse paths").find(StoredRows.run());

    assertEquals(findings.found(), 2);
    assertEquals(
        List.copyOf(findings.samples()),
        List.of(
            new Sample(CHART, BrowsePathPlace.FIELD), new Sample(DATASET, BrowsePathPlace.FIELD)));
    verify(rows.aspectDao).streamAspects("dataset", ASPECT);
    verify(rows.aspectDao).streamAspects("chart", ASPECT);
    verify(rows.aspectDao).streamAspects("dashboard", ASPECT);
  }

  @Test
  public void testRemovesTheTypesEntriesAndKeepsTheRestOfThePath() {
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());

    assertEquals(writer.writes, List.of(CHART + " " + ASPECT, DATASET + " " + ASPECT));
    assertEquals(ids(DATASET), List.of("urn:li:container:c1", "folder"));
    assertEquals(ids(CHART), List.of());
    assertEquals(ids(DASHBOARD), List.of("urn:li:container:c2"));
  }

  @Test
  public void testLeavesAPathWithAnEntryThatNestsAUrnOfTheType() {
    rows.put(
        DASHBOARD,
        ASPECT,
        "{\"path\":[{\"id\":\"urn:li:oldThing:y\"},"
            + "{\"id\":\"col\",\"urn\":\"urn:li:schemaField:(urn:li:oldThing:z,col)\"}]}");

    List<Referrer> referrers =
        place.resolve(StoredRows.run(), List.of(new AspectRef(UrnUtils.getUrn(DASHBOARD), ASPECT)));

    assertEquals(referrers.size(), 1);
    assertEquals(referrers.get(0).removal(), Removal.LEAVE);
    assertEquals(referrers.get(0).reason(), RetiredUrnStrip.NESTED_REASON);
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());
    assertFalse(writer.writes.contains(DASHBOARD + " " + ASPECT));
    assertEquals(ids(DASHBOARD), List.of("urn:li:oldThing:y", "col"));
  }

  private List<String> ids(String urn) {
    return RecordUtils.toRecordTemplate(BrowsePathsV2.class, rows.get(urn, ASPECT))
        .getPath()
        .stream()
        .map(BrowsePathEntry::getId)
        .toList();
  }
}
