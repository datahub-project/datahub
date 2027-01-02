package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.module.DataHubPageModuleParams;
import com.linkedin.module.DataHubPageModuleProperties;
import java.util.List;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class PageModuleAssetPlaceTest {

  private static final String ASPECT = "dataHubPageModuleProperties";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)";

  private StoredRows rows;
  private PageModuleAssetPlace place;

  @BeforeMethod
  public void setup() {
    rows = new StoredRows();
    place = new PageModuleAssetPlace(rows.aspectDao);
    rows.put(
        "urn:li:dataHubPageModule:collection",
        ASPECT,
        "{\"params\":{\"assetCollectionParams\":{\"assetUrns\":[\"urn:li:oldThing:x\",\""
            + DATASET
            + "\"]}}}");
    rows.put(
        "urn:li:dataHubPageModule:hierarchy",
        ASPECT,
        "{\"params\":{\"hierarchyViewParams\":{\"assetUrns\":[\"urn:li:oldThing:y\"],"
            + "\"showRelatedEntities\":false}}}");
    rows.put(
        "urn:li:dataHubPageModule:other",
        ASPECT,
        "{\"params\":{\"assetCollectionParams\":{\"assetUrns\":[\"" + DATASET + "\"]}}}");
    // Names the type in text the place doesn't edit: the scan passes it, and it reads as none.
    rows.put(
        "urn:li:dataHubPageModule:text",
        ASPECT,
        "{\"params\":{\"richTextParams\":{\"content\":\"see urn:li:oldThing:x\"}}}");
  }

  @Test
  public void testLookupCountsTheModulesWhoseAssetListsHoldTheType() {
    RetiredReferenceFindings findings = lookup().find(StoredRows.run());

    assertEquals(findings.found(), 2);
    assertEquals(
        findings.samples(),
        List.of(
            new Sample(
                "urn:li:dataHubPageModule:collection",
                ASPECT + ".params.assetCollectionParams.assetUrns"),
            new Sample(
                "urn:li:dataHubPageModule:hierarchy",
                ASPECT + ".params.hierarchyViewParams.assetUrns")));
    assertEquals(findings.kept().found(), 0);
  }

  @Test
  public void testRemovesTheUrnAndLeavesTheListEvenWhenEmpty() {
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());

    assertEquals(
        writer.writes,
        List.of(
            "urn:li:dataHubPageModule:collection " + ASPECT,
            "urn:li:dataHubPageModule:hierarchy " + ASPECT));
    assertEquals(
        params("urn:li:dataHubPageModule:collection").getAssetCollectionParams().getAssetUrns(),
        List.of(UrnUtils.getUrn(DATASET)));
    assertEquals(
        params("urn:li:dataHubPageModule:hierarchy").getHierarchyViewParams().getAssetUrns(),
        List.of());
    assertEquals(lookup().find(StoredRows.run()).found(), 0);
  }

  @Test
  public void testLeavesAnAspectItCantReadWithTheReason() {
    rows.put("urn:li:unknownType:m", ASPECT, "{\"params\":{}}");
    rows.put("urn:li:dataHubPageModule:broken", ASPECT, "{not json");

    List<Referrer> referrers =
        place.resolve(
            StoredRows.run(),
            List.of(
                new AspectRef(UrnUtils.getUrn("urn:li:unknownType:m"), ASPECT),
                new AspectRef(UrnUtils.getUrn("urn:li:dataHubPageModule:broken"), ASPECT),
                new AspectRef(UrnUtils.getUrn("urn:li:dataHubPageModule:collection"), ASPECT)));

    assertEquals(
        referrers.stream().map(r -> r.aspect().urn().toString() + " " + r.removal()).toList(),
        List.of(
            "urn:li:unknownType:m LEAVE",
            "urn:li:dataHubPageModule:broken LEAVE",
            "urn:li:dataHubPageModule:collection EDIT"));
    assertTrue(referrers.get(0).reason().contains("registry"));
  }

  private PlaceReferenceLookup lookup() {
    return new PlaceReferenceLookup(place, "home page modules' asset lists");
  }

  private DataHubPageModuleParams params(String urn) {
    return RecordUtils.toRecordTemplate(DataHubPageModuleProperties.class, rows.get(urn, ASPECT))
        .getParams();
  }
}
