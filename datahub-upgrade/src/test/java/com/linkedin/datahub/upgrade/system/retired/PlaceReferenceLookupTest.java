package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RemoveRetiredReferencesHandlerTest.FakePlace;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class PlaceReferenceLookupTest {

  @Test
  public void testCountsEachReferrerOnceAndKeepsTheOnesThePlaceLeaves() {
    FakePlace place =
        new FakePlace("browsePaths")
            .page(edit("urn:li:dataset:a"), edit("urn:li:dataset:b"))
            // A place may pass an aspect again, on a later page.
            .page(edit("urn:li:dataset:a"), leave("urn:li:dataset:c", "couldn't read the aspect"));

    RetiredTombstoneRun run = StoredRows.run();
    RetiredReferenceFindings findings = lookup(place).find(run);

    assertEquals(findings.found(), 2);
    assertEquals(
        findings.samples(),
        List.of(
            new Sample("urn:li:dataset:a", "browsePathsV2.path"),
            new Sample("urn:li:dataset:b", "browsePathsV2.path")));
    assertEquals(findings.kept().found(), 1);
    assertEquals(
        findings.kept().samples(), List.of(new Sample("urn:li:dataset:c", "browsePathsV2.path")));
    assertEquals(
        run.getReport().get("browsePathsKept.reason.0"),
        "urn:li:dataset:c browsePathsV2: couldn't read the aspect");
    assertNull(findings.skipReason());
  }

  @Test
  public void testCountsTheLastRunsPendingReferrersOnce() {
    FakePlace place =
        new FakePlace("browsePaths")
            .known(edit("urn:li:dataset:pending"))
            .page(edit("urn:li:dataset:pending"), edit("urn:li:dataset:new"));

    RetiredReferenceFindings findings =
        lookup(place)
            .find(
                StoredRows.run(
                    Map.of("browsePaths.pending.0", "urn:li:dataset:pending browsePathsV2")));

    assertEquals(findings.found(), 2);
    assertEquals(
        findings.samples().stream().map(Sample::urn).toList(),
        List.of("urn:li:dataset:pending", "urn:li:dataset:new"));
  }

  private static PlaceReferenceLookup lookup(RetiredReferencePlace place) {
    return new PlaceReferenceLookup(place, "browse paths");
  }

  private static Referrer edit(String urn) {
    return new Referrer(
        new AspectRef(UrnUtils.getUrn(urn), "browsePathsV2"),
        List.of("browsePathsV2.path"),
        List.of("/path/*/id"),
        Removal.EDIT,
        null,
        null);
  }

  private static Referrer leave(String urn, String reason) {
    return new Referrer(
        new AspectRef(UrnUtils.getUrn(urn), "browsePathsV2"),
        List.of("browsePathsV2.path"),
        List.of(),
        Removal.LEAVE,
        reason,
        null);
  }
}
