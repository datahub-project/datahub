package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.common.Deprecation;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResultMetadata;
import java.util.List;
import java.util.Set;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DeprecationReplacementPlaceTest {

  private static final String ASPECT = "deprecation";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String CHART = "urn:li:chart:(looker,b)";

  private static final String NO_LONGER = "urn:li:dashboard:(looker,d)";

  private StoredRows rows;
  private DeprecationReplacementPlace place;

  @BeforeMethod
  public void setup() {
    rows = new StoredRows();
    place = new DeprecationReplacementPlace(rows.aspectDao);
    rows.put(
        DATASET,
        ASPECT,
        "{\"deprecated\":true,\"note\":\"use the new one\",\"actor\":\"urn:li:corpuser:a\","
            + "\"replacement\":\"urn:li:oldThing:x\"}");
    rows.put(
        CHART,
        ASPECT,
        "{\"deprecated\":true,\"note\":\"\",\"actor\":\"urn:li:corpuser:a\","
            + "\"replacement\":\"urn:li:chart:(looker,c)\"}");
  }

  @Test
  public void testFindsTheReplacementsOfTheTypeInEveryStoredDeprecation() {
    // No longer deprecated, but the replacement is still stored.
    rows.put(
        NO_LONGER,
        ASPECT,
        "{\"deprecated\":false,\"note\":\"\",\"actor\":\"urn:li:corpuser:a\","
            + "\"replacement\":\"urn:li:oldThing:y\"}");

    RetiredReferenceFindings findings =
        new PlaceReferenceLookup(place, "deprecations' replacement").find(StoredRows.run());

    assertEquals(findings.found(), 2);
    assertEquals(
        Set.copyOf(findings.samples()),
        Set.of(
            new Sample(DATASET, "deprecation.replacement"),
            new Sample(NO_LONGER, "deprecation.replacement")));
    rows.remove(place, StoredRows.run());
    Deprecation noLonger =
        RecordUtils.toRecordTemplate(Deprecation.class, rows.get(NO_LONGER, ASPECT));
    assertFalse(noLonger.isDeprecated());
    assertNull(noLonger.getReplacement());
  }

  @Test
  public void testUnsetsTheReplacementAndKeepsTheDeprecation() {
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());

    assertEquals(writer.writes, List.of(DATASET + " " + ASPECT));
    Deprecation deprecation =
        RecordUtils.toRecordTemplate(Deprecation.class, rows.get(DATASET, ASPECT));
    assertTrue(deprecation.isDeprecated());
    assertNull(deprecation.getReplacement());
    assertEquals(
        RecordUtils.toRecordTemplate(Deprecation.class, rows.get(CHART, ASPECT)).getReplacement(),
        UrnUtils.getUrn("urn:li:chart:(looker,c)"));
  }

  /** Search results for the mock search service. */
  static final class SearchPages {
    private SearchPages() {}

    /** One last page of {@code urns}. */
    static ScrollResult page(String... urns) {
      return new ScrollResult()
          .setEntities(
              new SearchEntityArray(
                  List.of(urns).stream()
                      .map(urn -> new SearchEntity().setEntity(UrnUtils.getUrn(urn)))
                      .toList()))
          .setNumEntities(urns.length)
          .setPageSize(urns.length)
          .setMetadata(new SearchResultMetadata());
    }
  }
}
