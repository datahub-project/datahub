package com.linkedin.metadata.search.elasticsearch.query.request.v3;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.search.MatchedField;
import com.linkedin.metadata.search.MatchedFieldArray;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchHitMatches;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.Test;

public class HighlightCarryTest {

  @Test
  public void testOnlyTheFinalPageIsScanned() {
    AtomicInteger scans = new AtomicInteger();
    HighlightCarry.begin();
    try {
      HighlightCarry.stash(
          "urn:li:corpuser:kept",
          explain -> {
            scans.incrementAndGet();
            return SearchHitMatches.EMPTY;
          });
      HighlightCarry.stash(
          "urn:li:corpuser:discarded",
          explain -> {
            scans.incrementAndGet();
            return SearchHitMatches.EMPTY;
          });
      HighlightCarry.apply(
          List.of(new SearchEntity().setEntity(UrnUtils.getUrn("urn:li:corpuser:kept"))),
          false,
          Map.of());
      assertEquals(scans.get(), 1);
    } finally {
      HighlightCarry.clear();
    }
  }

  @Test
  public void testLateFetchRowsReadTheirDocumentSource() {
    HighlightCarry.DocumentKey fetched = new HighlightCarry.DocumentKey("index_a", "doc-1");
    HighlightCarry.DocumentKey missing = new HighlightCarry.DocumentKey("index_b", "doc-2");
    HighlightCarry.begin();
    try {
      HighlightCarry.stashLateFetch(
          "urn:li:corpuser:fetched",
          fetched,
          List.of("name", "description"),
          HighlightCarryTest::name);
      HighlightCarry.stashLateFetch(
          "urn:li:corpuser:missing", missing, List.of("name", "tags"), HighlightCarryTest::name);
      HighlightCarry.stashLateFetch(
          "urn:li:corpuser:discarded",
          new HighlightCarry.DocumentKey("index_a", "doc-3"),
          List.of("platform"),
          HighlightCarryTest::name);
      HighlightCarry.stash(
          "urn:li:corpuser:captured",
          explain ->
              new SearchHitMatches(
                  List.of(new MatchedField().setName("name").setValue("captured")), List.of()));
      SearchEntity fetchedRow = entity("urn:li:corpuser:fetched");
      SearchEntity missingRow = entity("urn:li:corpuser:missing");
      SearchEntity capturedRow = entity("urn:li:corpuser:captured");
      SearchEntity unstashedRow =
          entity("urn:li:corpuser:unstashed")
              .setMatchedFields(
                  new MatchedFieldArray(
                      List.of(new MatchedField().setName("urn").setValue("kept"))));
      List<SearchEntity> page = List.of(fetchedRow, missingRow, capturedRow, unstashedRow);

      HighlightCarry.LateFetch lateFetch = HighlightCarry.lateFetch(page);
      assertEquals(lateFetch.documents(), List.of(fetched, missing));
      assertEquals(lateFetch.paths(), List.of("name", "description", "tags"));

      HighlightCarry.apply(page, false, Map.of(fetched, Map.of("name", "orders")));
      assertEquals(fetchedRow.getMatchedFields().get(0).getValue(), "orders");
      assertEquals(missingRow.getMatchedFields().get(0).getValue(), "no source");
      assertEquals(capturedRow.getMatchedFields().get(0).getValue(), "captured");
      assertEquals(unstashedRow.getMatchedFields().get(0).getValue(), "kept");
    } finally {
      HighlightCarry.clear();
    }
  }

  @Test
  public void testAttemptScopeEndsWithItsTry() {
    HighlightCarry.begin();
    try {
      try (HighlightCarry.Attempt ignored = HighlightCarry.attempt(true)) {
        assertTrue(HighlightCarry.defersSource());
      }
      assertFalse(HighlightCarry.defersSource());
      assertTrue(HighlightCarry.lateFetch(List.of(entity("urn:li:corpuser:none"))).isEmpty());
    } finally {
      HighlightCarry.clear();
    }
    try (HighlightCarry.Attempt ignored = HighlightCarry.attempt(true)) {
      assertFalse(HighlightCarry.defersSource());
    }
  }

  private static SearchEntity entity(String urn) {
    return new SearchEntity().setEntity(UrnUtils.getUrn(urn));
  }

  private static SearchHitMatches name(Map<String, Object> source, Boolean explain) {
    Object value = source == null ? "no source" : source.get("name");
    return new SearchHitMatches(
        List.of(new MatchedField().setName("name").setValue(String.valueOf(value))), List.of());
  }

  @Test
  public void testStageFillDoesNotScanTheHighlightReporter() {
    AtomicInteger scans = new AtomicInteger();
    HighlightCarry.begin();
    try {
      HighlightCarry.stash(
          "urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)",
          explain -> {
            scans.incrementAndGet();
            return SearchHitMatches.EMPTY;
          });
      StageMatchedFields.stash(
          "urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)",
          Map.of("name", "orders"),
          new MatchedFields("orders", 3, Integer.MAX_VALUE, List.of(), Set.of()),
          Map.of());
      StageMatchedFields.fill(
          List.of(
              new SearchEntity()
                  .setEntity(
                      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)"))),
          List.of("name"));
      assertEquals(scans.get(), 0);
    } finally {
      HighlightCarry.clear();
    }
  }

  @Test
  public void testBeginClearsAPriorStageStash() {
    String urn = "urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)";
    HighlightCarry.begin();
    try {
      StageMatchedFields.stash(
          urn,
          Map.of("name", "orders"),
          new MatchedFields("orders", 3, Integer.MAX_VALUE, List.of(), Set.of()),
          Map.of());
      HighlightCarry.begin();
      SearchEntity hit = new SearchEntity().setEntity(UrnUtils.getUrn(urn));
      StageMatchedFields.fill(List.of(hit), List.of("name"));
      assertFalse(hit.hasMatchedFields());
    } finally {
      HighlightCarry.clear();
    }
  }
}
