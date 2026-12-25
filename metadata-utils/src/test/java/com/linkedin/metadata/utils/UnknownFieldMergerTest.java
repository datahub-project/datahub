package com.linkedin.metadata.utils;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.mockStatic;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.UrnArray;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.ml.metadata.MLFeatureProperties;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.util.ArrayList;
import java.util.List;
import org.mockito.MockedStatic;
import org.testng.annotations.Test;

public class UnknownFieldMergerTest {

  private static final Urn PROPERTY_A = UrnUtils.getUrn("urn:li:structuredProperty:a");
  private static final Urn PROPERTY_B = UrnUtils.getUrn("urn:li:structuredProperty:b");
  private static final Urn ACTOR = UrnUtils.getUrn("urn:li:corpuser:test");

  // A record holding a union of two records, to check merging into union members.
  private static final RecordDataSchema UNION_HOLDER =
      (RecordDataSchema)
          DataTemplateUtil.parseSchema(
              "{\"type\":\"record\",\"name\":\"Holder\",\"namespace\":\"test\",\"fields\":["
                  + "{\"name\":\"u\",\"type\":["
                  + "{\"type\":\"record\",\"name\":\"First\",\"fields\":"
                  + "[{\"name\":\"x\",\"type\":\"string\"}]},"
                  + "{\"type\":\"record\",\"name\":\"Second\",\"fields\":"
                  + "[{\"name\":\"y\",\"type\":\"string\"}]}]}]}");

  // Maps, arrays of plain values, arrays of unions and arrays of maps, all over records.
  private static final RecordDataSchema COLLECTIONS =
      (RecordDataSchema)
          DataTemplateUtil.parseSchema(
              "{\"type\":\"record\",\"name\":\"Collections\",\"namespace\":\"test\",\"fields\":["
                  + "{\"name\":\"byKey\",\"type\":{\"type\":\"map\",\"values\":"
                  + "{\"type\":\"record\",\"name\":\"First\",\"fields\":"
                  + "[{\"name\":\"x\",\"type\":\"string\"}]}}},"
                  + "{\"name\":\"tags\",\"type\":{\"type\":\"array\",\"items\":\"string\"}},"
                  + "{\"name\":\"members\",\"type\":{\"type\":\"array\",\"items\":[\"First\","
                  + "{\"type\":\"record\",\"name\":\"Second\",\"fields\":"
                  + "[{\"name\":\"y\",\"type\":\"string\"}]}]}},"
                  + "{\"name\":\"maps\",\"type\":{\"type\":\"array\",\"items\":"
                  + "{\"type\":\"map\",\"values\":\"First\"}}}]}");

  @Test
  public void testTopLevelUnknownFieldKept() {
    StructuredPropertySettings stored =
        new StructuredPropertySettings().setShowInSearchFilters(true).setIsHidden(false);
    stored.data().put("badgeColorFromN", "#E5484D");
    StructuredPropertySettings request =
        new StructuredPropertySettings().setShowInSearchFilters(false).setIsHidden(false);

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 1);
    assertEquals(request.data().get("badgeColorFromN"), "#E5484D");
    assertFalse(request.isShowInSearchFilters());
  }

  @Test
  public void testNestedRecordUnknownFieldKept() {
    StructuredPropertyDefinition stored = definition();
    stored.getCreated().data().put("fromN", 1);
    StructuredPropertyDefinition request = definition().setDisplayName("renamed");

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 1);
    assertEquals(request.getCreated().data().get("fromN"), 1);
    assertEquals(request.getDisplayName(), "renamed");
  }

  @Test
  public void testRemovedRecordFieldNotResurrected() {
    StructuredPropertyDefinition stored =
        definition().setLastModified(new AuditStamp().setTime(1L).setActor(ACTOR));
    stored.getLastModified().data().put("fromN", 1);
    StructuredPropertyDefinition request = definition();

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 0);
    assertFalse(request.hasLastModified());
  }

  @Test
  public void testReplacedAuditStampLosesUnknownFields() {
    StructuredPropertyDefinition stored =
        definition().setLastModified(new AuditStamp().setTime(1L).setActor(ACTOR));
    stored.getLastModified().data().put("fromN", 1);
    StructuredPropertyDefinition request =
        definition()
            .setLastModified(
                new AuditStamp().setTime(2L).setActor(UrnUtils.getUrn("urn:li:corpuser:other")));

    assertEquals(UnknownFieldMerger.merge(request, stored), 0);
    assertNull(request.getLastModified().data().get("fromN"));
  }

  @Test
  public void testReplacedMetadataAttributionLosesUnknownFields() {
    MLFeatureProperties stored = featureVersion(1L, ACTOR);
    stored.getVersion().getMetadataAttribution().data().put("fromN", 1);

    MLFeatureProperties same = featureVersion(1L, ACTOR);
    assertEquals(UnknownFieldMerger.merge(same, stored), 1);
    assertEquals(same.getVersion().getMetadataAttribution().data().get("fromN"), 1);

    MLFeatureProperties replaced = featureVersion(2L, UrnUtils.getUrn("urn:li:corpuser:other"));
    assertEquals(UnknownFieldMerger.merge(replaced, stored), 0);
    assertNull(replaced.getVersion().getMetadataAttribution().data().get("fromN"));
  }

  @Test
  public void testUnchangedArrayElementKeepsUnknownFields() {
    StructuredPropertyValueAssignment storedA = assignment(PROPERTY_A, "x");
    storedA.data().put("provenanceFromN", "n");
    StructuredProperties stored = properties(storedA, assignment(PROPERTY_B, "y"));
    StructuredProperties request =
        properties(assignment(PROPERTY_B, "z"), assignment(PROPERTY_A, "x"));

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 1);
    assertNull(request.getProperties().get(0).data().get("provenanceFromN"));
    assertEquals(request.getProperties().get(1).data().get("provenanceFromN"), "n");
  }

  @Test
  public void testElementMatchesTheStoredElementHoldingUnknownFields() {
    // Two stored elements this version sees as equal; only the second holds a newer field. The
    // request keeps one of them, and it keeps that field.
    StructuredPropertyValueAssignment withField = assignment(PROPERTY_A, "x");
    withField.data().put("provenanceFromN", "n");
    StructuredProperties stored = properties(assignment(PROPERTY_A, "x"), withField);
    StructuredProperties request = properties(assignment(PROPERTY_A, "x"));

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 1);
    assertEquals(request.getProperties().get(0).data().get("provenanceFromN"), "n");
  }

  @Test
  public void testWideListMatchedWithoutComparingEveryPair() {
    // Every stored element holds a newer field. Comparing each request element with every stored
    // one costs n * n comparisons; it should stay near n.
    final int n = 500;
    final List<StructuredPropertyValueAssignment> stored = new ArrayList<>();
    final List<StructuredPropertyValueAssignment> edited = new ArrayList<>();
    final List<StructuredPropertyValueAssignment> reversed = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      final Urn property = UrnUtils.getUrn("urn:li:structuredProperty:p" + i);
      final StructuredPropertyValueAssignment withField = assignment(property, "x");
      withField.data().put("provenanceFromN", "n" + i);
      stored.add(withField);
      edited.add(assignment(property, "y"));
      reversed.add(0, assignment(property, "x"));
    }

    for (List<StructuredPropertyValueAssignment> elements : List.of(edited, reversed)) {
      final StructuredProperties request =
          properties(elements.toArray(new StructuredPropertyValueAssignment[0]));
      final int kept;
      try (MockedStatic<UnknownReferenceMerger> calls =
          mockStatic(UnknownReferenceMerger.class, CALLS_REAL_METHODS)) {
        kept =
            UnknownFieldMerger.merge(
                request, properties(stored.toArray(new StructuredPropertyValueAssignment[0])));
        calls.verify(() -> UnknownReferenceMerger.sameValue(any(), any()), atMost(20 * n));
      }
      if (elements == edited) {
        assertEquals(kept, 0);
      } else {
        assertEquals(kept, n);
        for (StructuredPropertyValueAssignment element : request.getProperties()) {
          assertEquals(
              element.data().get("provenanceFromN"),
              "n" + element.getPropertyUrn().getId().substring(1));
        }
      }
    }
  }

  @Test
  public void testChangedArrayElementLosesUnknownFields() {
    StructuredPropertyValueAssignment storedA = assignment(PROPERTY_A, "x");
    storedA.data().put("provenanceFromN", "n");
    StructuredProperties request = properties(assignment(PROPERTY_A, "x2"));

    int kept = UnknownFieldMerger.merge(request, properties(storedA));

    assertEquals(kept, 0);
    assertNull(request.getProperties().get(0).data().get("provenanceFromN"));
  }

  @Test
  public void testUnionWithSameMemberMerged() {
    DataMap storedMember = new DataMap(java.util.Map.of("x", "a", "fromN", "n"));
    RecordTemplate stored = holder(new DataMap(java.util.Map.of("test.First", storedMember)));
    DataMap requestMember = new DataMap(java.util.Map.of("x", "b"));
    RecordTemplate request = holder(new DataMap(java.util.Map.of("test.First", requestMember)));

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 1);
    assertEquals(requestMember.get("fromN"), "n");
    assertEquals(requestMember.get("x"), "b");
  }

  @Test
  public void testUnionWithDifferentMemberNotMerged() {
    DataMap storedMember = new DataMap(java.util.Map.of("x", "a", "fromN", "n"));
    RecordTemplate stored = holder(new DataMap(java.util.Map.of("test.First", storedMember)));
    DataMap requestMember = new DataMap(java.util.Map.of("y", "b"));
    RecordTemplate request = holder(new DataMap(java.util.Map.of("test.Second", requestMember)));

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 0);
    assertEquals(requestMember, new DataMap(java.util.Map.of("y", "b")));
  }

  @Test
  public void testMergingAgainTakesTheLatestStoredRow() {
    // A retried write merges into the same request again, against the row another writer stored
    // in between: its values replace the ones put back before, and fields it no longer holds go.
    StructuredPropertySettings request =
        new StructuredPropertySettings().setShowInSearchFilters(false).setIsHidden(false);
    StructuredPropertySettings first =
        new StructuredPropertySettings().setShowInSearchFilters(true).setIsHidden(false);
    first.data().put("badgeColorFromN", "#E5484D");
    UnknownFieldMerger.merge(request, first);

    StructuredPropertySettings second =
        new StructuredPropertySettings().setShowInSearchFilters(true).setIsHidden(false);
    second.data().put("badgeColorFromN", "#000000");
    assertEquals(UnknownFieldMerger.merge(request, second), 1);
    assertEquals(request.data().get("badgeColorFromN"), "#000000");

    assertEquals(UnknownFieldMerger.merge(request, null), 0);
    assertNull(request.data().get("badgeColorFromN"));
    assertFalse(request.isShowInSearchFilters());
  }

  @Test
  public void testMergingAgainDropsElementFieldsTheLatestRowLacks() {
    StructuredPropertyValueAssignment storedA = assignment(PROPERTY_A, "x");
    storedA.data().put("provenanceFromN", "n");
    StructuredProperties request = properties(assignment(PROPERTY_A, "x"));
    UnknownFieldMerger.merge(request, properties(storedA));

    assertEquals(UnknownFieldMerger.merge(request, properties(assignment(PROPERTY_A, "x"))), 0);
    assertNull(request.getProperties().get(0).data().get("provenanceFromN"));
  }

  @Test
  public void testNullStoredReturnsZero() {
    StructuredPropertySettings request = new StructuredPropertySettings().setIsHidden(true);

    assertEquals(UnknownFieldMerger.merge(request, null), 0);
    assertEquals(request.data().size(), 1);
  }

  @Test
  public void testMapValueKeepsUnknownFieldsOnlyUnderItsKey() {
    RecordTemplate stored =
        collections(
            map("kept", first("a", "n"), "removed", first("b", "n")), list(), list(), list());
    DataMap keptValue = first("a2", null);
    DataMap addedValue = first("c", null);
    RecordTemplate request =
        collections(map("kept", keptValue, "added", addedValue), list(), list(), list());

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 1);
    assertEquals(keptValue.get("fromN"), "n");
    assertEquals(keptValue.get("x"), "a2");
    assertNull(addedValue.get("fromN"));
    assertNull(((DataMap) request.data().get("byKey")).get("removed"));
  }

  @Test
  public void testArraysOfUnionsAndMapsMatchedByKnownContent() {
    RecordTemplate stored =
        collections(
            map(),
            list("t"),
            list(union("test.First", first("a", "n"))),
            list(map("k", first("a", "n"))));
    DataMap unionMember = first("a", null);
    DataMap mapValue = first("a", null);
    RecordTemplate request =
        collections(
            map(),
            list("t", "t2"),
            list(
                union("test.Second", new DataMap(java.util.Map.of("y", "b"))),
                union("test.First", unionMember)),
            list(map("k", mapValue)));

    int kept = UnknownFieldMerger.merge(request, stored);

    assertEquals(kept, 2);
    assertEquals(unionMember.get("fromN"), "n");
    assertEquals(mapValue.get("fromN"), "n");
    assertEquals(request.data().get("tags"), list("t", "t2"));
  }

  @Test
  public void testStoredWithoutUnknownFieldsLeavesRequestAsIs() throws Exception {
    RecordTemplate stored =
        collections(
            map("k", first("a", null)),
            list("t"),
            list(union("test.First", first("a", null))),
            list(map("k", first("a", null))));
    RecordTemplate request = collections(map("k", first("b", null)), list(), list(), list());
    DataMap before = request.data().copy();

    assertEquals(UnknownFieldMerger.merge(request, stored), 0);
    assertEquals(request.data(), before);
  }

  private static StructuredPropertyDefinition definition() {
    return new StructuredPropertyDefinition()
        .setQualifiedName("test")
        .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))
        .setEntityTypes(new UrnArray())
        .setCreated(new AuditStamp().setTime(0L).setActor(ACTOR));
  }

  private static StructuredPropertyValueAssignment assignment(Urn propertyUrn, String value) {
    return new StructuredPropertyValueAssignment()
        .setPropertyUrn(propertyUrn)
        .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(value)));
  }

  private static StructuredProperties properties(StructuredPropertyValueAssignment... assignments) {
    return new StructuredProperties()
        .setProperties(new StructuredPropertyValueAssignmentArray(List.of(assignments)));
  }

  private static RecordTemplate holder(DataMap union) {
    DataMap data = new DataMap();
    data.put("u", union);
    return new RecordTemplate(data, UNION_HOLDER) {};
  }

  private static RecordTemplate collections(
      DataMap byKey, DataList tags, DataList members, DataList maps) {
    DataMap data = new DataMap();
    data.put("byKey", byKey);
    data.put("tags", tags);
    data.put("members", members);
    data.put("maps", maps);
    return new RecordTemplate(data, COLLECTIONS) {};
  }

  /** A {@code First} record; {@code fromN}, if not null, is a field this schema doesn't define. */
  private static DataMap first(String x, String fromN) {
    DataMap record = new DataMap();
    record.put("x", x);
    if (fromN != null) {
      record.put("fromN", fromN);
    }
    return record;
  }

  private static DataMap union(String member, DataMap value) {
    DataMap union = new DataMap();
    union.put(member, value);
    return union;
  }

  private static DataMap map(Object... keysAndValues) {
    DataMap map = new DataMap();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      map.put((String) keysAndValues[i], keysAndValues[i + 1]);
    }
    return map;
  }

  private static DataList list(Object... values) {
    DataList list = new DataList();
    for (Object value : values) {
      list.add(value);
    }
    return list;
  }

  private static MLFeatureProperties featureVersion(long time, Urn actor) {
    return new MLFeatureProperties()
        .setVersion(
            new VersionTag()
                .setVersionTag("v1")
                .setMetadataAttribution(new MetadataAttribution().setTime(time).setActor(actor)));
  }
}
