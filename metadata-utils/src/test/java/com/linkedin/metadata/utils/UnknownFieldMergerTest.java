package com.linkedin.metadata.utils;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.util.List;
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
  public void testNullStoredReturnsZero() {
    StructuredPropertySettings request = new StructuredPropertySettings().setIsHidden(true);

    assertEquals(UnknownFieldMerger.merge(request, null), 0);
    assertEquals(request.data().size(), 1);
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
}
