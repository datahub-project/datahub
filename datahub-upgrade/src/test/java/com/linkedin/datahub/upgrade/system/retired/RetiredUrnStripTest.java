package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.Siblings;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.container.Container;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.system.retired.RetiredUrnStrip.Removal;
import com.linkedin.glossary.GlossaryTermInfo;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class RetiredUrnStripTest {

  private static final String TYPE = "oldThing";

  /** An optional record with a required urn, a map of urns, and a union in a required field. */
  private static final RecordDataSchema HOLDER =
      (RecordDataSchema)
          DataTemplateUtil.parseSchema(
              "{\"type\":\"record\",\"name\":\"Holder\",\"namespace\":\"test\",\"fields\":["
                  + "{\"name\":\"scope\",\"optional\":true,\"type\":{\"type\":\"record\","
                  + "\"name\":\"Scope\",\"fields\":[{\"name\":\"entity\",\"type\":\"string\"},"
                  + "{\"name\":\"note\",\"type\":\"string\",\"optional\":true}]}},"
                  + "{\"name\":\"byName\",\"optional\":true,\"type\":{\"type\":\"map\","
                  + "\"values\":\"string\"}},"
                  + "{\"name\":\"target\",\"type\":[\"string\",\"int\"]},"
                  + "{\"name\":\"required\",\"type\":\"string\"}]}");

  @Test
  public void testRemovesTheListElementThatHoldsTheUrn() {
    Ownership ownership =
        new Ownership()
            .setOwners(
                new OwnerArray(
                    owner("urn:li:oldThing:a"),
                    owner("urn:li:corpuser:kept"),
                    // The type matches without regard to case.
                    owner("urn:li:oldthing:b")));

    assertTrue(edit("/owners/*/owner").apply(ownership));

    assertEquals(ownership.getOwners().size(), 1);
    assertEquals(ownership.getOwners().get(0).getOwner().toString(), "urn:li:corpuser:kept");
    assertEquals(
        RetiredUrnStrip.removalAt(
            ownership.schema(), RetiredUrnStrip.components("/owners/*/owner")),
        Removal.ELEMENT);
  }

  @Test
  public void testRemovesAUrnFromAListAndMayLeaveItEmpty() {
    Siblings siblings =
        new Siblings()
            .setPrimary(true)
            .setSiblings(new UrnArray(UrnUtils.getUrn("urn:li:oldThing:a")));

    assertTrue(edit("/siblings/*").apply(siblings));

    assertTrue(siblings.getSiblings().isEmpty());
  }

  @Test
  public void testUnsetsAnOptionalField() {
    GlossaryTermInfo info = new GlossaryTermInfo().setDefinition("d").setTermSource("INTERNAL");
    info.data().put("parentNode", "urn:li:oldThing:a");

    assertTrue(edit("/parentNode").apply(info));

    assertFalse(info.data().containsKey("parentNode"));
    assertEquals(
        RetiredUrnStrip.removalAt(info.schema(), List.of("parentNode")), Removal.OPTIONAL_FIELD);
  }

  @Test
  public void testARequiredFieldCanOnlyGoWithTheAspect() {
    Container container = new Container().setContainer(UrnUtils.getUrn("urn:li:oldThing:a"));

    assertEquals(RetiredUrnStrip.removalAt(container.schema(), List.of("container")), Removal.NONE);
    expectThrows(IllegalStateException.class, () -> edit("/container").apply(container));
    assertEquals(container.getContainer().toString(), "urn:li:oldThing:a");

    Container other = new Container().setContainer(UrnUtils.getUrn("urn:li:container:c"));
    assertFalse(edit("/container").apply(other));
  }

  @Test
  public void testUnsetsTheOptionalRecordAboveARequiredUrn() {
    RecordTemplate holder =
        holder(
            Map.of(
                "scope",
                new DataMap(Map.of("entity", "urn:li:oldThing:a", "note", "n")),
                "required",
                "x"));

    assertEquals(
        RetiredUrnStrip.removalAt(HOLDER, List.of("scope", "entity")), Removal.OPTIONAL_FIELD);
    assertTrue(edit("/scope/entity").apply(holder));
    assertFalse(holder.data().containsKey("scope"));
  }

  @Test
  public void testRemovesAMapEntry() {
    RecordTemplate holder =
        holder(
            Map.of(
                "byName",
                new DataMap(Map.of("a", "urn:li:oldThing:a", "b", "urn:li:dataset:b")),
                "required",
                "x"));

    assertEquals(RetiredUrnStrip.removalAt(HOLDER, List.of("byName", "*")), Removal.ELEMENT);
    assertTrue(edit("/byName/*").apply(holder));
    assertEquals(holder.data().getDataMap("byName"), new DataMap(Map.of("b", "urn:li:dataset:b")));
  }

  @Test
  public void testAUnionInARequiredFieldCanOnlyGoWithTheAspect() {
    RecordTemplate holder =
        holder(
            Map.of("target", new DataMap(Map.of("string", "urn:li:oldThing:a")), "required", "x"));

    assertEquals(RetiredUrnStrip.removalAt(HOLDER, List.of("target", "string")), Removal.NONE);
    expectThrows(IllegalStateException.class, () -> edit("/target/string").apply(holder));
    assertEquals(
        RetiredUrnStrip.removalAt(HOLDER, List.of("target", "noSuchMember")), Removal.NONE);
    assertEquals(RetiredUrnStrip.removalAt(HOLDER, List.of("noSuchField")), Removal.NONE);
    assertEquals(RetiredUrnStrip.removalAt(HOLDER, List.of("required", "*")), Removal.NONE);
  }

  @Test
  public void testLeavesOtherValuesAndIsIdempotent() {
    Siblings siblings =
        new Siblings()
            .setPrimary(true)
            .setSiblings(
                new UrnArray(
                    UrnUtils.getUrn("urn:li:dataset:a"), UrnUtils.getUrn("urn:li:oldThing:b")));
    siblings.data().getDataList("siblings").add("not a urn");

    assertTrue(edit("/siblings/*", "/noSuchField").apply(siblings));
    assertFalse(edit("/siblings/*").apply(siblings));

    assertEquals(
        siblings.data().getDataList("siblings"),
        new DataList(List.of("urn:li:dataset:a", "not a urn")));
  }

  @Test
  public void testFindsTheUrnsOfTheTypeAtAPath() {
    Ownership ownership =
        new Ownership()
            .setOwners(new OwnerArray(owner("urn:li:oldThing:a"), owner("urn:li:corpuser:kept")));

    assertEquals(
        RetiredUrnStrip.urnsOfType(ownership, List.of("owners", "*", "owner"), TYPE),
        List.of("urn:li:oldThing:a"));
    assertTrue(RetiredUrnStrip.urnsOfType(ownership, List.of("noSuchField"), TYPE).isEmpty());
    assertFalse(RetiredUrnStrip.isOfType("not a urn", TYPE));
  }

  private static RetiredReferenceRemover.Edit edit(String... paths) {
    return RetiredUrnStrip.edit(TYPE, List.of(paths));
  }

  private static Owner owner(String urn) {
    return new Owner().setOwner(UrnUtils.getUrn(urn)).setType(OwnershipType.TECHNICAL_OWNER);
  }

  private static RecordTemplate holder(Map<String, Object> data) {
    return new RecordTemplate(new DataMap(data), HOLDER) {};
  }
}
