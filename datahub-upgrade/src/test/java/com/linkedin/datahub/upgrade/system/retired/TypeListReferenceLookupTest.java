package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.run;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.DATASET_TYPE;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.OLD_THING_TYPE;
import static com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.runWithPending;
import static org.testng.Assert.assertEquals;

import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import com.linkedin.datahub.upgrade.system.retired.TypeListTestSupport.Rows;
import java.util.List;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class TypeListReferenceLookupTest {

  private static final String INFO = "propertyDefinition";
  private static final String EDITABLE = "urn:li:structuredProperty:editable";
  private static final String ONLY_TYPE = "urn:li:structuredProperty:onlyType";

  private Rows rows;
  private TypeListReferenceLookup lookup;

  @BeforeMethod
  public void setup() {
    rows = new Rows();
    rows.put(EDITABLE, INFO, property("\"" + DATASET_TYPE + "\",\"" + OLD_THING_TYPE + "\""))
        .put(ONLY_TYPE, INFO, property("\"" + OLD_THING_TYPE + "\""))
        .put("urn:li:structuredProperty:unrelated", INFO, property("\"" + DATASET_TYPE + "\""))
        .put("urn:li:structuredProperty:broken", INFO, "not json");
    lookup = new TypeListReferenceLookup(new StructuredPropertyTypeListPlace(rows.aspectDao));
  }

  @Test
  public void testFindsWhatThePlaceRemovesAndKeepsWhatItLeaves() {
    RetiredTombstoneRun run = run();

    RetiredReferenceFindings findings = lookup.find(run);

    assertEquals(lookup.id(), StructuredPropertyTypeListPlace.ID);
    assertEquals(lookup.level(), Level.WARN);
    assertEquals(findings.found(), 1);
    assertEquals(
        findings.samples(),
        List.of(
            new RetiredReferenceFindings.Sample(
                EDITABLE, StructuredPropertyTypeListPlace.ALLOWED_TYPES_FIELD)));
    assertEquals(findings.failed(), 1);
    assertEquals(findings.kept().found(), 1);
    assertEquals(findings.kept().samples().get(0).urn(), ONLY_TYPE);
    assertEquals(
        run.getReport().get("structuredPropertyTypesKept.reason.0"),
        ONLY_TYPE + " " + INFO + ": " + StructuredPropertyTypeListPlace.ALLOWED_TYPES_ONLY_REASON);
  }

  @Test
  public void testReadsPendingReferrersBackAndDoesNotCountThemTwice() {
    RetiredTombstoneRun run =
        runWithPending(StructuredPropertyTypeListPlace.ID, EDITABLE + " " + INFO, "not a referrer");

    RetiredReferenceFindings findings = lookup.find(run);

    assertEquals(findings.found(), 1);
    assertEquals(findings.kept().found(), 2);
    assertEquals(
        run.getReport().get("structuredPropertyTypesKept.reason.0"),
        "not a referrer: not <urn> <aspect>");
    assertEquals(
        run.getReport().get("structuredPropertyTypesKept.reason.1"),
        ONLY_TYPE + " " + INFO + ": " + StructuredPropertyTypeListPlace.ALLOWED_TYPES_ONLY_REASON);
  }

  private static String property(String allowedTypes) {
    return "{\"qualifiedName\":\"p\",\"valueType\":\"urn:li:dataType:datahub.urn\","
        + "\"entityTypes\":[\""
        + DATASET_TYPE
        + "\"],\"typeQualifier\":{\"allowedTypes\":["
        + allowedTypes
        + "]}}";
  }
}
