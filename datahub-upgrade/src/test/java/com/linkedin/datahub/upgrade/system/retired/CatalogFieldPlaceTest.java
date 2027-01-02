package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.structured.StructuredPropertyDefinition;
import java.util.List;
import org.testng.annotations.Test;

public class CatalogFieldPlaceTest {

  private static final ReferenceCatalog CATALOG =
      ReferenceCatalog.load(GraphEdgeReferenceLookupTest.OP_CONTEXT.getEntityRegistry());
  private static final String USER_INFO = "corpUserEditableInfo";
  private static final String PROPERTY = "propertyDefinition";
  private static final String SEARCH_TEMPLATE = "searchTemplateProperties";
  private static final String VIEW = "dataHubViewInfo";
  private static final String HIVE = "urn:li:dataPlatform:hive";

  /** A Strip field loses the type's urns; the rest of the aspect stays. */
  @Test
  public void testStripsTheTypeFromAStripField() {
    StoredRows rows = new StoredRows();
    String user = urnWith(USER_INFO, "u1");
    rows.put(
        user,
        USER_INFO,
        "{\"aboutMe\":\"me\",\"informationSources\":[\"urn:li:oldThing:1\","
            + "\"urn:li:corpuser:a\"]}");
    CatalogFieldPlace place = place(rows, List.of());

    RetiredReferenceFindings findings = find(place);

    assertEquals(findings.found(), 1);
    assertEquals(
        findings.samples(), List.of(new Sample(user, USER_INFO + ".informationSources/*")));
    rows.remove(place, StoredRows.run());
    assertTrue(
        rows.get(user, USER_INFO).contains("\"informationSources\":[\"urn:li:corpuser:a\"]"));
  }

  /**
   * A Strip-if-others-remain list loses the type's urn while another entry stays, and is left as it
   * is when the type's urns are all it holds: an empty list would widen the definition.
   */
  @Test
  public void testStripsAListOnlyWhileAnotherEntryRemains() {
    StoredRows rows = new StoredRows();
    String withOthers = urnWith(PROPERTY, "p1");
    String onlyType = urnWith(PROPERTY, "p2");
    rows.put(withOthers, PROPERTY, definition("\"urn:li:oldThing:1\",\"" + HIVE + "\""));
    rows.put(onlyType, PROPERTY, definition("\"urn:li:oldThing:1\""));
    CatalogFieldPlace place = place(rows, List.of());

    RetiredReferenceFindings findings = find(place);

    assertEquals(findings.found(), 1);
    assertEquals(findings.samples().get(0).urn(), withOthers);
    assertEquals(findings.kept().found(), 1);
    assertEquals(findings.kept().samples().get(0).urn(), onlyType);
    rows.remove(place, StoredRows.run());
    assertEquals(
        RecordUtils.toRecordTemplate(
                StructuredPropertyDefinition.class, rows.get(withOthers, PROPERTY))
            .getAllowedPlatforms(),
        List.of(UrnUtils.getUrn(HIVE)));
    assertEquals(rows.get(onlyType, PROPERTY), definition("\"urn:li:oldThing:1\""));
  }

  /**
   * A field with a Support rule, a type name and a urn that nests one of the type are left for
   * support, and so is the rest of an aspect that holds one of them.
   */
  @Test
  public void testLeavesSupportFieldsTypeNamesAndNestedUrns() {
    StoredRows rows = new StoredRows();
    String template = urnWith(SEARCH_TEMPLATE, "t1");
    String user = urnWith(USER_INFO, "u1");
    rows.put(template, SEARCH_TEMPLATE, "{\"scope\":{\"entityTypes\":[\"OLDTHING\"]}}");
    rows.put(
        user,
        USER_INFO,
        "{\"informationSources\":[\"urn:li:oldThing:1\","
            + "\"urn:li:dataset:(urn:li:oldThing:1,name,PROD)\"]}");
    CatalogFieldPlace place = place(rows, List.of());

    RetiredReferenceFindings findings = find(place);

    assertEquals(findings.found(), 0);
    assertEquals(findings.kept().found(), 2);
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());
    assertEquals(writer.writes, List.of());
  }

  /** Stop fields are the catalog lookup's, and fields another lookup covers are its. */
  @Test
  public void testLeavesStopFieldsAndCoveredFields() {
    StoredRows rows = new StoredRows();
    rows.put(
        urnWith(VIEW, "v1"),
        VIEW,
        "{\"created\":{\"time\":0,\"actor\":\"urn:li:corpuser:a\","
            + "\"impersonator\":\"urn:li:oldThing:1\"}}");
    rows.put(
        urnWith(USER_INFO, "u1"), USER_INFO, "{\"informationSources\":[\"urn:li:oldThing:1\"]}");
    RetiredReferenceLookup other = mock(RetiredReferenceLookup.class);
    when(other.id()).thenReturn("users");
    when(other.coveredFields())
        .thenReturn(List.of(CoveredField.field(USER_INFO, "/informationSources")));
    CatalogFieldPlace place = place(rows, List.of(other));

    RetiredReferenceFindings findings = find(place);

    assertEquals(findings.found(), 0);
    assertEquals(findings.kept().found(), 0);
  }

  private static RetiredReferenceFindings find(CatalogFieldPlace place) {
    return new PlaceReferenceLookup(place, "catalog fields").find(StoredRows.run());
  }

  private static CatalogFieldPlace place(StoredRows rows, List<RetiredReferenceLookup> others) {
    return new CatalogFieldPlace(CATALOG, rows.aspectDao, () -> others);
  }

  private static String definition(String allowedPlatforms) {
    return "{\"qualifiedName\":\"p\",\"valueType\":\"urn:li:dataType:datahub.string\","
        + "\"entityTypes\":[\"urn:li:entityType:datahub.dataset\"],\"allowedPlatforms\":["
        + allowedPlatforms
        + "]}";
  }

  /** A urn of the first entity type, by name, that has {@code aspect}. */
  private static String urnWith(String aspect, String id) {
    String entityName =
        GraphEdgeReferenceLookupTest.OP_CONTEXT
            .getEntityRegistry()
            .getEntitySpecs()
            .values()
            .stream()
            .filter(spec -> Boolean.TRUE.equals(spec.hasAspect(aspect)))
            .map(EntitySpec::getName)
            .sorted()
            .findFirst()
            .orElseThrow();
    return "urn:li:" + entityName + ":" + id;
  }
}
