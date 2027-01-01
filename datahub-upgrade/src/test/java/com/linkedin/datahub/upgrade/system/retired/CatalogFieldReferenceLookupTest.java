package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.utils.retired.ReferenceField;
import com.linkedin.metadata.utils.retired.ReferenceLookup;
import com.linkedin.metadata.utils.retired.ReferenceRule;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class CatalogFieldReferenceLookupTest {

  private static final ReferenceCatalog CATALOG =
      ReferenceCatalog.load(GraphEdgeReferenceLookupTest.OP_CONTEXT.getEntityRegistry());
  private static final String USER_INFO = "corpUserEditableInfo";
  private static final String TEST = "testInfo";
  private static final String VIEW = "dataHubViewInfo";

  /**
   * A urn field and a type-name field with a Stop rule that no lookup covers: each reference stops
   * the tombstone, and its sample names the page where an admin deletes the record. A field with
   * another rule is the catalog place's.
   */
  @Test
  public void testFindsReferencesInStopFieldsNoLookupCovers() {
    StoredRows stored = new StoredRows();
    String impersonated = urnWith(VIEW, "v1");
    String view = urnWith(VIEW, "v2");
    stored.put(impersonated, VIEW, impersonatedBy("urn:li:oldThing:1"));
    stored.put(view, VIEW, "{\"definition\":{\"entityTypes\":[\"OLDTHING\"]}}");
    stored.put(urnWith(VIEW, "v3"), VIEW, impersonatedBy("urn:li:chart:c"));
    stored.put(
        urnWith(USER_INFO, "u1"), USER_INFO, "{\"informationSources\":[\"urn:li:oldThing:1\"]}");

    RetiredReferenceFindings findings = lookup(stored, List.of()).find(StoredRows.run());

    assertEquals(findings.found(), 2);
    assertEquals(findings.failed(), 0);
    assertTrue(
        findings
            .samples()
            .contains(
                new RetiredReferenceFindings.Sample(
                    impersonated, VIEW + ".created/impersonator (delete in Settings > Views)")));
    assertTrue(
        findings
            .samples()
            .contains(
                new RetiredReferenceFindings.Sample(
                    view, VIEW + ".definition/entityTypes/* (delete in Settings > Views)")));
  }

  /** A field another lookup covers is left to it. */
  @Test
  public void testLeavesCoveredFields() {
    StoredRows stored = new StoredRows();
    stored.put(urnWith(VIEW, "v1"), VIEW, impersonatedBy("urn:li:oldThing:1"));
    RetiredReferenceLookup other = mock(RetiredReferenceLookup.class);
    when(other.coveredFields()).thenReturn(List.of(CoveredField.field(VIEW, "/created")));

    RetiredReferenceFindings findings = lookup(stored, List.of(other)).find(StoredRows.run());

    assertEquals(findings.found(), 0);
  }

  @Test
  public void testCountsAndNamesAnUnreadableRowAsFailed() {
    StoredRows stored = new StoredRows();
    String test = urnWith(TEST, "t1");
    stored.put(test, TEST, "{\"x\":\"urn:li:oldThing:1\"");
    RetiredTombstoneRun run = StoredRows.run();

    RetiredReferenceFindings findings = lookup(stored, List.of()).find(run);

    assertEquals(findings.found(), 0);
    assertEquals(findings.failed(), 1);
    assertEquals(run.getReport().get("catalogFields.unreadable.0"), test + " " + TEST);
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(run.getReport());
  }

  /** Only Stop fields that can hold the type and aren't graph edges. */
  @Test
  public void testFieldsToReadLeaveOutWhatOthersDecide() {
    EntityRegistry registry = GraphEdgeReferenceLookupTest.OP_CONTEXT.getEntityRegistry();
    Map<String, List<ReferenceField>> fields =
        lookup(new StoredRows(), List.of()).fieldsToRead(registry, "oldThing");

    assertFalse(fields.isEmpty());
    fields
        .values()
        .forEach(
            list ->
                list.forEach(
                    field -> {
                      assertFalse(field.lookup() == ReferenceLookup.EDGE, field.toString());
                      assertEquals(field.rule(), ReferenceRule.STOP, field.toString());
                      assertTrue(
                          field.canHold("oldThing")
                              || field.holds().stream()
                                  .anyMatch(
                                      held ->
                                          registry
                                              .findEntitySpec(held)
                                              .filter(RegistryKnowledge::keyCanNestUrn)
                                              .isPresent()),
                          field.toString());
                    }));
  }

  private static CatalogFieldReferenceLookup lookup(
      StoredRows stored, List<RetiredReferenceLookup> others) {
    return new CatalogFieldReferenceLookup(CATALOG, stored.aspectDao, () -> others);
  }

  /**
   * JSON that holds {@code value} at a catalog path of names and {@code *}, arrays for {@code *}.
   */
  private static String jsonAt(String path, String value) {
    Object node = value;
    String[] segments = path.substring(1).split("/");
    for (int i = segments.length - 1; i >= 0; i--) {
      node = segments[i].equals("*") ? List.of(node) : Map.of(segments[i], node);
    }
    try {
      return new ObjectMapper().writeValueAsString(node);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A view created by an admin on behalf of {@code impersonator}. */
  private static String impersonatedBy(String impersonator) {
    return "{\"created\":{\"time\":0,\"actor\":\"urn:li:corpuser:a\",\"impersonator\":\""
        + impersonator
        + "\"}}";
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
