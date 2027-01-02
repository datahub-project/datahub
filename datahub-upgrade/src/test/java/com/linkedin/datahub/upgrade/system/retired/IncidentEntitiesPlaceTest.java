package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.incident.IncidentInfo;
import java.util.List;
import org.testng.annotations.Test;

public class IncidentEntitiesPlaceTest {

  private static final String ASPECT = "incidentInfo";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String MIXED = "urn:li:incident:mixed";
  private static final String ONLY = "urn:li:incident:only";

  /**
   * An incident also on an entity of another type loses the type's urn and stays on the other one;
   * one only on the type is left to the incident lookup, which deletes it.
   */
  @Test
  public void testRemovesTheTypeFromIncidentsAlsoOnAnotherEntity() {
    StoredRows rows = new StoredRows();
    rows.put(MIXED, ASPECT, incident("urn:li:oldThing:1", DATASET));
    rows.put(ONLY, ASPECT, incident("urn:li:oldThing:2"));
    rows.put("urn:li:incident:other", ASPECT, incident(DATASET));
    IncidentEntitiesPlace place = new IncidentEntitiesPlace(rows.aspectDao);

    RetiredReferenceFindings findings =
        new PlaceReferenceLookup(place, "incidents").find(StoredRows.run());

    assertEquals(findings.found(), 1);
    assertEquals(findings.samples(), List.of(new Sample(MIXED, "incidentInfo.entities")));
    assertEquals(findings.kept().found(), 0);
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());
    assertEquals(writer.writes, List.of(MIXED + " " + ASPECT));
    assertEquals(
        RecordUtils.toRecordTemplate(IncidentInfo.class, rows.get(MIXED, ASPECT)).getEntities(),
        List.of(UrnUtils.getUrn(DATASET)));
    assertEquals(rows.get(ONLY, ASPECT), incident("urn:li:oldThing:2"));
  }

  /** The edit removes only urns of the type, so an incident on a schema field of it stays. */
  @Test
  public void testLeavesAnIncidentOnASchemaFieldOfTheTypeAndAnotherEntity() {
    StoredRows rows = new StoredRows();
    rows.put(MIXED, ASPECT, incident("urn:li:schemaField:(urn:li:oldThing:1,col)", DATASET));
    IncidentEntitiesPlace place = new IncidentEntitiesPlace(rows.aspectDao);

    RetiredReferenceFindings findings =
        new PlaceReferenceLookup(place, "incidents").find(StoredRows.run());

    assertEquals(findings.found(), 0);
    assertEquals(findings.kept().found(), 1);
  }

  private static String incident(String... entities) {
    return "{\"type\":\"OPERATIONAL\",\"entities\":[\""
        + String.join("\",\"", entities)
        + "\"],\"status\":{\"state\":\"ACTIVE\",\"lastUpdated\":{\"time\":0,"
        + "\"actor\":\"urn:li:corpuser:a\"}},\"created\":{\"time\":0,\"actor\":\"urn:li:corpuser:a\"}}";
  }
}
