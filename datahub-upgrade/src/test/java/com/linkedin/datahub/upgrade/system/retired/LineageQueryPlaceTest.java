package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.datajob.DataJobInputOutput;
import com.linkedin.dataset.UpstreamLineage;
import java.util.List;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LineageQueryPlaceTest {

  private static final String UPSTREAM_LINEAGE = "upstreamLineage";
  private static final String INPUT_OUTPUT = "dataJobInputOutput";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String OTHER = "urn:li:dataset:(urn:li:dataPlatform:hive,b,PROD)";
  private static final String UPSTREAM = "urn:li:dataset:(urn:li:dataPlatform:hive,u,PROD)";
  private static final String JOB = "urn:li:dataJob:(urn:li:dataFlow:(airflow,f,PROD),t)";

  private StoredRows rows;
  private LineageQueryPlace place;

  @BeforeMethod
  public void setup() {
    rows = new StoredRows();
    place = new LineageQueryPlace(rows.aspectDao);
    rows.put(
        DATASET,
        UPSTREAM_LINEAGE,
        "{\"upstreams\":["
            + upstream("urn:li:oldThing:q")
            + "],\"fineGrainedLineages\":["
            + fineGrained("urn:li:oldThing:q")
            + "]}");
    // The query is of another type: nothing to remove.
    rows.put(OTHER, UPSTREAM_LINEAGE, "{\"upstreams\":[" + upstream("urn:li:query:kept") + "]}");
    rows.put(
        JOB,
        INPUT_OUTPUT,
        "{\"inputDatasets\":[],\"outputDatasets\":[],\"fineGrainedLineages\":["
            + fineGrained("urn:li:oldThing:q2")
            + "]}");
  }

  @Test
  public void testLookupCountsTheUpstreamsAndTheJobsThatNameAQueryOfTheType() {
    RetiredReferenceFindings findings = lookup().find(StoredRows.run());

    assertEquals(findings.found(), 2);
    assertEquals(
        findings.samples(),
        List.of(
            new Sample(
                DATASET,
                "upstreamLineage.upstreams.query, upstreamLineage.fineGrainedLineages.query"),
            new Sample(JOB, "dataJobInputOutput.fineGrainedLineages.query")));
  }

  @Test
  public void testUnsetsTheQueryAndKeepsTheLineage() {
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());

    assertEquals(
        writer.writes, List.of(DATASET + " " + UPSTREAM_LINEAGE, JOB + " " + INPUT_OUTPUT));
    UpstreamLineage lineage =
        RecordUtils.toRecordTemplate(UpstreamLineage.class, rows.get(DATASET, UPSTREAM_LINEAGE));
    assertEquals(lineage.getUpstreams().size(), 1);
    assertFalse(lineage.getUpstreams().get(0).hasQuery());
    assertEquals(lineage.getUpstreams().get(0).getDataset().toString(), UPSTREAM);
    assertFalse(lineage.getFineGrainedLineages().get(0).hasQuery());
    DataJobInputOutput job =
        RecordUtils.toRecordTemplate(DataJobInputOutput.class, rows.get(JOB, INPUT_OUTPUT));
    assertFalse(job.getFineGrainedLineages().get(0).hasQuery());
    assertTrue(
        RecordUtils.toRecordTemplate(UpstreamLineage.class, rows.get(OTHER, UPSTREAM_LINEAGE))
            .getUpstreams()
            .get(0)
            .hasQuery());
  }

  @Test
  public void testFindsAQueryOnlyAFineGrainedLineageNames() {
    // Its upstream names no query, so no edge has a via of the type.
    rows.put(
        OTHER,
        UPSTREAM_LINEAGE,
        "{\"upstreams\":["
            + upstream("urn:li:query:kept")
            + "],\"fineGrainedLineages\":["
            + fineGrained("urn:li:oldThing:fg")
            + "]}");

    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());

    assertTrue(writer.writes.contains(OTHER + " " + UPSTREAM_LINEAGE));
    UpstreamLineage lineage =
        RecordUtils.toRecordTemplate(UpstreamLineage.class, rows.get(OTHER, UPSTREAM_LINEAGE));
    assertFalse(lineage.getFineGrainedLineages().get(0).hasQuery());
    assertTrue(lineage.getUpstreams().get(0).hasQuery());
  }

  @Test
  public void testLeavesAQueryThatNestsAUrnOfTheType() {
    rows.put(
        OTHER,
        UPSTREAM_LINEAGE,
        "{\"upstreams\":[" + upstream("urn:li:schemaField:(urn:li:oldThing:x,col)") + "]}");
    RetiredTombstoneRun run = StoredRows.run();

    RetiredReferenceFindings findings = lookup().find(run);

    assertEquals(findings.kept().found(), 1);
    assertEquals(
        findings.kept().samples(), List.of(new Sample(OTHER, "upstreamLineage.upstreams.query")));
    assertEquals(
        run.getReport().get("lineageQueriesKept.reason.0"),
        OTHER + " " + UPSTREAM_LINEAGE + ": " + RetiredUrnStrip.NESTED_REASON);
    StoredRows.FakeWriter writer = rows.remove(place, StoredRows.run());
    assertFalse(writer.writes.contains(OTHER + " " + UPSTREAM_LINEAGE));
  }

  private PlaceReferenceLookup lookup() {
    return new PlaceReferenceLookup(place, "lineage's query urns");
  }

  private static String upstream(String query) {
    return "{\"auditStamp\":{\"time\":0,\"actor\":\"urn:li:corpuser:a\"},\"dataset\":\""
        + UPSTREAM
        + "\",\"type\":\"TRANSFORMED\",\"query\":\""
        + query
        + "\"}";
  }

  private static String fineGrained(String query) {
    return "{\"upstreamType\":\"FIELD_SET\",\"downstreamType\":\"FIELD\",\"query\":\""
        + query
        + "\"}";
  }
}
