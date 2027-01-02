package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceFindings.Sample;
import com.linkedin.datahub.upgrade.system.retired.UsageTopUserReferenceLookup.UsageAspect;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.timeseries.GenericTimeseriesDocument;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.timeseries.TimeseriesScrollResult;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class UsageTopUserReferenceLookupTest {

  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String OTHER = "urn:li:dataset:(urn:li:dataPlatform:hive,b,PROD)";
  private static final String USAGE = "datasetUsageStatistics";

  private TimeseriesAspectService timeseries;

  @BeforeMethod
  public void setup() {
    timeseries = mock(TimeseriesAspectService.class);
    when(timeseries.countByFilter(any(), eq("dataset"), eq(USAGE), any(Filter.class)))
        .thenReturn(3L);
    // A day's statistics per document: the same dataset comes back more than once.
    when(timeseries.scrollAspects(
            any(),
            eq("dataset"),
            eq(USAGE),
            any(Filter.class),
            anyList(),
            isNull(),
            any(),
            isNull(),
            isNull()))
        .thenReturn(
            TimeseriesScrollResult.builder()
                .numResults(3)
                .pageSize(3)
                .events(List.of())
                .documents(List.of(document(DATASET), document(DATASET), document(OTHER)))
                .build());
  }

  @Test
  public void testFindsTheUsageAspectsWithTopUsers() {
    List<UsageAspect> aspects = UsageTopUserReferenceLookup.usageAspects(StoredRows.run());

    assertTrue(
        aspects.containsAll(
            List.of(
                new UsageAspect("dataset", USAGE),
                new UsageAspect("chart", "chartUsageStatistics"),
                new UsageAspect("dashboard", "dashboardUsageStatistics"))));
  }

  @Test
  public void testCountsTheDocumentsAsLeftOnPurposeWithSamples() {
    RetiredTombstoneRun run = StoredRows.run();

    RetiredReferenceFindings findings = new UsageTopUserReferenceLookup(timeseries).find(run);

    assertEquals(findings.found(), 0);
    assertEquals(findings.skipped(), 3);
    assertNull(findings.kept());
    assertNull(findings.skipReason());
    assertEquals(
        findings.samples(),
        List.of(
            new Sample(DATASET, USAGE + ".userCounts.user"),
            new Sample(OTHER, USAGE + ".userCounts.user")));
    assertEquals(run.getReport().get("usageTopUsers." + USAGE), "3");
    assertEquals(run.getReport().get("usageTopUsers.chartUsageStatistics"), "0");
    ArgumentCaptor<Filter> filter = ArgumentCaptor.forClass(Filter.class);
    verify(timeseries).countByFilter(any(), eq("dataset"), eq(USAGE), filter.capture());
    Criterion criterion = filter.getValue().getOr().get(0).getAnd().get(0);
    assertEquals(criterion.getField(), "userCounts.user");
    assertEquals(criterion.getCondition(), Condition.START_WITH);
    assertEquals(criterion.getValues(), List.of("urn:li:oldThing:"));
    // An aspect with no such documents isn't sampled.
    verify(timeseries, never())
        .scrollAspects(any(), eq("chart"), any(), any(), anyList(), any(), any(), any(), any());
  }

  @Test
  public void testDoesntStopTheTombstone() {
    RetiredTombstoneRun run = StoredRows.run();

    Optional<String> skip =
        new RetiredReferenceLookupsCheck(
                "referenceLookups", List.of(new UsageTopUserReferenceLookup(timeseries)), Set.of())
            .skipReason(run);

    assertEquals(skip, Optional.empty());
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.usageTopUsers.skipped"), "3");
    assertEquals(report.get("count.usageTopUsers.found"), "0");
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(report);
  }

  /** It only reports, so an index it can't search is recorded and doesn't fail the tombstone. */
  @Test
  public void testAnAspectThatCannotBeCountedDoesNotFailTheTombstone() {
    when(timeseries.countByFilter(any(), eq("chart"), eq("chartUsageStatistics"), any()))
        .thenThrow(new IllegalStateException("index missing"));
    RetiredTombstoneRun run = StoredRows.run();

    Optional<String> skip =
        new RetiredReferenceLookupsCheck(
                "referenceLookups", List.of(new UsageTopUserReferenceLookup(timeseries)), Set.of())
            .skipReason(run);

    assertEquals(skip, Optional.empty());
    Map<String, String> report = run.getReport();
    assertTrue(report.get("usageTopUsers.chartUsageStatistics.error").contains("index missing"));
    assertEquals(report.get("count.usageTopUsers.skipped"), "3");
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(report);
  }

  @Test
  public void testACountStandsWhenItsSamplesCannotBeRead() {
    when(timeseries.scrollAspects(
            any(), eq("dataset"), eq(USAGE), any(), anyList(), any(), any(), any(), any()))
        .thenThrow(new IllegalStateException("scroll timed out"));
    RetiredTombstoneRun run = StoredRows.run();

    Optional<String> skip =
        new RetiredReferenceLookupsCheck(
                "referenceLookups", List.of(new UsageTopUserReferenceLookup(timeseries)), Set.of())
            .skipReason(run);

    assertEquals(skip, Optional.empty());
    Map<String, String> report = run.getReport();
    assertEquals(report.get("count.usageTopUsers.skipped"), "3");
    assertTrue(report.get("usageTopUsers." + USAGE + ".error").contains("scroll timed out"));
  }

  private static GenericTimeseriesDocument document(String urn) {
    return GenericTimeseriesDocument.builder().urn(urn).event(Map.of()).build();
  }
}
