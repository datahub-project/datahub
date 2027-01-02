package com.linkedin.metadata.timeseries.elastic;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;

import com.linkedin.common.WindowDuration;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringArrayArray;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.timeseries.AggregationSpec;
import com.linkedin.timeseries.AggregationType;
import com.linkedin.timeseries.CalendarInterval;
import com.linkedin.timeseries.GenericTable;
import com.linkedin.timeseries.GroupingBucket;
import com.linkedin.timeseries.GroupingBucketType;
import com.linkedin.usage.UsageQueryResult;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import org.testng.annotations.Test;

public class UsageServiceUtilTest {

  @Test
  public void testLatestAggSpec() {
    AggregationSpec spec = UsageServiceUtil.latestAggSpec(UsageServiceUtil.FIELD_TOTAL_SQL_QUERIES);
    assertEquals(spec.getAggregationType(), AggregationType.LATEST);
    assertEquals(spec.getFieldPath(), UsageServiceUtil.FIELD_TOTAL_SQL_QUERIES);
  }

  @Test
  public void testSumAggSpec() {
    AggregationSpec spec = UsageServiceUtil.sumAggSpec(UsageServiceUtil.FIELD_USER_COUNTS_COUNT);
    assertEquals(spec.getAggregationType(), AggregationType.SUM);
    assertEquals(spec.getFieldPath(), UsageServiceUtil.FIELD_USER_COUNTS_COUNT);
  }

  @Test
  public void testUsageTimestampBucket() {
    GroupingBucket bucket =
        UsageServiceUtil.usageTimestampBucket(WindowDuration.DAY, "America/Los_Angeles");
    assertEquals(bucket.getType(), GroupingBucketType.DATE_GROUPING_BUCKET);
    assertEquals(bucket.getKey(), Constants.ES_FIELD_TIMESTAMP);
    assertEquals(bucket.getTimeWindowSize().getUnit(), CalendarInterval.DAY);
    assertEquals(bucket.getTimeWindowSize().getMultiple().intValue(), 1);
    assertEquals(bucket.getTimeZone(), "America/Los_Angeles");
  }

  @Test
  public void testUsageTimestampBucketNullTimeZoneOmitted() {
    // Null time zone is set with IGNORE_NULL, so the field is left unset rather than null-valued.
    GroupingBucket bucket = UsageServiceUtil.usageTimestampBucket(WindowDuration.HOUR, null);
    assertEquals(bucket.getTimeWindowSize().getUnit(), CalendarInterval.HOUR);
    assertNull(bucket.getTimeZone());
  }

  @Test
  public void testUserCountsGroupingBucket() {
    GroupingBucket bucket = UsageServiceUtil.userCountsGroupingBucket();
    assertEquals(bucket.getType(), GroupingBucketType.STRING_GROUPING_BUCKET);
    assertEquals(bucket.getKey(), UsageServiceUtil.FIELD_USER_COUNTS_USER);
  }

  @Test
  public void testQueryCannotDeduplicateDailyCountsWithoutUsers() {
    UsageQueryResult result = query("4", "3", new StringArrayArray());

    assertEquals(result.getBuckets().get(0).getMetrics().getUniqueUserCount().intValue(), 4);
    assertEquals(result.getBuckets().get(1).getMetrics().getUniqueUserCount().intValue(), 3);
    assertEquals(result.getAggregations().getTotalSqlQueries().intValue(), 52);
    assertEquals(result.getAggregations().getUsers().size(), 0);
    assertFalse(result.getAggregations().hasUniqueUserCount());
  }

  @Test
  public void testQueryPreservesZeroAndGroupedUserCounts() {
    assertEquals(
        query("0", "0", new StringArrayArray()).getAggregations().getUniqueUserCount().intValue(),
        0);
    StringArrayArray users =
        new StringArrayArray(new StringArray("urn:li:corpuser:x", "52", Constants.ES_NULL_VALUE));
    assertEquals(query("1", "1", users).getAggregations().getUniqueUserCount().intValue(), 1);
  }

  private static UsageQueryResult query(String firstDay, String secondDay, StringArrayArray users) {
    TimeseriesAspectService service = mock(TimeseriesAspectService.class);
    StringArrayArray days =
        new StringArrayArray(
            new StringArray("0", firstDay, "30", Constants.ES_NULL_VALUE),
            new StringArray("86400000", secondDay, "22", Constants.ES_NULL_VALUE));
    when(service.getAggregatedStats(any(), any(), any(), any(), any(), any()))
        .thenReturn(
            new GenericTable().setRows(days),
            new GenericTable().setRows(users),
            new GenericTable().setRows(new StringArrayArray()));
    return UsageServiceUtil.query(
        TestOperationContexts.systemContextNoSearchAuthorization(),
        service,
        "urn:li:dataset:(urn:li:dataPlatform:test,a,PROD)",
        WindowDuration.DAY,
        0L,
        172799999L,
        null,
        null);
  }
}
