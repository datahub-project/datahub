package com.linkedin.metadata.timeseries.elastic;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.google.common.collect.ImmutableList;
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
import io.datahubproject.metadata.context.OperationContext;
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
  public void testTotalSqlQueriesSumBeyondIntRange() {
    StringArrayArray dailyRows =
        new StringArrayArray(
            ImmutableList.of(dailyRow("1000", "2000000000"), dailyRow("2000", "200000000")));
    TimeseriesAspectService service = mock(TimeseriesAspectService.class);
    when(service.getAggregatedStats(
            any(OperationContext.class), anyString(), anyString(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              GroupingBucket[] buckets = invocation.getArgument(5);
              boolean dailyBuckets =
                  buckets[0].getType() == GroupingBucketType.DATE_GROUPING_BUCKET;
              return new GenericTable()
                  .setColumnNames(new StringArray())
                  .setColumnTypes(new StringArray())
                  .setRows(dailyBuckets ? dailyRows : new StringArrayArray());
            });

    UsageQueryResult result =
        UsageServiceUtil.query(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            service,
            "urn:li:dataset:(urn:li:dataPlatform:hive,db.events,PROD)",
            WindowDuration.DAY,
            0L,
            3000L,
            null,
            null);

    assertEquals(result.getAggregations().getTotalSqlQueries().longValue(), 2_200_000_000L);
  }

  /** A daily bucket row: [timestamp, uniqueUserCount, totalSqlQueries, topSqlQueries]. */
  private static StringArray dailyRow(String timestamp, String totalSqlQueries) {
    return new StringArray(
        ImmutableList.of(
            timestamp, Constants.ES_NULL_VALUE, totalSqlQueries, Constants.ES_NULL_VALUE));
  }
}
