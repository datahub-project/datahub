package com.linkedin.metadata.timeseries.elastic;

import static com.linkedin.metadata.Constants.INGESTION_MAX_SERIALIZED_NAME_LENGTH;
import static com.linkedin.metadata.Constants.INGESTION_MAX_SERIALIZED_STRING_LENGTH;
import static com.linkedin.metadata.Constants.MAX_JACKSON_NAME_LENGTH;
import static com.linkedin.metadata.Constants.MAX_JACKSON_STRING_SIZE;

import com.codahale.metrics.Timer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.WindowDuration;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.SetMode;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.elasticsearch.canonicalization.QueryTimeCanonicalizer.CanonicalNow;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.timeseries.AggregationSpec;
import com.linkedin.timeseries.AggregationType;
import com.linkedin.timeseries.GenericTable;
import com.linkedin.timeseries.GroupingBucket;
import com.linkedin.timeseries.GroupingBucketType;
import com.linkedin.timeseries.TimeWindowSize;
import com.linkedin.usage.FieldUsageCounts;
import com.linkedin.usage.FieldUsageCountsArray;
import com.linkedin.usage.UsageAggregation;
import com.linkedin.usage.UsageAggregationArray;
import com.linkedin.usage.UsageAggregationMetrics;
import com.linkedin.usage.UsageQueryResult;
import com.linkedin.usage.UsageQueryResultAggregations;
import com.linkedin.usage.UsageTimeRange;
import com.linkedin.usage.UserUsageCounts;
import com.linkedin.usage.UserUsageCountsArray;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class UsageServiceUtil {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  static {
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    int maxNameLength =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_NAME_LENGTH, MAX_JACKSON_NAME_LENGTH));
    OBJECT_MAPPER
        .getFactory()
        .setStreamReadConstraints(
            StreamReadConstraints.builder()
                .maxStringLength(maxSize)
                .maxNameLength(maxNameLength)
                .build());
  }

  private UsageServiceUtil() {}

  public static final String USAGE_STATS_ENTITY_NAME = "dataset";
  public static final String USAGE_STATS_ASPECT_NAME = "datasetUsageStatistics";

  // Field paths of the datasetUsageStatistics aspect used in aggregations. Shared so the per-URN
  // path here and the batched DataLoader (DatasetStatsSummaryBatchLoader) stay in lockstep.
  public static final String FIELD_UNIQUE_USER_COUNT = "uniqueUserCount";
  public static final String FIELD_TOTAL_SQL_QUERIES = "totalSqlQueries";
  public static final String FIELD_TOP_SQL_QUERIES = "topSqlQueries";
  public static final String FIELD_USER_COUNTS_USER = "userCounts.user";
  public static final String FIELD_USER_COUNTS_COUNT = "userCounts.count";
  public static final String FIELD_USER_COUNTS_EMAIL = "userCounts.userEmail";

  public static AggregationSpec latestAggSpec(@Nonnull String fieldPath) {
    return new AggregationSpec().setAggregationType(AggregationType.LATEST).setFieldPath(fieldPath);
  }

  public static AggregationSpec sumAggSpec(@Nonnull String fieldPath) {
    return new AggregationSpec().setAggregationType(AggregationType.SUM).setFieldPath(fieldPath);
  }

  /** DATE grouping bucket on {@code @timestamp} at the given window interval / time zone. */
  public static GroupingBucket usageTimestampBucket(
      @Nonnull WindowDuration duration, @Nullable String timeZone) {
    return new GroupingBucket()
        .setKey(Constants.ES_FIELD_TIMESTAMP)
        .setType(GroupingBucketType.DATE_GROUPING_BUCKET)
        .setTimeWindowSize(
            new TimeWindowSize().setMultiple(1).setUnit(TimeseriesUtils.windowToInterval(duration)))
        .setTimeZone(timeZone, SetMode.IGNORE_NULL);
  }

  /** STRING grouping bucket on {@code userCounts.user}. */
  public static GroupingBucket userCountsGroupingBucket() {
    return new GroupingBucket()
        .setKey(FIELD_USER_COUNTS_USER)
        .setType(GroupingBucketType.STRING_GROUPING_BUCKET);
  }

  public static UsageQueryResult queryRange(
      @Nonnull OperationContext opContext,
      @Nonnull TimeseriesAspectService timeseriesAspectService,
      @Nonnull String resource,
      @Nonnull WindowDuration duration,
      UsageTimeRange range,
      @Nullable String timeZone) {

    // Both ends of the window come from one canonical reference so they stay consistent even if
    // the request lands on a bucket boundary. Under EXPAND the window is a superset of the exact
    // one, so no usage bucket is dropped.
    final CanonicalNow now = opContext.canonicalNow();
    return query(
        opContext,
        timeseriesAspectService,
        resource,
        duration,
        TimeseriesUtils.convertRangeToStartTime(range, now),
        now.upperBound(),
        null,
        timeZone);
  }

  public static UsageQueryResult query(
      @Nonnull OperationContext opContext,
      @Nonnull TimeseriesAspectService timeseriesAspectService,
      @Nonnull String resource,
      @Nonnull WindowDuration duration,
      @Nullable Long startTime,
      @Nullable Long endTime,
      @Nullable Integer maxBuckets,
      @Nullable String timeZone) {

    // 1. Populate the filter. This is common for all queries.
    Filter filter = new Filter();
    ArrayList<Criterion> criteria =
        TimeseriesUtils.createCommonFilterCriteria(resource, startTime, endTime);
    filter.setOr(
        new ConjunctiveCriterionArray(
            new ConjunctiveCriterion().setAnd(new CriterionArray(criteria))));

    Timer.Context timer;
    long took;

    // 2. Get buckets.
    UsageAggregationArray buckets =
        opContext.withSpan(
            "getBuckets",
            () ->
                getBuckets(
                    opContext, timeseriesAspectService, filter, resource, duration, timeZone),
            MetricUtils.DROPWIZARD_NAME,
            MetricUtils.name(UsageServiceUtil.class, "getBuckets"));
    log.debug("Usage stats for resource {} returned {} buckets", resource, buckets.size());

    // 3. Get aggregations.
    UsageQueryResultAggregations aggregations =
        opContext.withSpan(
            "getAggregations",
            () -> getAggregations(opContext, timeseriesAspectService, filter),
            MetricUtils.DROPWIZARD_NAME,
            MetricUtils.name(UsageServiceUtil.class, "getAggregations"));
    log.debug("Usage stats aggregation for resource {}", resource);

    // 4. Combine query totals and check whether the buckets report any users.
    // We want to avoid issuing an additional query with a sum aggregation.
    Integer totalQueryCount = null;
    boolean hasReportedUsers = false;
    for (UsageAggregation bucket : buckets) {
      Integer users = bucket.getMetrics().getUniqueUserCount();
      if (users != null && users > 0) {
        hasReportedUsers = true;
      }
      if (bucket.getMetrics().getTotalSqlQueries() != null) {
        if (totalQueryCount == null) {
          totalQueryCount = 0;
        }
        totalQueryCount += bucket.getMetrics().getTotalSqlQueries();
      }
    }

    if (totalQueryCount != null) {
      aggregations.setTotalSqlQueries(totalQueryCount);
    }

    // Without user identities we cannot deduplicate positive counts across buckets.
    if (!aggregations.getUsers().isEmpty() || !hasReportedUsers) {
      aggregations.setUniqueUserCount(aggregations.getUsers().size());
    }

    // 5. Populate and return the result.
    return new UsageQueryResult().setBuckets(buckets).setAggregations(aggregations);
  }

  private static UsageAggregationArray getBuckets(
      @Nonnull OperationContext opContext,
      @Nonnull TimeseriesAspectService timeseriesAspectService,
      @Nonnull Filter filter,
      @Nonnull String resource,
      @Nonnull WindowDuration duration,
      @Nullable String timeZone) {
    // NOTE: We will not populate the per-bucket userCounts and fieldCounts in this implementation
    // because
    // (a) it is very expensive to compute the un-explode equivalent queries for timeseries field
    // collections, and
    // (b) the equivalent data for the whole query will anyways be populated in the `aggregations`
    // part of the results
    // (see getAggregations).

    // 1. Construct the aggregation specs for latest value of uniqueUserCount, totalSqlQueries &
    // topSqlQueries.
    AggregationSpec[] aggregationSpecs =
        new AggregationSpec[] {
          latestAggSpec(FIELD_UNIQUE_USER_COUNT),
          latestAggSpec(FIELD_TOTAL_SQL_QUERIES),
          latestAggSpec(FIELD_TOP_SQL_QUERIES)
        };

    // 2. Construct the Grouping buckets with just the ts bucket.
    GroupingBucket[] groupingBuckets =
        new GroupingBucket[] {usageTimestampBucket(duration, timeZone)};

    // 3. Query
    GenericTable result =
        timeseriesAspectService.getAggregatedStats(
            opContext,
            USAGE_STATS_ENTITY_NAME,
            USAGE_STATS_ASPECT_NAME,
            aggregationSpecs,
            filter,
            groupingBuckets);

    // 4. Populate buckets from the result.
    UsageAggregationArray buckets = new UsageAggregationArray();
    for (StringArray row : result.getRows()) {
      UsageAggregation usageAggregation = new UsageAggregation();
      usageAggregation.setBucket(Long.valueOf(row.get(0)));
      usageAggregation.setDuration(duration);
      try {
        usageAggregation.setResource(new Urn(resource));
      } catch (URISyntaxException e) {
        throw new IllegalArgumentException("Invalid resource", e);
      }
      UsageAggregationMetrics usageAggregationMetrics = new UsageAggregationMetrics();
      if (!row.get(1).equals(Constants.ES_NULL_VALUE)) {
        try {
          usageAggregationMetrics.setUniqueUserCount(Integer.valueOf(row.get(1)));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException("Failed to convert uniqueUserCount from ES to int", e);
        }
      }
      if (!row.get(2).equals(Constants.ES_NULL_VALUE)) {
        try {
          usageAggregationMetrics.setTotalSqlQueries(Integer.valueOf(row.get(2)));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException("Failed to convert totalSqlQueries from ES to int", e);
        }
      }
      if (!row.get(3).equals(Constants.ES_NULL_VALUE)) {
        try {
          usageAggregationMetrics.setTopSqlQueries(
              OBJECT_MAPPER.readValue(row.get(3), StringArray.class));
        } catch (JsonProcessingException e) {
          throw new IllegalArgumentException(
              "Failed to convert topSqlQueries from ES to object", e);
        }
      }
      usageAggregation.setMetrics(usageAggregationMetrics);
      buckets.add(usageAggregation);
    }

    return buckets;
  }

  private static UsageQueryResultAggregations getAggregations(
      @Nonnull OperationContext opContext,
      @Nonnull TimeseriesAspectService timeseriesAspectService,
      Filter filter) {
    UsageQueryResultAggregations aggregations = new UsageQueryResultAggregations();
    List<UserUsageCounts> userUsageCounts =
        getUserUsageCounts(opContext, timeseriesAspectService, filter);
    aggregations.setUsers(new UserUsageCountsArray(userUsageCounts));

    List<FieldUsageCounts> fieldUsageCounts =
        getFieldUsageCounts(opContext, timeseriesAspectService, filter);
    aggregations.setFields(new FieldUsageCountsArray(fieldUsageCounts));

    return aggregations;
  }

  private static List<UserUsageCounts> getUserUsageCounts(
      @Nonnull OperationContext opContext,
      @Nonnull TimeseriesAspectService timeseriesAspectService,
      Filter filter) {
    // Sum aggregation on userCounts.count + latest userCounts.userEmail, grouped by userCounts.user
    AggregationSpec[] aggregationSpecs =
        new AggregationSpec[] {
          sumAggSpec(FIELD_USER_COUNTS_COUNT), latestAggSpec(FIELD_USER_COUNTS_EMAIL)
        };
    GroupingBucket[] groupingBuckets = new GroupingBucket[] {userCountsGroupingBucket()};

    // Query backend
    GenericTable result =
        timeseriesAspectService.getAggregatedStats(
            opContext,
            USAGE_STATS_ENTITY_NAME,
            USAGE_STATS_ASPECT_NAME,
            aggregationSpecs,
            filter,
            groupingBuckets);
    // Process response
    List<UserUsageCounts> userUsageCounts = new ArrayList<>();
    for (StringArray row : result.getRows()) {
      UserUsageCounts userUsageCount = new UserUsageCounts();
      try {
        userUsageCount.setUser(new Urn(row.get(0)));
      } catch (URISyntaxException e) {
        log.error("Failed to convert {} to urn. Exception: {}", row.get(0), e);
      }
      if (!row.get(1).equals(Constants.ES_NULL_VALUE)) {
        try {
          userUsageCount.setCount(Integer.valueOf(row.get(1)));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException(
              "Failed to convert user usage count from ES to int", e);
        }
      }
      if (!row.get(2).equals(Constants.ES_NULL_VALUE)) {
        userUsageCount.setUserEmail(row.get(2));
      }
      userUsageCounts.add(userUsageCount);
    }
    return userUsageCounts;
  }

  private static List<FieldUsageCounts> getFieldUsageCounts(
      @Nonnull OperationContext opContext,
      @Nonnull TimeseriesAspectService timeseriesAspectService,
      Filter filter) {
    // Sum aggregation on fieldCounts.count
    AggregationSpec sumFieldCountAggSpec =
        new AggregationSpec()
            .setAggregationType(AggregationType.SUM)
            .setFieldPath("fieldCounts.count");
    AggregationSpec[] aggregationSpecs = new AggregationSpec[] {sumFieldCountAggSpec};

    // String grouping bucket on fieldCounts.fieldName
    GroupingBucket userGroupingBucket =
        new GroupingBucket()
            .setKey("fieldCounts.fieldPath")
            .setType(GroupingBucketType.STRING_GROUPING_BUCKET);
    GroupingBucket[] groupingBuckets = new GroupingBucket[] {userGroupingBucket};

    // Query backend
    GenericTable result =
        timeseriesAspectService.getAggregatedStats(
            opContext,
            USAGE_STATS_ENTITY_NAME,
            USAGE_STATS_ASPECT_NAME,
            aggregationSpecs,
            filter,
            groupingBuckets);

    // Process response
    List<FieldUsageCounts> fieldUsageCounts = new ArrayList<>();
    for (StringArray row : result.getRows()) {
      FieldUsageCounts fieldUsageCount = new FieldUsageCounts();
      fieldUsageCount.setFieldName(row.get(0));
      if (!row.get(1).equals(Constants.ES_NULL_VALUE)) {
        try {
          fieldUsageCount.setCount(Integer.valueOf(row.get(1)));
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException(
              "Failed to convert field usage count from ES to int", e);
        }
      }
      fieldUsageCounts.add(fieldUsageCount);
    }
    return fieldUsageCounts;
  }
}
