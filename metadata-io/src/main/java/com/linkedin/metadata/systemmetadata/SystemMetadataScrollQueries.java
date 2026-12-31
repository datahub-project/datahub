package com.linkedin.metadata.systemmetadata;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchAfterWrapper;
import com.linkedin.metadata.search.utils.UrnExtractionUtils;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;

/**
 * Maps a {@link SystemMetadataScrollRequest} to a query on the system metadata index, and a page of
 * that index back to a {@link SystemMetadataScrollResult}.
 *
 * <p>The soft-delete condition is not part of the query: {@link ESSystemMetadataDAO#scroll} and
 * {@link ESSystemMetadataDAO#count} add it from {@code includeSoftDeleted}.
 */
public final class SystemMetadataScrollQueries {

  private SystemMetadataScrollQueries() {}

  @Nonnull
  public static BoolQueryBuilder toQuery(@Nonnull SystemMetadataScrollRequest request) {
    BoolQueryBuilder query = QueryBuilders.boolQuery();

    // Filter by entity type via URN prefix
    query.filter(QueryBuilders.prefixQuery("urn", "urn:li:" + request.entityType() + ":"));

    // Filter by specific URNs if provided
    Set<Urn> urns = request.urns();
    if (urns != null && !urns.isEmpty()) {
      Set<String> urnStrings = urns.stream().map(Urn::toString).collect(Collectors.toSet());
      query.filter(QueryBuilders.termsQuery("urn", urnStrings));
    }

    Set<String> aspectNames = request.aspectNames();
    if (aspectNames != null && !aspectNames.isEmpty()) {
      if (aspectNames.size() == 1) {
        query.filter(QueryBuilders.termQuery("aspect", aspectNames.iterator().next()));
      } else {
        query.filter(QueryBuilders.termsQuery("aspect", aspectNames));
      }
    }

    // Timestamp filters - use aspectModifiedTime (preferred) with aspectCreatedTime fallback
    Long min = request.minAspectTimeMs();
    Long max = request.maxAspectTimeMs();
    if (min != null || max != null) {
      BoolQueryBuilder timestampQuery = QueryBuilders.boolQuery();

      BoolQueryBuilder modifiedTimeQuery = QueryBuilders.boolQuery();
      modifiedTimeQuery.must(QueryBuilders.existsQuery("aspectModifiedTime"));
      if (min != null) {
        modifiedTimeQuery.must(QueryBuilders.rangeQuery("aspectModifiedTime").gte(min));
      }
      if (max != null) {
        modifiedTimeQuery.must(QueryBuilders.rangeQuery("aspectModifiedTime").lte(max));
      }

      // Fallback to aspectCreatedTime if aspectModifiedTime doesn't exist
      BoolQueryBuilder createdTimeQuery = QueryBuilders.boolQuery();
      createdTimeQuery.mustNot(QueryBuilders.existsQuery("aspectModifiedTime"));
      if (min != null) {
        createdTimeQuery.must(QueryBuilders.rangeQuery("aspectCreatedTime").gte(min));
      }
      if (max != null) {
        createdTimeQuery.must(QueryBuilders.rangeQuery("aspectCreatedTime").lte(max));
      }

      timestampQuery.should(modifiedTimeQuery);
      timestampQuery.should(createdTimeQuery);
      timestampQuery.minimumShouldMatch(1);

      query.filter(timestampQuery);
    }

    return query;
  }

  /** Reads a scroll page; the response and its hits must be non-null. */
  @Nonnull
  public static SystemMetadataScrollResult toResult(@Nonnull SearchResponse response) {
    return new SystemMetadataScrollResult(
        response.getHits().getHits().length,
        UrnExtractionUtils.extractUniqueUrns(response),
        nextScrollId(response));
  }

  /** The search_after token of the page's last hit, or null when the page is empty or unsorted. */
  @Nullable
  public static String nextScrollId(@Nonnull SearchResponse response) {
    SearchHit[] hits = response.getHits().getHits();
    if (hits.length == 0) {
      return null;
    }

    // Get sort values from last hit for search_after pagination
    SearchHit lastHit = hits[hits.length - 1];
    Object[] sortValues = lastHit.getSortValues();
    if (sortValues == null || sortValues.length == 0) {
      return null;
    }

    return new SearchAfterWrapper(sortValues, null, 0).toScrollId();
  }
}
