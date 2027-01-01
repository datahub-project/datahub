package com.linkedin.metadata.timeseries.elastic;

import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.datahub.util.RecordUtils;
import com.datahub.util.exception.ESQueryException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.metadata.aspect.EnvelopedAspect;
import com.linkedin.metadata.config.ConfigUtils;
import com.linkedin.metadata.config.TimeseriesAspectServiceConfig;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchAfterWrapper;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.search.utils.SearchOperation;
import com.linkedin.metadata.search.utils.SearchTookMetrics;
import com.linkedin.metadata.shared.MigratableIndexed;
import com.linkedin.metadata.timeseries.BatchWriteOperationsOptions;
import com.linkedin.metadata.timeseries.GenericTimeseriesDocument;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.timeseries.TimeseriesScrollResult;
import com.linkedin.metadata.timeseries.elastic.indexbuilder.MappingsBuilder;
import com.linkedin.metadata.timeseries.elastic.query.ESAggregatedStatsDAO;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.RawResponse;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.metadata.utils.metrics.MicrometerMetricsRegistry;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.timeseries.AggregationSpec;
import com.linkedin.timeseries.DeleteAspectValuesResult;
import com.linkedin.timeseries.GenericTable;
import com.linkedin.timeseries.GroupingBucket;
import com.linkedin.timeseries.TimeseriesIndexSizeResult;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.ShardSearchFailure;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.core.CountRequest;
import org.opensearch.client.core.CountResponse;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.search.SearchHit;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.AggregationBuilders;
import org.opensearch.search.aggregations.bucket.terms.ParsedTerms;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.metrics.ParsedTopHits;
import org.opensearch.search.aggregations.metrics.TopHitsAggregationBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortBuilders;
import org.opensearch.search.sort.SortOrder;

@Slf4j
public class ElasticSearchTimeseriesAspectService
    implements TimeseriesAspectService, MigratableIndexed {

  private final ESBulkProcessor bulkProcessor;
  private final int numRetries;
  private final SearchClientShim<?> searchClient;
  private final ESAggregatedStatsDAO esAggregatedStatsDAO;
  private final QueryFilterRewriteChain queryFilterRewriteChain;
  @Nonnull private final TimeseriesAspectServiceConfig timeseriesAspectServiceConfig;
  private final ExecutorService queryPool;
  @Nonnull private final EntityRegistry entityRegistry;
  @Nonnull private final IndexConvention indexConvention;
  @Nonnull private final ESIndexBuilder indexBuilder;
  private final MetricUtils metricUtils;

  public ElasticSearchTimeseriesAspectService(
      @Nonnull SearchClientShim<?> searchClient,
      @Nonnull ESBulkProcessor bulkProcessor,
      int numRetries,
      @Nonnull QueryFilterRewriteChain queryFilterRewriteChain,
      @Nonnull TimeseriesAspectServiceConfig timeseriesAspectServiceConfig,
      @Nonnull EntityRegistry entityRegistry,
      @Nonnull IndexConvention indexConvention,
      @Nonnull ESIndexBuilder indexBuilder,
      MetricUtils metricUtils) {
    this.searchClient = searchClient;
    this.bulkProcessor = bulkProcessor;
    this.numRetries = numRetries;
    this.queryFilterRewriteChain = queryFilterRewriteChain;
    this.timeseriesAspectServiceConfig = timeseriesAspectServiceConfig;
    this.queryPool =
        new ThreadPoolExecutor(
            timeseriesAspectServiceConfig.getQuery().getConcurrency(), // core threads
            timeseriesAspectServiceConfig.getQuery().getConcurrency(), // max threads
            timeseriesAspectServiceConfig.getQuery().getKeepAlive(),
            TimeUnit.SECONDS, // thread keep-alive time
            new ArrayBlockingQueue<>(
                timeseriesAspectServiceConfig.getQuery().getQueueSize()), // fixed size queue
            new ThreadPoolExecutor.CallerRunsPolicy());
    if (metricUtils != null) {
      MicrometerMetricsRegistry.registerExecutorMetrics(
          "timeseries", this.queryPool, metricUtils.getRegistry());
    }

    this.entityRegistry = entityRegistry;
    this.indexConvention = indexConvention;
    this.indexBuilder = indexBuilder;
    this.metricUtils = metricUtils;

    esAggregatedStatsDAO = new ESAggregatedStatsDAO(searchClient, queryFilterRewriteChain);
  }

  private static EnvelopedAspect parseDocument(
      @Nonnull OperationContext opContext, @Nonnull SearchHit doc) {
    Map<String, Object> docFields = doc.getSourceAsMap();
    EnvelopedAspect envelopedAspect = new EnvelopedAspect();
    Object event = docFields.get(MappingsBuilder.EVENT_FIELD);
    GenericAspect genericAspect;
    try {
      genericAspect =
          new GenericAspect()
              .setValue(
                  ByteString.unsafeWrap(
                      opContext
                          .getObjectMapper()
                          .writeValueAsString(event)
                          .getBytes(StandardCharsets.UTF_8)));
    } catch (JsonProcessingException e) {
      throw new RuntimeException(
          "Failed to deserialize event from the timeseries aspect index: " + e);
    }
    genericAspect.setContentType("application/json");
    envelopedAspect.setAspect(genericAspect);
    Object systemMetadata = docFields.get("systemMetadata");
    if (systemMetadata != null) {
      try {
        envelopedAspect.setSystemMetadata(
            RecordUtils.toRecordTemplate(
                SystemMetadata.class,
                opContext.getObjectMapper().writeValueAsString(systemMetadata)));
      } catch (JsonProcessingException e) {
        throw new RuntimeException(
            "Failed to deserialize system metadata from the timeseries aspect index: " + e);
      }
    }

    return envelopedAspect;
  }

  private static Set<String> commonFields =
      Set.of(
          MappingsBuilder.URN_FIELD,
          MappingsBuilder.RUN_ID_FIELD,
          MappingsBuilder.EVENT_GRANULARITY,
          MappingsBuilder.IS_EXPLODED_FIELD,
          MappingsBuilder.MESSAGE_ID_FIELD,
          MappingsBuilder.PARTITION_SPEC_PARTITION,
          MappingsBuilder.PARTITION_SPEC,
          MappingsBuilder.SYSTEM_METADATA_FIELD,
          MappingsBuilder.TIMESTAMP_MILLIS_FIELD,
          MappingsBuilder.TIMESTAMP_FIELD,
          MappingsBuilder.EVENT_FIELD);

  private static Pair<EnvelopedAspect, GenericTimeseriesDocument> toEnvAspectGenericDocument(
      @Nonnull OperationContext opContext, @Nonnull SearchHit doc) {
    EnvelopedAspect envelopedAspect = null;

    Map<String, Object> documentFieldMap = doc.getSourceAsMap();

    GenericTimeseriesDocument.GenericTimeseriesDocumentBuilder builder =
        GenericTimeseriesDocument.builder()
            .urn((String) documentFieldMap.get(MappingsBuilder.URN_FIELD))
            .timestampMillis((Long) documentFieldMap.get(MappingsBuilder.TIMESTAMP_MILLIS_FIELD))
            .timestamp((Long) documentFieldMap.get(MappingsBuilder.TIMESTAMP_FIELD));

    Optional.ofNullable(documentFieldMap.get(MappingsBuilder.RUN_ID_FIELD))
        .ifPresent(d -> builder.runId((String) d));
    Optional.ofNullable(documentFieldMap.get(MappingsBuilder.EVENT_GRANULARITY))
        .ifPresent(d -> builder.eventGranularity((String) d));
    Optional.ofNullable(documentFieldMap.get(MappingsBuilder.IS_EXPLODED_FIELD))
        .ifPresent(d -> builder.isExploded((Boolean) d));
    Optional.ofNullable(documentFieldMap.get(MappingsBuilder.MESSAGE_ID_FIELD))
        .ifPresent(d -> builder.messageId((String) d));
    Optional.ofNullable(documentFieldMap.get(MappingsBuilder.PARTITION_SPEC_PARTITION))
        .ifPresent(d -> builder.partition((String) d));
    Optional.ofNullable(documentFieldMap.get(MappingsBuilder.PARTITION_SPEC))
        .ifPresent(d -> builder.partitionSpec(d));
    Optional.ofNullable(documentFieldMap.get(MappingsBuilder.SYSTEM_METADATA_FIELD))
        .ifPresent(d -> builder.systemMetadata(d));

    if (documentFieldMap.get(MappingsBuilder.EVENT_FIELD) != null) {
      envelopedAspect = parseDocument(opContext, doc);
      builder.event(documentFieldMap.get(MappingsBuilder.EVENT_FIELD));
    } else {
      // If no event, the event is any non-common field
      builder.event(
          documentFieldMap.entrySet().stream()
              .filter(entry -> !commonFields.contains(entry.getKey()))
              .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)));
    }

    return Pair.of(envelopedAspect, builder.build());
  }

  @Override
  public List<ReindexConfig> buildReindexConfigs(
      @Nonnull final OperationContext opContext,
      Collection<Pair<Urn, StructuredPropertyDefinition>> properties) {
    return buildReindexConfigsFor(opContext, properties, indexBuilder, UnaryOperator.identity());
  }

  @Override
  public List<ReindexConfig> buildReindexConfigsFor(
      @Nonnull final OperationContext opContext,
      Collection<Pair<Urn, StructuredPropertyDefinition>> properties,
      @Nonnull final ESIndexBuilder targetBuilder,
      @Nonnull final UnaryOperator<String> nameRewriter) {
    return entityRegistry.getEntitySpecs().values().stream()
        .flatMap(
            entitySpec ->
                entitySpec.getAspectSpecs().stream()
                    .map(aspectSpec -> Pair.of(entitySpec, aspectSpec)))
        .filter(pair -> pair.getSecond().isTimeseries())
        .map(
            pair -> {
              try {
                return targetBuilder.buildReindexState(
                    opContext,
                    nameRewriter.apply(
                        indexConvention.getTimeseriesAspectIndexName(
                            opContext, pair.getFirst().getName(), pair.getSecond().getName())),
                    MappingsBuilder.getMappings(pair.getSecond()),
                    Collections.<String, Object>emptyMap());
              } catch (IOException e) {
                log.error(
                    "Issue while building timeseries field index for entity {} aspect {}",
                    pair.getFirst().getName(),
                    pair.getSecond().getName());
                throw new RuntimeException(e);
              }
            })
        .collect(Collectors.toList());
  }

  public String reindexAsync(
      @Nonnull OperationContext opContext,
      String index,
      @Nullable QueryBuilder filterQuery,
      BatchWriteOperationsOptions options)
      throws Exception {
    Optional<Pair<String, String>> entityAndAspect =
        indexConvention.getEntityAndAspectName(opContext, index);
    if (entityAndAspect.isEmpty()) {
      throw new IllegalArgumentException("Could not extract entity and aspect from index " + index);
    }
    String entityName = entityAndAspect.get().getFirst();
    String aspectName = entityAndAspect.get().getSecond();
    EntitySpec entitySpec = entityRegistry.getEntitySpec(entityName);
    for (String aspect : entitySpec.getAspectSpecMap().keySet()) {
      if (aspect.toLowerCase().equals(aspectName)) {
        aspectName = aspect;
        break;
      }
    }
    if (!entitySpec.hasAspect(aspectName)) {
      throw new IllegalArgumentException(
          String.format("Could not find aspect %s of entity %s", aspectName, entityName));
    }
    ReindexConfig config =
        indexBuilder.buildReindexState(
            opContext,
            index,
            MappingsBuilder.getMappings(
                entityRegistry.getEntitySpec(entityName).getAspectSpec(aspectName)),
            Collections.<String, Object>emptyMap());
    return indexBuilder.reindexInPlaceAsync(opContext, index, filterQuery, options, config);
  }

  @Override
  public void reindexAll(
      @Nonnull final OperationContext opContext,
      Collection<Pair<Urn, StructuredPropertyDefinition>> properties) {
    for (ReindexConfig config : buildReindexConfigs(opContext, properties)) {
      try {
        indexBuilder.buildIndex(opContext, config);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Override
  public ESIndexBuilder getIndexBuilder() {
    return indexBuilder;
  }

  @Override
  public void upsertDocument(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nonnull String docId,
      @Nonnull JsonNode document) {
    String indexName =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityName, aspectName);
    final UpdateRequest updateRequest =
        new UpdateRequest(indexName, docId)
            .detectNoop(false)
            .docAsUpsert(true)
            .doc(document.toString(), XContentType.JSON)
            .retryOnConflict(numRetries);
    // Route by docId — see ESGraphWriteDAO#upsertDocument. Defensive here (timeseries
    // docIds are per-messageId and rarely collide), but consistent with the rest of
    // the bulk-write paths.
    bulkProcessor.add(opContext, docId, updateRequest);
  }

  @Override
  public List<TimeseriesIndexSizeResult> getIndexSizes(@Nonnull OperationContext opContext) {
    List<TimeseriesIndexSizeResult> res = new ArrayList<>();
    try {
      String indicesPattern =
          opContext
              .getSearchContext()
              .getIndexConvention()
              .getAllTimeseriesAspectIndicesPattern(opContext);
      RawResponse r =
          searchClient.performLowLevelRequest(
              opContext, new Request("GET", "/" + indicesPattern + "/_stats"));
      JsonNode body = new ObjectMapper().readTree(r.getEntity().getContent());
      body.get("indices")
          .fields()
          .forEachRemaining(
              entry -> {
                TimeseriesIndexSizeResult elemResult = new TimeseriesIndexSizeResult();
                elemResult.setIndexName(entry.getKey());
                Optional<Pair<String, String>> indexEntityAndAspect =
                    opContext
                        .getSearchContext()
                        .getIndexConvention()
                        .getEntityAndAspectName(opContext, entry.getKey());
                if (indexEntityAndAspect.isPresent()) {
                  elemResult.setEntityName(indexEntityAndAspect.get().getFirst());
                  elemResult.setAspectName(indexEntityAndAspect.get().getSecond());
                }
                long sizeBytes =
                    entry.getValue().get("primaries").get("store").get("size_in_bytes").asLong();
                double sizeMb = (double) sizeBytes / 1000000;
                elemResult.setSizeInMb(sizeMb);
                res.add(elemResult);
              });
      return res;
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public long countByFilter(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      @Nullable final Filter filter) {
    final String indexName =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityName, aspectName);
    final BoolQueryBuilder filterQueryBuilder =
        QueryBuilders.boolQuery()
            .must(
                ESUtils.buildFilterQuery(
                    filter,
                    true,
                    opContext
                        .getEntityRegistry()
                        .getEntitySpec(entityName)
                        .getSearchableFieldTypes(),
                    opContext,
                    queryFilterRewriteChain));
    CountRequest countRequest = new CountRequest();
    countRequest.query(filterQueryBuilder);
    countRequest.indices(indexName);
    try {
      CountResponse resp = searchClient.count(opContext, countRequest, RequestOptions.DEFAULT);
      return resp.getCount();
    } catch (IOException e) {
      log.error("Count query failed:", e);
      throw new ESQueryException("Count query failed:", e);
    }
  }

  @Override
  public List<EnvelopedAspect> getAspectValues(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      @Nullable final Long startTimeMillis,
      @Nullable final Long endTimeMillis,
      @Nullable final Integer limit,
      @Nullable final Filter filter,
      @Nullable final SortCriterion sort) {
    return getAspectValues(
        opContext,
        urn,
        entityName,
        aspectName,
        startTimeMillis,
        endTimeMillis,
        limit,
        filter,
        sort,
        false);
  }

  private List<EnvelopedAspect> getAspectValues(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      @Nullable final Long startTimeMillis,
      @Nullable final Long endTimeMillis,
      @Nullable final Integer limit,
      @Nullable final Filter filter,
      @Nullable final SortCriterion sort,
      boolean requireCompleteResponse) {
    Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes =
        opContext.getEntityRegistry().getEntitySpec(entityName).getSearchableFieldTypes();
    final BoolQueryBuilder filterQueryBuilder =
        QueryBuilders.boolQuery()
            .must(
                ESUtils.buildFilterQuery(
                    filter, true, searchableFieldTypes, opContext, queryFilterRewriteChain));
    filterQueryBuilder.must(QueryBuilders.matchQuery("urn", urn.toString()));
    // NOTE: We are interested only in the un-exploded rows as only they carry the `event` payload.
    filterQueryBuilder.mustNot(QueryBuilders.termQuery(MappingsBuilder.IS_EXPLODED_FIELD, true));
    if (startTimeMillis != null) {
      Criterion startTimeCriterion =
          buildCriterion(
              MappingsBuilder.TIMESTAMP_MILLIS_FIELD,
              Condition.GREATER_THAN_OR_EQUAL_TO,
              startTimeMillis.toString());
      filterQueryBuilder.must(
          ESUtils.getQueryBuilderFromCriterion(
              startTimeCriterion, true, searchableFieldTypes, opContext, queryFilterRewriteChain));
    }
    if (endTimeMillis != null) {
      Criterion endTimeCriterion =
          buildCriterion(
              MappingsBuilder.TIMESTAMP_MILLIS_FIELD,
              Condition.LESS_THAN_OR_EQUAL_TO,
              endTimeMillis.toString());

      filterQueryBuilder.must(
          ESUtils.getQueryBuilderFromCriterion(
              endTimeCriterion, true, searchableFieldTypes, opContext, queryFilterRewriteChain));
    }
    final SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();
    searchSourceBuilder.query(filterQueryBuilder);
    searchSourceBuilder.size(ConfigUtils.applyLimit(timeseriesAspectServiceConfig, limit));

    if (sort != null) {
      final SortOrder esSortOrder =
          (sort.getOrder() == com.linkedin.metadata.query.filter.SortOrder.ASCENDING)
              ? SortOrder.ASC
              : SortOrder.DESC;
      searchSourceBuilder.sort(SortBuilders.fieldSort(sort.getField()).order(esSortOrder));
    } else {
      // By default, sort by the timestampMillis descending.
      searchSourceBuilder.sort(SortBuilders.fieldSort("@timestamp").order(SortOrder.DESC));
    }

    final SearchRequest searchRequest = new SearchRequest();
    searchRequest.source(searchSourceBuilder);

    String indexName =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityName, aspectName);
    searchRequest.indices(indexName);

    log.debug("Search request is: {}", searchRequest);
    return opContext.withSpan(
        "searchAspectValues_search",
        () -> {
          SearchHits hits;
          try {
            final SearchResponse searchResponse =
                SearchTookMetrics.time(
                    metricUtils,
                    SearchOperation.TIMESERIES,
                    () -> searchClient.search(opContext, searchRequest, RequestOptions.DEFAULT));
            if (requireCompleteResponse) {
              validateCompleteSearchResponse(searchResponse);
            }
            hits = searchResponse.getHits();
          } catch (Exception e) {
            log.error("Search query failed:", e);
            throw new ESQueryException("Search query failed:", e);
          }
          return Arrays.stream(hits.getHits())
              .map(doc -> ElasticSearchTimeseriesAspectService.parseDocument(opContext, doc))
              .collect(Collectors.toList());
        },
        MetricUtils.DROPWIZARD_NAME,
        MetricUtils.name(this.getClass(), "searchAspectValues_search"));
  }

  @Nonnull
  @Override
  public Map<Urn, List<EnvelopedAspect>> batchGetAspectValues(
      @Nonnull OperationContext opContext,
      @Nonnull Set<Urn> urns,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nullable Long startTimeMillis,
      @Nullable Long endTimeMillis,
      int limit,
      @Nullable Filter sharedFilter,
      @Nullable SortCriterion sort) {
    return batchGetAspectValues(
        opContext,
        urns,
        entityName,
        aspectName,
        startTimeMillis,
        endTimeMillis,
        limit,
        sharedFilter,
        sort,
        false);
  }

  private Map<Urn, List<EnvelopedAspect>> batchGetAspectValues(
      @Nonnull OperationContext opContext,
      @Nonnull Set<Urn> urns,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nullable Long startTimeMillis,
      @Nullable Long endTimeMillis,
      int limit,
      @Nullable Filter sharedFilter,
      @Nullable SortCriterion sort,
      boolean failOnPartialResult) {
    if (urns.isEmpty() || limit == 0) {
      return Collections.emptyMap();
    }

    int perBucketLimit = timeseriesAspectServiceConfig.getTopHitsPerBucketLimit();
    if (limit > perBucketLimit) {
      log.warn(
          "batchGetAspectValues limit {} exceeds topHitsPerBucketLimit {} (index.max_inner_result_window); "
              + "falling back to unbatched per-URN calls for entity={} aspect={}",
          limit,
          perBucketLimit,
          entityName,
          aspectName);
      Map<Urn, List<EnvelopedAspect>> result = new HashMap<>();
      for (Urn urn : urns) {
        result.put(
            urn,
            getAspectValues(
                opContext,
                urn,
                entityName,
                aspectName,
                startTimeMillis,
                endTimeMillis,
                limit,
                sharedFilter,
                sort));
      }
      return result;
    }

    Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes =
        opContext.getEntityRegistry().getEntitySpec(entityName).getSearchableFieldTypes();

    String indexName =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityName, aspectName);

    int batchSize = Math.max(1, timeseriesAspectServiceConfig.getTopHitsThreshold() / limit);
    List<String> urnStrings = urns.stream().map(Urn::toString).collect(Collectors.toList());
    List<List<String>> batches = partitionList(urnStrings, batchSize);

    Map<Urn, List<EnvelopedAspect>> result = new HashMap<>();
    boolean partialFailure = false;

    for (List<String> batch : batches) {
      BoolQueryBuilder queryBuilder = QueryBuilders.boolQuery();
      queryBuilder.must(QueryBuilders.termsQuery(MappingsBuilder.URN_FIELD, batch));
      queryBuilder.mustNot(QueryBuilders.termQuery(MappingsBuilder.IS_EXPLODED_FIELD, true));

      if (startTimeMillis != null) {
        Criterion startCriterion =
            buildCriterion(
                MappingsBuilder.TIMESTAMP_MILLIS_FIELD,
                Condition.GREATER_THAN_OR_EQUAL_TO,
                startTimeMillis.toString());
        queryBuilder.must(
            ESUtils.getQueryBuilderFromCriterion(
                startCriterion, true, searchableFieldTypes, opContext, queryFilterRewriteChain));
      }
      if (endTimeMillis != null) {
        Criterion endCriterion =
            buildCriterion(
                MappingsBuilder.TIMESTAMP_MILLIS_FIELD,
                Condition.LESS_THAN_OR_EQUAL_TO,
                endTimeMillis.toString());
        queryBuilder.must(
            ESUtils.getQueryBuilderFromCriterion(
                endCriterion, true, searchableFieldTypes, opContext, queryFilterRewriteChain));
      }
      if (sharedFilter != null) {
        queryBuilder.must(
            ESUtils.buildFilterQuery(
                sharedFilter, true, searchableFieldTypes, opContext, queryFilterRewriteChain));
      }

      int effectiveLimit = ConfigUtils.applyLimit(timeseriesAspectServiceConfig, limit);
      TopHitsAggregationBuilder topHitsAgg =
          AggregationBuilders.topHits("top_hits").size(effectiveLimit);
      if (sort != null) {
        SortOrder esSortOrder =
            sort.getOrder() == com.linkedin.metadata.query.filter.SortOrder.ASCENDING
                ? SortOrder.ASC
                : SortOrder.DESC;
        topHitsAgg.sort(SortBuilders.fieldSort(sort.getField()).order(esSortOrder));
      } else {
        topHitsAgg.sort(SortBuilders.fieldSort("@timestamp").order(SortOrder.DESC));
      }

      SearchSourceBuilder sourceBuilder =
          new SearchSourceBuilder()
              .query(queryBuilder)
              .size(0)
              .aggregation(
                  AggregationBuilders.terms("urn_buckets")
                      .field(MappingsBuilder.URN_FIELD)
                      .size(batch.size())
                      .subAggregation(topHitsAgg));

      SearchRequest searchRequest = new SearchRequest();
      searchRequest.source(sourceBuilder);
      searchRequest.indices(indexName);

      log.debug("Batch timeseries search request: {}", searchRequest);
      try {
        SearchResponse response =
            SearchTookMetrics.time(
                metricUtils,
                SearchOperation.TIMESERIES,
                () -> searchClient.search(opContext, searchRequest, RequestOptions.DEFAULT));
        if (failOnPartialResult) {
          validateCompleteSearchResponse(response);
        }
        ParsedTerms terms = response.getAggregations().get("urn_buckets");
        for (Terms.Bucket bucket : terms.getBuckets()) {
          Urn urn = UrnUtils.getUrn(bucket.getKeyAsString());
          ParsedTopHits topHits = bucket.getAggregations().get("top_hits");
          List<EnvelopedAspect> aspects =
              Arrays.stream(topHits.getHits().getHits())
                  .map(hit -> parseDocument(opContext, hit))
                  .collect(Collectors.toList());
          result.put(urn, aspects);
        }
      } catch (Exception e) {
        if (failOnPartialResult) {
          throw new IllegalStateException(
              String.format(
                  "Batch timeseries sub-query failed for entity=%s aspect=%s urns=%s",
                  entityName, aspectName, batch),
              e);
        }
        partialFailure = true;
        log.error(
            "Batch timeseries sub-query failed for entity={} aspect={} urns={}; "
                + "affected URNs will return empty results",
            entityName,
            aspectName,
            batch,
            e);
      }
    }

    for (Urn urn : urns) {
      result.putIfAbsent(urn, Collections.emptyList());
    }

    if (partialFailure) {
      log.error(
          "Partial results returned from batchGetAspectValues for entity={} aspect={}: "
              + "{}/{} URNs resolved successfully",
          entityName,
          aspectName,
          result.values().stream().filter(v -> !v.isEmpty()).count(),
          urns.size());
    }

    return result;
  }

  private static void validateCompleteSearchResponse(@Nonnull SearchResponse response)
      throws SocketTimeoutException {
    if (response.isTimedOut()) {
      throw new SocketTimeoutException("Batch timeseries search timed out");
    }

    if (response.getFailedShards() > 0
        || response.getSuccessfulShards() < response.getTotalShards()) {
      ShardSearchFailure[] shardFailures = response.getShardFailures();
      if (shardFailures != null) {
        for (ShardSearchFailure shardFailure : shardFailures) {
          if (shardFailure != null && shardFailure.status() != null) {
            throw new OpenSearchStatusException(
                "Batch timeseries search returned incomplete shards", shardFailure.status());
          }
        }
      }
      throw new ESQueryException("Batch timeseries search returned incomplete shards");
    }
  }

  private Map<Urn, Map<String, EnvelopedAspect>> batchGetLatestTimeseriesAspectValues(
      @Nonnull OperationContext opContext,
      @Nonnull Set<Urn> urns,
      @Nonnull Set<String> aspectNames,
      @Nullable Map<String, Long> endTimeMillis,
      boolean failOnPartialResult) {

    Map<Urn, Map<String, EnvelopedAspect>> result = new HashMap<>();
    for (Urn urn : urns) {
      result.put(urn, new HashMap<>());
    }

    // Group once outside the aspect loop — URN→entityType mapping is fixed.
    Map<String, Set<Urn>> urnsByEntityType =
        urns.stream().collect(Collectors.groupingBy(Urn::getEntityType, Collectors.toSet()));

    for (String aspectName : aspectNames) {
      for (Map.Entry<String, Set<Urn>> entry : urnsByEntityType.entrySet()) {
        String entityType = entry.getKey();
        Set<Urn> entityUrns = entry.getValue();
        Long endTime = endTimeMillis != null ? endTimeMillis.get(aspectName) : null;

        Map<Urn, List<EnvelopedAspect>> batchResult =
            batchGetAspectValues(
                opContext,
                entityUrns,
                entityType,
                aspectName,
                null,
                endTime,
                1,
                null,
                null,
                failOnPartialResult);

        batchResult.forEach(
            (urn, aspects) -> {
              if (!aspects.isEmpty()) {
                result.get(urn).put(aspectName, aspects.get(0));
              }
            });
      }
    }

    return result;
  }

  private static <T> List<List<T>> partitionList(List<T> list, int size) {
    List<List<T>> partitions = new ArrayList<>();
    for (int i = 0; i < list.size(); i += size) {
      partitions.add(list.subList(i, Math.min(i + size, list.size())));
    }
    return partitions;
  }

  @Nonnull
  @Override
  public Map<Urn, Map<String, EnvelopedAspect>> getLatestTimeseriesAspectValues(
      @Nonnull OperationContext opContext,
      @Nonnull Set<Urn> urns,
      @Nonnull Set<String> aspectNames,
      @Nullable Map<String, Long> endTimeMillis) {
    if (timeseriesAspectServiceConfig.isBatchLoadEnabled()) {
      return batchGetLatestTimeseriesAspectValues(
          opContext, urns, aspectNames, endTimeMillis, false);
    }
    return getLatestTimeseriesAspectValuesFanout(
        opContext, urns, aspectNames, endTimeMillis, false);
  }

  private Map<Urn, Map<String, EnvelopedAspect>> getLatestTimeseriesAspectValuesFanout(
      @Nonnull OperationContext opContext,
      @Nonnull Set<Urn> urns,
      @Nonnull Set<String> aspectNames,
      @Nullable Map<String, Long> endTimeMillis,
      boolean requireCompleteResponse) {
    // Fallback: fan out one ES query per (URN, aspect) through the thread pool.
    Map<Urn, List<Future<Pair<String, EnvelopedAspect>>>> futures =
        urns.stream()
            .map(
                urn -> {
                  List<Future<Pair<String, EnvelopedAspect>>> aspectFutures =
                      aspectNames.stream()
                          .map(
                              aspectName ->
                                  queryPool.submit(
                                      () -> {
                                        List<EnvelopedAspect> oneResultList =
                                            getAspectValues(
                                                opContext,
                                                urn,
                                                urn.getEntityType(),
                                                aspectName,
                                                null,
                                                endTimeMillis == null
                                                    ? null
                                                    : endTimeMillis.get(aspectName),
                                                1,
                                                null,
                                                null,
                                                requireCompleteResponse);
                                        return !oneResultList.isEmpty()
                                            ? Pair.of(aspectName, oneResultList.get(0))
                                            : null;
                                      }))
                          .collect(Collectors.toList());

                  return Map.entry(urn, aspectFutures);
                })
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    return futures.entrySet().stream()
        .map(
            e ->
                Map.entry(
                    e.getKey(),
                    e.getValue().stream()
                        .map(
                            f -> {
                              try {
                                return f.get();
                              } catch (InterruptedException | ExecutionException ex) {
                                throw new RuntimeException(ex);
                              }
                            })
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList())))
        .collect(
            Collectors.toMap(
                Map.Entry::getKey,
                e ->
                    e.getValue().stream().collect(Collectors.toMap(Pair::getKey, Pair::getValue))));
  }

  @Nonnull
  @Override
  public Map<Urn, Map<String, EnvelopedAspect>> getLatestTimeseriesAspectValuesStrict(
      @Nonnull OperationContext opContext,
      @Nonnull Set<Urn> urns,
      @Nonnull Set<String> aspectNames,
      @Nullable Map<String, Long> endTimeMillis) {
    if (timeseriesAspectServiceConfig.isBatchLoadEnabled()) {
      return batchGetLatestTimeseriesAspectValues(
          opContext, urns, aspectNames, endTimeMillis, true);
    }
    return getLatestTimeseriesAspectValuesFanout(opContext, urns, aspectNames, endTimeMillis, true);
  }

  @Override
  @Nonnull
  public GenericTable getAggregatedStats(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nonnull AggregationSpec[] aggregationSpecs,
      @Nullable Filter filter,
      @Nullable GroupingBucket[] groupingBuckets) {
    return esAggregatedStatsDAO.getAggregatedStats(
        opContext, entityName, aspectName, aggregationSpecs, filter, groupingBuckets);
  }

  @Nonnull
  @Override
  public Map<Urn, GenericTable> batchGetAggregatedStats(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nonnull AggregationSpec[] aggregationSpecs,
      @Nonnull List<Urn> urns,
      @Nullable Filter sharedFilter,
      @Nullable GroupingBucket[] groupingBuckets,
      @Nonnull String urnFieldPath) {

    if (urns.isEmpty()) {
      return Collections.emptyMap();
    }

    if (!timeseriesAspectServiceConfig.isBatchLoadEnabled()) {
      return TimeseriesAspectService.super.batchGetAggregatedStats(
          opContext,
          entityName,
          aspectName,
          aggregationSpecs,
          urns,
          sharedFilter,
          groupingBuckets,
          urnFieldPath);
    }

    List<Urn> urnList = new ArrayList<>(urns);
    int subBatchSize = timeseriesAspectServiceConfig.getBatchAggMaxUrnsPerBatch();
    List<List<Urn>> subBatches = partitionList(urnList, subBatchSize);

    Map<Urn, GenericTable> result = new HashMap<>();

    for (List<Urn> subBatch : subBatches) {
      result.putAll(
          esAggregatedStatsDAO.getBatchAggregatedStats(
              opContext,
              entityName,
              aspectName,
              aggregationSpecs,
              subBatch,
              sharedFilter,
              groupingBuckets,
              urnFieldPath));
    }

    return result;
  }

  /**
   * A generic delete by filter API which uses elasticsearch's deleteByQuery. NOTE: There is no need
   * for the client to explicitly walk each scroll page with this approach. Elastic will
   * synchronously delete all of the documents matching the query that is specified by the filter,
   * and internally handles the batching logic by the scroll page size specified(i.e. the
   * DEFAULT_LIMIT value of 10,000).
   *
   * @param entityName the name of the entity.
   * @param aspectName the name of the aspect.
   * @param filter the filter to be used for deletion of the documents on the index.
   * @return the number of documents returned.
   */
  @Nonnull
  @Override
  public DeleteAspectValuesResult deleteAspectValues(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nonnull Filter filter) {
    final String indexName =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityName, aspectName);
    final BoolQueryBuilder filterQueryBuilder =
        ESUtils.buildFilterQuery(
            filter,
            true,
            opContext.getEntityRegistry().getEntitySpec(entityName).getSearchableFieldTypes(),
            opContext,
            queryFilterRewriteChain);

    final Optional<BulkByScrollResponse> response =
        bulkProcessor.deleteByQuery(
            opContext,
            filterQueryBuilder,
            false,
            timeseriesAspectServiceConfig.getLimit().getResults().getApiDefault(),
            TimeValue.timeValueMinutes(10),
            indexName);

    if (response.isEmpty()) {
      log.error("Delete query failed");
      throw new ESQueryException("Delete query failed");
    }

    // A conflicting document was either already deleted or rewritten since the last refresh. Only a
    // rewritten one still matches once the index is refreshed.
    if (response.get().getVersionConflicts() > 0) {
      try {
        searchClient.refreshIndex(opContext, new RefreshRequest(indexName), RequestOptions.DEFAULT);
      } catch (IOException e) {
        throw new ESQueryException("Refresh after delete query failed", e);
      }
      final long remaining = countByFilter(opContext, entityName, aspectName, filter);
      if (remaining > 0) {
        throw new ESQueryException(
            String.format("Delete query left %d documents in %s", remaining, indexName));
      }
    }
    return new DeleteAspectValuesResult().setNumDocsDeleted(response.get().getDeleted());
  }

  @Nonnull
  @Override
  public String deleteAspectValuesAsync(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nonnull Filter filter,
      @Nonnull BatchWriteOperationsOptions options) {
    final String indexName =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityName, aspectName);
    final BoolQueryBuilder filterQueryBuilder =
        ESUtils.buildFilterQuery(
            filter,
            true,
            opContext.getEntityRegistry().getEntitySpec(entityName).getSearchableFieldTypes(),
            opContext,
            queryFilterRewriteChain);
    final int batchSize =
        options.getBatchSize() > 0
            ? options.getBatchSize()
            : timeseriesAspectServiceConfig.getLimit().getResults().getApiDefault();
    TimeValue timeout =
        options.getTimeoutSeconds() > 0
            ? TimeValue.timeValueSeconds(options.getTimeoutSeconds())
            : null;
    final Optional<String> result =
        bulkProcessor.deleteByQueryAsync(
            opContext, filterQueryBuilder, false, batchSize, timeout, indexName);

    if (result.isPresent()) {
      return result.get();
    } else {
      log.error("Async delete query failed");
      throw new ESQueryException("Async delete query failed");
    }
  }

  @Override
  public String reindexAsync(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nonnull Filter filter,
      @Nonnull BatchWriteOperationsOptions options) {
    final String indexName =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityName, aspectName);
    final BoolQueryBuilder filterQueryBuilder =
        ESUtils.buildFilterQuery(
            filter,
            true,
            opContext.getEntityRegistry().getEntitySpec(entityName).getSearchableFieldTypes(),
            opContext,
            queryFilterRewriteChain);
    try {
      return this.reindexAsync(opContext, indexName, filterQueryBuilder, options);
    } catch (Exception e) {
      log.error("Async reindex failed");
      throw new ESQueryException("Async reindex failed", e);
    }
  }

  @Nonnull
  @Override
  public DeleteAspectValuesResult rollbackTimeseriesAspects(
      @Nonnull OperationContext opContext, @Nonnull String runId) {
    DeleteAspectValuesResult rollbackResult = new DeleteAspectValuesResult();
    // Construct the runId filter for deletion.
    Filter filter = QueryUtils.newFilter("runId", runId);

    // Delete the timeseries aspects across all entities with the runId.
    for (Map.Entry<String, EntitySpec> entry :
        opContext.getEntityRegistry().getEntitySpecs().entrySet()) {
      for (AspectSpec aspectSpec : entry.getValue().getAspectSpecs()) {
        if (aspectSpec.isTimeseries()) {
          DeleteAspectValuesResult result =
              this.deleteAspectValues(opContext, entry.getKey(), aspectSpec.getName(), filter);
          rollbackResult.setNumDocsDeleted(
              rollbackResult.getNumDocsDeleted() + result.getNumDocsDeleted());
          log.info(
              "Number of timeseries docs deleted for entity:{}, aspect:{}, runId:{}={}",
              entry.getKey(),
              aspectSpec.getName(),
              runId,
              result.getNumDocsDeleted());
        }
      }
    }

    return rollbackResult;
  }

  @Nonnull
  @Override
  public TimeseriesScrollResult scrollAspects(
      @Nonnull OperationContext opContext,
      @Nonnull String entityName,
      @Nonnull String aspectName,
      @Nullable Filter filter,
      @Nonnull List<SortCriterion> sortCriteria,
      @Nullable String scrollId,
      @Nullable Integer count,
      @Nullable Long startTimeMillis,
      @Nullable Long endTimeMillis) {

    Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes =
        opContext.getEntityRegistry().getEntitySpec(entityName).getSearchableFieldTypes();
    final BoolQueryBuilder filterQueryBuilder =
        QueryBuilders.boolQuery()
            .filter(
                ESUtils.buildFilterQuery(
                    filter, true, searchableFieldTypes, opContext, queryFilterRewriteChain));

    if (startTimeMillis != null) {
      Criterion startTimeCriterion =
          buildCriterion(
              MappingsBuilder.TIMESTAMP_MILLIS_FIELD,
              Condition.GREATER_THAN_OR_EQUAL_TO,
              startTimeMillis.toString());

      filterQueryBuilder.filter(
          ESUtils.getQueryBuilderFromCriterion(
              startTimeCriterion, true, searchableFieldTypes, opContext, queryFilterRewriteChain));
    }
    if (endTimeMillis != null) {
      Criterion endTimeCriterion =
          buildCriterion(
              MappingsBuilder.TIMESTAMP_MILLIS_FIELD,
              Condition.LESS_THAN_OR_EQUAL_TO,
              endTimeMillis.toString());
      filterQueryBuilder.filter(
          ESUtils.getQueryBuilderFromCriterion(
              endTimeCriterion, true, searchableFieldTypes, opContext, queryFilterRewriteChain));
    }

    SearchResponse response =
        executeScrollSearchQuery(
            opContext, entityName, aspectName, filterQueryBuilder, sortCriteria, scrollId, count);
    int totalCount = (int) response.getHits().getTotalHits().value;

    List<Pair<EnvelopedAspect, GenericTimeseriesDocument>> resultPairs =
        Arrays.stream(response.getHits().getHits())
            .map(
                hit ->
                    ElasticSearchTimeseriesAspectService.toEnvAspectGenericDocument(opContext, hit))
            .collect(Collectors.toList());

    String nextScrollId = SearchAfterWrapper.nextScrollId(response.getHits().getHits(), count);

    return TimeseriesScrollResult.builder()
        .numResults(totalCount)
        .pageSize(response.getHits().getHits().length)
        .scrollId(nextScrollId)
        .events(resultPairs.stream().map(Pair::getFirst).collect(Collectors.toList()))
        .documents(resultPairs.stream().map(Pair::getSecond).collect(Collectors.toList()))
        .build();
  }

  @Override
  public Map<Urn, Map<String, Map<String, Object>>> raw(
      OperationContext opContext, Map<String, Set<String>> urnAspects) {

    if (urnAspects == null || urnAspects.isEmpty()) {
      return Collections.emptyMap();
    }

    Map<Urn, Map<String, Map<String, Object>>> result = new HashMap<>();

    // Process each URN and its timeseries aspects
    for (Map.Entry<String, Set<String>> entry : urnAspects.entrySet()) {
      String urnString = entry.getKey();
      Set<String> aspectNames =
          Optional.ofNullable(entry.getValue()).orElse(Collections.emptySet()).stream()
              .filter(
                  aspectName -> {
                    AspectSpec aspectSpec = entityRegistry.getAspectSpecs().get(aspectName);
                    return aspectSpec != null && aspectSpec.isTimeseries();
                  })
              .collect(Collectors.toSet());

      if (aspectNames.isEmpty()) {
        continue;
      }

      try {
        Urn urn = UrnUtils.getUrn(urnString);
        String entityName = urn.getEntityType();
        Map<String, Map<String, Object>> aspectDocuments = new HashMap<>();

        // For each aspect, find the latest document
        for (String aspectName : aspectNames) {
          try {
            // Build query to find the latest document for this URN and aspect
            BoolQueryBuilder queryBuilder = QueryBuilders.boolQuery();
            queryBuilder.must(QueryBuilders.termQuery(MappingsBuilder.URN_FIELD, urnString));

            // Build search request
            SearchRequest searchRequest = new SearchRequest();
            SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();

            searchSourceBuilder.query(queryBuilder);
            searchSourceBuilder.size(1); // Only need the latest document
            // Sort by timestamp descending to get the most recent document
            searchSourceBuilder.sort(
                SortBuilders.fieldSort(MappingsBuilder.TIMESTAMP_FIELD).order(SortOrder.DESC));

            searchRequest.source(searchSourceBuilder);

            // Get the index name for this entity and aspect
            String indexName =
                opContext
                    .getSearchContext()
                    .getIndexConvention()
                    .getTimeseriesAspectIndexName(opContext, entityName, aspectName);
            searchRequest.indices(indexName);

            // Execute search
            SearchResponse searchResponse =
                SearchTookMetrics.time(
                    metricUtils,
                    SearchOperation.TIMESERIES,
                    () -> searchClient.search(opContext, searchRequest, RequestOptions.DEFAULT));
            SearchHits hits = searchResponse.getHits();

            if (hits.getTotalHits() != null
                && hits.getTotalHits().value > 0
                && hits.getHits().length > 0) {
              SearchHit latestHit = hits.getHits()[0];
              Map<String, Object> sourceMap = latestHit.getSourceAsMap();

              // Store the raw document for this aspect
              aspectDocuments.put(aspectName, sourceMap);
            }

          } catch (IOException e) {
            log.error(
                "Error fetching latest document for URN: {}, aspect: {}", urnString, aspectName, e);
            // Continue processing other aspects
          }
        }

        // Only add to result if we found documents
        if (!aspectDocuments.isEmpty()) {
          result.put(urn, aspectDocuments);
        }

      } catch (Exception e) {
        log.error("Error parsing URN {} in raw method: {}", urnString, e.getMessage(), e);
        // Continue processing other URNs
      }
    }

    return result;
  }

  private SearchResponse executeScrollSearchQuery(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      @Nonnull final QueryBuilder query,
      @Nonnull List<SortCriterion> sortCriteria,
      @Nullable String scrollId,
      final int count) {

    Object[] sort = null;
    if (scrollId != null) {
      SearchAfterWrapper searchAfterWrapper = SearchAfterWrapper.fromScrollId(scrollId);
      sort = searchAfterWrapper.getSort();
    }

    SearchRequest searchRequest = new SearchRequest();

    SearchSourceBuilder searchSourceBuilder = new SearchSourceBuilder();

    searchSourceBuilder.size(ConfigUtils.applyLimit(timeseriesAspectServiceConfig, count));
    searchSourceBuilder.query(query);
    ESUtils.buildSortOrder(searchSourceBuilder, sortCriteria, List.of(), false);
    searchRequest.source(searchSourceBuilder);
    ESUtils.setSearchAfter(searchSourceBuilder, sort, null, null);

    searchRequest.indices(
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityName, aspectName));

    return opContext.withSpan(
        "scrollAspects_search",
        () -> {
          try {
            return SearchTookMetrics.time(
                metricUtils,
                SearchOperation.TIMESERIES,
                () -> searchClient.search(opContext, searchRequest, RequestOptions.DEFAULT));
          } catch (Exception e) {
            log.error("Search query failed", e);
            throw new ESQueryException("Search query failed:", e);
          }
        },
        MetricUtils.DROPWIZARD_NAME,
        MetricUtils.name(this.getClass(), "scrollAspects_search"));
  }
}
