package com.linkedin.metadata.systemmetadata;

import static com.linkedin.metadata.Constants.SYSTEM_METADATA_SERVICE_INDEX;
import static io.datahubproject.metadata.context.SystemTelemetryContext.TELEMETRY_TRACE_KEY;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableMap;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.SetMode;
import com.linkedin.metadata.config.SystemMetadataServiceConfig;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.run.IngestionRunSummary;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchAfterWrapper;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.shared.MigratableIndexed;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.tasks.GetTaskResponse;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHits;
import org.opensearch.search.aggregations.bucket.filter.ParsedFilter;
import org.opensearch.search.aggregations.bucket.terms.ParsedStringTerms;
import org.opensearch.search.aggregations.bucket.terms.Terms;
import org.opensearch.search.aggregations.metrics.ParsedMax;

@Slf4j
@RequiredArgsConstructor
public class ElasticSearchSystemMetadataService
    implements SystemMetadataService, MigratableIndexed {

  private final ESBulkProcessor _esBulkProcessor;
  private final IndexConvention _indexConvention;
  private final ESSystemMetadataDAO _esDAO;
  private final ESIndexBuilder _indexBuilder;
  @Nonnull private final String elasticIdHashAlgo;
  @Getter private final SystemMetadataServiceConfig systemMetadataServiceConfig;

  private static final String DOC_DELIMETER = "--";
  public static final String INDEX_NAME = SYSTEM_METADATA_SERVICE_INDEX;
  public static final String FIELD_URN = "urn";
  public static final String FIELD_ASPECT = "aspect";
  public static final String FIELD_REMOVED = "removed";
  private static final String FIELD_RUNID = "runId";
  public static final String FIELD_LAST_UPDATED = "lastUpdated";
  private static final String FIELD_REGISTRY_NAME = "registryName";
  private static final String FIELD_REGISTRY_VERSION = "registryVersion";
  private static final Set<String> INDEX_FIELD_SET =
      new HashSet<>(
          Arrays.asList(
              FIELD_URN,
              FIELD_ASPECT,
              FIELD_RUNID,
              FIELD_LAST_UPDATED,
              FIELD_REGISTRY_NAME,
              FIELD_REGISTRY_VERSION));

  private String toDocument(SystemMetadata systemMetadata, String urn, String aspect) {
    final ObjectNode document = JsonNodeFactory.instance.objectNode();

    document.put("urn", urn);
    document.put("aspect", aspect);
    document.put("runId", systemMetadata.getRunId());
    document.put("lastUpdated", systemMetadata.getLastObserved());
    document.put("registryName", systemMetadata.getRegistryName());
    document.put("registryVersion", systemMetadata.getRegistryVersion());
    document.put("removed", false);
    if (systemMetadata.getAspectCreated() != null) {
      document.put("aspectCreatedTime", systemMetadata.getAspectCreated().getTime());
      document.put("aspectCreatedActor", systemMetadata.getAspectCreated().getActor().toString());
    }
    if (systemMetadata.getAspectModified() != null) {
      document.put("aspectModifiedTime", systemMetadata.getAspectModified().getTime());
      document.put("aspectModifiedActor", systemMetadata.getAspectModified().getActor().toString());
    }
    if (systemMetadata.getProperties() != null
        && systemMetadata.getProperties().containsKey(TELEMETRY_TRACE_KEY)) {
      document.put(TELEMETRY_TRACE_KEY, systemMetadata.getProperties().get(TELEMETRY_TRACE_KEY));
    }
    return document.toString();
  }

  private String toDocId(@Nonnull final String urn, @Nonnull final String aspect) {
    String rawDocId = urn + DOC_DELIMETER + aspect;
    try {
      byte[] bytesOfRawDocID = rawDocId.getBytes(StandardCharsets.UTF_8);
      MessageDigest md = MessageDigest.getInstance(elasticIdHashAlgo);
      byte[] thedigest = md.digest(bytesOfRawDocID);
      return Base64.getEncoder().encodeToString(thedigest);
    } catch (NoSuchAlgorithmException e) {
      e.printStackTrace();
      return rawDocId;
    }
  }

  @Override
  public ESIndexBuilder getIndexBuilder() {
    return _indexBuilder;
  }

  @Override
  public void deleteAspect(@Nonnull OperationContext opContext, String urn, String aspect) {
    _esDAO.deleteByUrnAspect(opContext, urn, aspect);
  }

  @Override
  public Optional<GetTaskResponse> getTaskStatus(
      @Nonnull OperationContext opContext, @Nonnull String nodeId, long taskId) {
    return _esDAO.getTaskStatus(opContext, nodeId, taskId);
  }

  @Override
  public void deleteUrn(@Nonnull OperationContext opContext, String urn) {
    _esDAO.deleteByUrn(opContext, urn);
  }

  @Override
  public void setDocStatus(@Nonnull OperationContext opContext, String urn, boolean removed) {
    // searchBy findByParams
    // If status.removed -> false (from removed to not removed) --> get soft deleted entities.
    // If status.removed -> true (from not removed to removed) --> do not get soft deleted entities.
    final List<AspectRowSummary> aspectList =
        findByParams(
            opContext,
            ImmutableMap.of("urn", urn),
            !removed,
            0,
            systemMetadataServiceConfig.getLimit().getResults().getApiDefault());
    // for each -> toDocId and set removed to true for all
    aspectList.forEach(
        aspect -> {
          final String docId = toDocId(aspect.getUrn(), aspect.getAspectName());
          final ObjectNode document = JsonNodeFactory.instance.objectNode();
          document.put("removed", removed);
          _esDAO.upsertDocument(opContext, docId, document.toString());
        });
  }

  @Override
  public void insert(
      @Nonnull OperationContext opContext,
      @Nullable SystemMetadata systemMetadata,
      String urn,
      String aspect) {
    if (systemMetadata == null) {
      return;
    }

    String docId = toDocId(urn, aspect);

    String document = toDocument(systemMetadata, urn, aspect);
    _esDAO.upsertDocument(opContext, docId, document);
  }

  @Override
  public List<AspectRowSummary> findByRunId(
      @Nonnull OperationContext opContext,
      String runId,
      boolean includeSoftDeleted,
      int from,
      @Nullable Integer size) {
    return findByParams(
        opContext, Collections.singletonMap(FIELD_RUNID, runId), includeSoftDeleted, from, size);
  }

  @Override
  public List<AspectRowSummary> findByRunIdAfter(
      @Nonnull OperationContext opContext,
      String runId,
      boolean includeSoftDeleted,
      @Nullable AspectRowSummary after,
      @Nullable Integer size) {
    final BoolQueryBuilder query =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery(FIELD_RUNID, runId));
    // scroll sorts by (urn, aspect), one document per pair, so the last row is the cursor.
    final String scrollId =
        after == null
            ? null
            : new SearchAfterWrapper(new Object[] {after.getUrn(), after.getAspectName()}, null, 0L)
                .toScrollId();
    final SearchResponse response =
        _esDAO.scroll(opContext, query, includeSoftDeleted, scrollId, null, null, size);
    if (response == null) {
      // scroll logs the failure and returns null. Read as an empty page, it would end a rollback
      // early and report the run as rolled back with rows still left.
      throw new IllegalStateException(
          String.format("Could not read the rows of run %s from the system metadata index", runId));
    }
    return toAspectRowSummary(response);
  }

  @Override
  public List<AspectRowSummary> findByUrn(
      @Nonnull OperationContext opContext,
      String urn,
      boolean includeSoftDeleted,
      int from,
      @Nullable Integer size) {
    return findByParams(
        opContext, Collections.singletonMap(FIELD_URN, urn), includeSoftDeleted, from, size);
  }

  @Override
  public List<AspectRowSummary> findByParams(
      @Nonnull OperationContext opContext,
      Map<String, String> systemMetaParams,
      boolean includeSoftDeleted,
      int from,
      @Nullable Integer size) {
    SearchResponse searchResponse =
        _esDAO.findByParams(opContext, systemMetaParams, includeSoftDeleted, from, size);
    return toAspectRowSummary(searchResponse);
  }

  @Override
  public List<AspectRowSummary> findAspectsByUrn(
      @Nonnull OperationContext opContext,
      @Nonnull Urn urn,
      @Nonnull List<String> aspects,
      boolean includeSoftDeleted) {
    BoolQueryBuilder boolQueryBuilder = QueryBuilders.boolQuery();
    boolQueryBuilder.filter(QueryBuilders.termQuery(FIELD_URN, urn.toString()));
    boolQueryBuilder.filter(QueryBuilders.termsQuery(FIELD_ASPECT, aspects));
    SearchResponse searchResponse =
        _esDAO.scroll(
            opContext, boolQueryBuilder, includeSoftDeleted, null, null, null, aspects.size());
    return toAspectRowSummary(searchResponse);
  }

  @Override
  public List<AspectRowSummary> findByRegistry(
      @Nonnull OperationContext opContext,
      String registryName,
      String registryVersion,
      boolean includeSoftDeleted,
      int from,
      @Nullable Integer size) {
    Map<String, String> registryParams = new HashMap<>();
    registryParams.put(FIELD_REGISTRY_NAME, registryName);
    registryParams.put(FIELD_REGISTRY_VERSION, registryVersion);
    return findByParams(opContext, registryParams, includeSoftDeleted, from, size);
  }

  @Override
  public List<IngestionRunSummary> listRuns(
      @Nonnull OperationContext opContext,
      Integer pageOffset,
      Integer pageSize,
      boolean includeSoftDeleted) {
    SearchResponse response = _esDAO.findRuns(opContext, pageOffset, pageSize);
    List<? extends Terms.Bucket> buckets =
        ((ParsedStringTerms) response.getAggregations().get("runId")).getBuckets();

    if (!includeSoftDeleted) {
      buckets.removeIf(
          bucket -> {
            long totalDocs = bucket.getDocCount();
            long softDeletedDocs =
                ((ParsedFilter) bucket.getAggregations().get("removed")).getDocCount();
            return totalDocs == softDeletedDocs;
          });
    }

    // TODO(gabe-lyons): add sample urns
    return buckets.stream()
        .map(
            bucket -> {
              IngestionRunSummary entry = new IngestionRunSummary();
              entry.setRunId(bucket.getKeyAsString());
              entry.setTimestamp(
                  (long) ((ParsedMax) bucket.getAggregations().get("maxTimestamp")).getValue());
              entry.setRows(bucket.getDocCount());
              return entry;
            })
        .collect(Collectors.toList());
  }

  @Override
  public void reindexAll(
      @Nonnull final OperationContext opContext,
      Collection<Pair<Urn, StructuredPropertyDefinition>> properties) {
    log.info("Setting up system metadata index");
    try {
      for (ReindexConfig config : buildReindexConfigs(opContext, properties)) {
        _indexBuilder.buildIndex(opContext, config);
      }
    } catch (IOException ie) {
      throw new RuntimeException("Could not configure system metadata index", ie);
    }
  }

  @Override
  public List<ReindexConfig> buildReindexConfigs(
      @Nonnull final OperationContext opContext,
      Collection<Pair<Urn, StructuredPropertyDefinition>> properties)
      throws IOException {
    return buildReindexConfigsFor(opContext, properties, _indexBuilder, UnaryOperator.identity());
  }

  @Override
  public List<ReindexConfig> buildReindexConfigsFor(
      @Nonnull final OperationContext opContext,
      Collection<Pair<Urn, StructuredPropertyDefinition>> properties,
      @Nonnull final ESIndexBuilder targetBuilder,
      @Nonnull final UnaryOperator<String> nameRewriter)
      throws IOException {
    return List.of(
        targetBuilder.buildReindexState(
            opContext,
            nameRewriter.apply(
                _indexConvention.getIndexName(
                    opContext, SearchComponent.SYSTEM_METADATA, INDEX_NAME)),
            SystemMetadataMappingsBuilder.getMappings(),
            Collections.emptyMap()));
  }

  @Nonnull
  @Override
  public Set<String> getGlobalIndexNames(@Nonnull OperationContext opContext) {
    return Set.of(
        _indexConvention.getIndexName(opContext, SearchComponent.SYSTEM_METADATA, INDEX_NAME));
  }

  @Override
  public void clear(@Nonnull OperationContext opContext) {
    // Instead of deleting all documents (inefficient), delete and recreate the index
    String indexName =
        _indexConvention.getIndexName(opContext, SearchComponent.SYSTEM_METADATA, INDEX_NAME);
    try {
      // Build a config with the correct target mappings for recreation
      ReindexConfig config =
          _indexBuilder.buildReindexState(
              opContext,
              indexName,
              SystemMetadataMappingsBuilder.getMappings(),
              Collections.emptyMap());

      // Use clearIndex which handles deletion and recreation
      _indexBuilder.clearIndex(opContext, indexName, config);

      log.info("Cleared index {} by deleting and recreating it", indexName);
    } catch (IOException e) {
      log.error("Failed to clear index {}", indexName, e);
      throw new RuntimeException("Failed to clear index: " + indexName, e);
    }
  }

  @Override
  public Map<Urn, Map<String, Map<String, Object>>> raw(
      OperationContext opContext, Map<String, Set<String>> urnAspects) {

    if (urnAspects == null || urnAspects.isEmpty()) {
      return Collections.emptyMap();
    }

    Map<Urn, Map<String, Map<String, Object>>> result = new HashMap<>();

    // Build a list of all document IDs we need to fetch
    List<String> docIds = new ArrayList<>();
    for (Map.Entry<String, Set<String>> entry : urnAspects.entrySet()) {
      String urnString = entry.getKey();
      Set<String> aspects = entry.getValue();

      if (aspects != null && !aspects.isEmpty()) {
        for (String aspect : aspects) {
          docIds.add(toDocId(urnString, aspect));
        }
      }
    }

    if (docIds.isEmpty()) {
      return Collections.emptyMap();
    }

    // Query for all documents by their IDs
    BoolQueryBuilder query = QueryBuilders.boolQuery();
    query.filter(QueryBuilders.idsQuery().addIds(docIds.toArray(new String[0])));

    // Use scroll to retrieve all matching documents
    SearchResponse searchResponse =
        _esDAO.scroll(
            opContext,
            query,
            true,
            null, // scrollId
            null, // pitId
            null, // keepAlive
            systemMetadataServiceConfig.getLimit().getResults().getApiDefault());

    if (searchResponse != null && searchResponse.getHits() != null) {
      SearchHits hits = searchResponse.getHits();

      // Process each hit
      Arrays.stream(hits.getHits())
          .forEach(
              hit -> {
                Map<String, Object> sourceMap = hit.getSourceAsMap();
                String urnString = (String) sourceMap.get(FIELD_URN);
                String aspectName = (String) sourceMap.get(FIELD_ASPECT);

                if (urnString != null && aspectName != null) {
                  try {
                    Urn urn = UrnUtils.getUrn(urnString);

                    // Get or create the aspect map for this URN
                    Map<String, Map<String, Object>> aspectDocuments =
                        result.computeIfAbsent(urn, k -> new HashMap<>());

                    // Store the raw document for this aspect
                    aspectDocuments.put(aspectName, sourceMap);

                  } catch (Exception e) {
                    log.error("Error parsing URN {} in raw method: {}", urnString, e.getMessage());
                  }
                }
              });
    }

    return result;
  }

  private static List<AspectRowSummary> toAspectRowSummary(SearchResponse searchResponse) {
    if (searchResponse != null) {
      SearchHits hits = searchResponse.getHits();
      return Arrays.stream(hits.getHits())
          .map(
              hit -> {
                Map<String, Object> values = hit.getSourceAsMap();
                AspectRowSummary summary = new AspectRowSummary();
                summary.setRunId((String) values.get(FIELD_RUNID));
                summary.setAspectName((String) values.get(FIELD_ASPECT));
                summary.setUrn((String) values.get(FIELD_URN));
                Object timestamp = values.get(FIELD_LAST_UPDATED);
                if (timestamp instanceof Long) {
                  summary.setTimestamp((Long) timestamp);
                } else if (timestamp instanceof Integer) {
                  summary.setTimestamp(Long.valueOf((Integer) timestamp));
                }
                summary.setKeyAspect(((String) values.get(FIELD_ASPECT)).endsWith("Key"));
                summary.setTelemetryTraceId(
                    (String) values.get(TELEMETRY_TRACE_KEY), SetMode.IGNORE_NULL);
                return summary;
              })
          .collect(Collectors.toList());
    } else {
      return Collections.emptyList();
    }
  }

  @Nonnull
  @Override
  public KeyAspectCount countByKeyAspect(
      @Nonnull OperationContext opContext, @Nonnull String keyAspectName) {
    return _esDAO.countByKeyAspect(opContext, keyAspectName);
  }

  @Nonnull
  @Override
  public Map<String, KeyAspectCount> countByKeyAspects(
      @Nonnull OperationContext opContext, @Nonnull List<String> keyAspectNames) {
    return _esDAO.countByKeyAspects(opContext, keyAspectNames);
  }

  /** search_after keep-alive of a record scan, as entity consistency checks used before. */
  static final String SCROLL_RECORDS_KEEP_ALIVE = "5m";

  @Nonnull
  @Override
  public SystemMetadataScrollResult scrollRecords(
      @Nonnull OperationContext opContext, @Nonnull SystemMetadataScrollRequest request) {
    final SearchResponse response =
        _esDAO.scroll(
            opContext,
            SystemMetadataScrollQueries.toQuery(request),
            request.includeSoftDeleted(),
            request.scrollId(),
            null,
            SCROLL_RECORDS_KEEP_ALIVE,
            request.batchSize());
    // scroll logs a failed search and returns null. Read as an empty page, it would end the scan.
    if (response == null) {
      throw new IllegalStateException("System metadata scroll returned no response");
    }
    if (response.getHits() == null || response.getHits().getHits() == null) {
      throw new IllegalStateException(
          "System metadata scroll for " + request.entityType() + " returned no hits");
    }
    return SystemMetadataScrollQueries.toResult(response);
  }

  @Nonnull
  @Override
  public Optional<Long> countRecords(
      @Nonnull OperationContext opContext, @Nonnull SystemMetadataScrollRequest request) {
    return _esDAO.count(
        opContext, SystemMetadataScrollQueries.toQuery(request), request.includeSoftDeleted());
  }
}
