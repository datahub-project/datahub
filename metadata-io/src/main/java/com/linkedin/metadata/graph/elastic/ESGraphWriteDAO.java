package com.linkedin.metadata.graph.elastic;

import static com.linkedin.metadata.Constants.READ_ONLY_LOG;
import static com.linkedin.metadata.graph.elastic.ElasticSearchGraphService.INDEX_NAME;
import static com.linkedin.metadata.graph.elastic.utils.GraphQueryUtils.buildQuery;

import com.linkedin.metadata.config.search.GraphQueryConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.GraphFilters;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.action.delete.DeleteRequest;
import org.opensearch.action.update.UpdateRequest;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.reindex.BulkByScrollResponse;
import org.opensearch.script.Script;

@Slf4j
@RequiredArgsConstructor
public class ESGraphWriteDAO {
  private final IndexConvention indexConvention;
  private final ESBulkProcessor bulkProcessor;
  private final int numRetries;
  private final GraphQueryConfiguration graphQueryConfiguration;
  private boolean canWrite = true;

  public void setWritable(boolean writable) {
    canWrite = writable;
  }

  /**
   * Updates or inserts the given search document.
   *
   * @param document the document to update / insert
   * @param docId the ID of the document
   */
  public void upsertDocument(
      @Nonnull OperationContext opContext, @Nonnull String docId, @Nonnull String document) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    final UpdateRequest updateRequest =
        new UpdateRequest(
                indexConvention.getIndexName(opContext, SearchComponent.GRAPH, INDEX_NAME), docId)
            .detectNoop(false)
            .docAsUpsert(true)
            .doc(document, XContentType.JSON)
            .retryOnConflict(numRetries);
    // Route by docId (hash of source + relationshipType + destination + lifecycleOwner)
    // so remove+add pairs on the same edge land on the same bulk processor thread.
    // Otherwise same-docId writes race on OpenSearch's seqNo and retryOnConflict
    // cannot converge — the losing write is silently dropped.
    bulkProcessor.add(opContext, docId, updateRequest);
  }

  /**
   * Deletes the given search document.
   *
   * @param docId the ID of the document
   */
  public void deleteDocument(@Nonnull OperationContext opContext, @Nonnull String docId) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    final DeleteRequest deleteRequest =
        new DeleteRequest(
                indexConvention.getIndexName(opContext, SearchComponent.GRAPH, INDEX_NAME))
            .id(docId);
    // Route by docId — see upsertDocument above.
    bulkProcessor.add(opContext, docId, deleteRequest);
  }

  @Nullable
  public BulkByScrollResponse deleteByQuery(
      @Nonnull final OperationContext opContext, @Nonnull final GraphFilters graphFilters) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return null;
    }
    return deleteByQuery(opContext, graphFilters, null);
  }

  @Nullable
  public BulkByScrollResponse deleteByQuery(
      @Nonnull final OperationContext opContext,
      @Nonnull final GraphFilters graphFilters,
      String lifecycleOwner) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return null;
    }
    // Soft-deleting an owner marks its edges removed; they must still go when it is hard-deleted.
    final OperationContext queryContext =
        lifecycleOwner == null
            ? opContext
            : opContext.withSearchFlags(flags -> flags.setIncludeSoftDeleted(true));
    BoolQueryBuilder finalQuery =
        buildQuery(queryContext, graphQueryConfiguration, graphFilters, lifecycleOwner);

    return bulkProcessor
        .deleteByQuery(
            opContext,
            finalQuery,
            indexConvention.getIndexName(opContext, SearchComponent.GRAPH, INDEX_NAME))
        .orElse(null);
  }

  /** Deletes the matching edges, soft-deleted ones included, except the documents in keptDocIds. */
  @Nullable
  public BulkByScrollResponse deleteByQueryExcept(
      @Nonnull final OperationContext opContext,
      @Nonnull final GraphFilters graphFilters,
      @Nonnull final Set<String> keptDocIds) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return null;
    }
    final BoolQueryBuilder finalQuery =
        buildQuery(
            opContext.withSearchFlags(flags -> flags.setIncludeSoftDeleted(true)),
            graphQueryConfiguration,
            graphFilters);
    if (!keptDocIds.isEmpty()) {
      finalQuery.mustNot(QueryBuilders.idsQuery().addIds(keptDocIds.toArray(String[]::new)));
    }
    return bulkProcessor
        .deleteByQuery(
            opContext,
            finalQuery,
            indexConvention.getIndexName(opContext, SearchComponent.GRAPH, INDEX_NAME))
        .orElse(null);
  }

  @Nullable
  public BulkByScrollResponse updateByQuery(
      @Nonnull OperationContext opContext,
      @Nonnull Script script,
      @Nonnull final QueryBuilder query) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return null;
    }
    return bulkProcessor
        .updateByQuery(
            opContext,
            script,
            query,
            indexConvention.getIndexName(opContext, SearchComponent.GRAPH, INDEX_NAME))
        .orElse(null);
  }
}
