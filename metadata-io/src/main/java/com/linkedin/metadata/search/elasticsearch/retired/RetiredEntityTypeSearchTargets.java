package com.linkedin.metadata.search.elasticsearch.retired;

import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.graph.elastic.utils.GraphQueryConstants;
import com.linkedin.metadata.search.elasticsearch.SearchClients;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;

/**
 * The documents a retired entity type leaves in shared indices, as by-query targets: documents to
 * delete, and graph edges that stay but name the type as {@code via}. Each query matches on a
 * keyword field that holds the type or a urn of it, so it needs no registry entry for the type.
 *
 * <p>Every index name comes from the operation's index convention, so a target never reaches
 * another tenant's indices. Matching on the type ignores case, as entity names are unique ignoring
 * case and search filters on the type ignore it too. A target lists only indices that exist.
 */
public final class RetiredEntityTypeSearchTargets {

  private static final String FIELDS_PARAM = "fields";

  /**
   * Removes {@code via} and its status from each edge of {@link #graphVia}. Neither is part of an
   * edge's id, so the edge keeps its id and routing, and stays.
   */
  public static final ByQueryChange CLEAR_GRAPH_VIA =
      ByQueryChange.update(
          new Script(
              ScriptType.INLINE,
              Script.DEFAULT_SCRIPT_LANG,
              "for (def field : params." + FIELDS_PARAM + ") { ctx._source.remove(field); }",
              Map.of(FIELDS_PARAM, List.of(Edge.EDGE_FIELD_VIA, Edge.EDGE_FIELD_VIA_STATUS))));

  private RetiredEntityTypeSearchTargets() {}

  /**
   * The type's documents in the Search V3 entity indices, which stay. Covers the index of every
   * search group in the registry, and the index keyed by the type itself, where a build that gives
   * each type without a group its own index kept them.
   */
  @Nonnull
  public static DeleteByQueryTarget v3Documents(
      OperationContext opContext, @Nonnull final String entityType) {
    final IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    final Set<String> candidates = new LinkedHashSet<>();
    for (String key : V3IndexKeys.groupEntitySpecs(opContext.getEntityRegistry()).keySet()) {
      candidates.add(convention.getEntityIndexNameV3(opContext, key));
    }
    candidates.add(convention.getEntityIndexNameV3(opContext, entityType));
    return new DeleteByQueryTarget(
        SearchComponent.SEARCH_V3,
        existing(opContext, SearchComponent.SEARCH_V3, candidates),
        typeQuery(MappingConstants.ENTITY_TYPE_FIELD, entityType));
  }

  /**
   * Graph edges whose source or destination is of the type, or that an entity of the type owns,
   * such as column-level lineage between two other entities that the type's aspect wrote.
   */
  @Nonnull
  public static DeleteByQueryTarget graphEdges(
      OperationContext opContext, @Nonnull final String entityType) {
    return new DeleteByQueryTarget(
        SearchComponent.GRAPH, graphIndices(opContext), graphEdgesQuery(entityType));
  }

  /**
   * Graph edges that stay, whose {@code via} is an entity of the type: lineage between two other
   * entities that passed through it. Edges {@link #graphEdges} matches are left out, so the two
   * targets never count the same edge.
   */
  @Nonnull
  public static DeleteByQueryTarget graphVia(
      OperationContext opContext, @Nonnull final String entityType) {
    return new DeleteByQueryTarget(
        SearchComponent.GRAPH,
        graphIndices(opContext),
        QueryBuilders.boolQuery()
            .filter(urnQuery(Edge.EDGE_FIELD_VIA, entityType))
            .mustNot(graphEdgesQuery(entityType)));
  }

  /** System metadata rows of the type's urns. */
  @Nonnull
  public static DeleteByQueryTarget systemMetadata(
      OperationContext opContext, @Nonnull final String entityType) {
    return new DeleteByQueryTarget(
        SearchComponent.SYSTEM_METADATA,
        systemMetadataIndices(opContext),
        urnQuery(ElasticSearchSystemMetadataService.FIELD_URN, entityType));
  }

  /**
   * The system metadata index, if it exists, with its reindex backing and rollback copies: a copy
   * kept for a swap-back still holds the rows.
   */
  @Nonnull
  static List<String> systemMetadataIndices(OperationContext opContext) {
    final String index =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getIndexName(
                opContext,
                SearchComponent.SYSTEM_METADATA,
                ElasticSearchSystemMetadataService.INDEX_NAME);
    return RetiredEntityTypeIndices.indexAndCopies(
        opContext, SearchComponent.SYSTEM_METADATA, index, new ArrayList<>());
  }

  /**
   * The graph index, if it exists, with its reindex backing and rollback copies: a copy kept for a
   * swap-back still holds the edges.
   */
  @Nonnull
  static List<String> graphIndices(OperationContext opContext) {
    final String index =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getIndexName(opContext, SearchComponent.GRAPH, ElasticSearchGraphService.INDEX_NAME);
    // Names the wildcard matches that aren't copies belong to other indices, so they're dropped.
    return RetiredEntityTypeIndices.indexAndCopies(
        opContext, SearchComponent.GRAPH, index, new ArrayList<>());
  }

  @Nonnull
  private static QueryBuilder graphEdgesQuery(@Nonnull final String entityType) {
    return QueryBuilders.boolQuery()
        .should(typeQuery(GraphQueryConstants.SOURCE_TYPE, entityType))
        .should(typeQuery(GraphQueryConstants.DESTINATION_TYPE, entityType))
        .should(urnQuery(Edge.EDGE_FIELD_LIFECYCLE_OWNER, entityType))
        .minimumShouldMatch(1);
  }

  @Nonnull
  static QueryBuilder typeQuery(@Nonnull final String field, @Nonnull final String entityType) {
    return QueryBuilders.termQuery(field, entityType).caseInsensitive(true);
  }

  /** A keyword field that holds a urn of the type. */
  @Nonnull
  static QueryBuilder urnQuery(@Nonnull final String field, @Nonnull final String entityType) {
    return QueryBuilders.prefixQuery(field, "urn:li:" + entityType + ":").caseInsensitive(true);
  }

  @Nonnull
  private static List<String> existing(
      OperationContext opContext,
      @Nonnull final SearchComponent component,
      @Nonnull final Set<String> candidates) {
    final SearchClientShim<?> client = SearchClients.forComponent(opContext, component);
    final List<String> indices = new ArrayList<>();
    for (String index : candidates) {
      try {
        if (client.indexExists(opContext, new GetIndexRequest(index), RequestOptions.DEFAULT)) {
          indices.add(index);
        }
      } catch (IOException e) {
        throw new IllegalStateException("Couldn't check whether index " + index + " exists", e);
      }
    }
    return indices;
  }
}
