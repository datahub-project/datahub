package com.linkedin.metadata.search.elasticsearch.query;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.IdsQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.TermQueryBuilder;

/**
 * Reads the by-document request that fetches the final page's matched-field source: one {@code
 * should} clause per index, each a {@code filter} of that index's {@code _index} term and the ids
 * of the page rows it holds.
 */
public final class MatchedFieldSourceRequests {

  private MatchedFieldSourceRequests() {}

  /**
   * The page's document ids by index, or {@code null} when the request is not a matched-field
   * source fetch.
   */
  @Nullable
  public static Map<String, Set<String>> idsByIndex(@Nonnull SearchRequest request) {
    if (request.source() == null
        || !(request.source().query() instanceof BoolQueryBuilder query)
        || query.should().isEmpty()) {
      return null;
    }
    Map<String, Set<String>> idsByIndex = new HashMap<>();
    for (QueryBuilder clause : query.should()) {
      if (!(clause instanceof BoolQueryBuilder perIndex)) {
        return null;
      }
      String index = null;
      Set<String> ids = null;
      for (QueryBuilder filter : perIndex.filter()) {
        if (filter instanceof TermQueryBuilder term && "_index".equals(term.fieldName())) {
          index = String.valueOf(term.value());
        } else if (filter instanceof IdsQueryBuilder idsQuery) {
          ids = idsQuery.ids();
        }
      }
      if (index == null || ids == null) {
        return null;
      }
      idsByIndex.put(index, ids);
    }
    return idsByIndex;
  }

  public static boolean isMatchedFieldSourceFetch(@Nonnull SearchRequest request) {
    return idsByIndex(request) != null;
  }
}
