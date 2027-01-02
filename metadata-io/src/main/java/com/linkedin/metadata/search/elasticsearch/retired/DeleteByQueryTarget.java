package com.linkedin.metadata.search.elasticsearch.retired;

import com.linkedin.metadata.config.search.SearchComponent;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nonnull;
import org.opensearch.index.query.QueryBuilder;

/**
 * Documents to delete by query: the indices that hold them, on the cluster that serves {@code
 * component}, and the query that matches them.
 *
 * @param component the search component whose cluster holds {@code indices}
 * @param indices existing indices or aliases to delete from; empty when none exists
 * @param query matches the documents to delete
 */
public record DeleteByQueryTarget(
    @Nonnull SearchComponent component,
    @Nonnull List<String> indices,
    @Nonnull QueryBuilder query) {

  public DeleteByQueryTarget {
    Objects.requireNonNull(component, "component");
    indices = List.copyOf(indices);
    Objects.requireNonNull(query, "query");
  }
}
