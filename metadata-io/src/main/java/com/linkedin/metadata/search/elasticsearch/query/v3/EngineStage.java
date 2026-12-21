package com.linkedin.metadata.search.elasticsearch.query.v3;

import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.search.rescore.QueryRescorerBuilder;

/**
 * The rescorer of one render, the raw {@code rescore} or the engine stage ({@code
 * ranking.rescore}), checked against the leaf limit, and for the engine stage compiled, only when
 * the request attaches it. A request sorted by anything but the score, a count, or a scroll never
 * attaches it, so for them it neither compiles, nor reads field mappings, nor counts against the
 * leaf limit. A shadow and a dry render that do not scroll attach it as a page in relevance order
 * does. Each attach compiles anew.
 */
public final class EngineStage {
  private final Supplier<QueryRescorerBuilder> compile;

  EngineStage(@Nonnull Supplier<QueryRescorerBuilder> compile) {
    this.compile = compile;
  }

  /**
   * Compiles the rescorer for this render.
   *
   * @return the rescorer, or null when no signal yields a function for this query
   * @throws com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException when
   *     the query and the rescorer together exceed the leaf limit, or this build cannot run the
   *     engine stage; either is counted as a render failure
   */
  @Nullable
  public QueryRescorerBuilder attach() {
    return compile.get();
  }
}
