package com.linkedin.metadata.search.elasticsearch.query.v3;

import com.linkedin.search.template.SearchTemplateSearchType;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.search.aggregations.AggregationBuilder;
import org.opensearch.search.rescore.QueryRescorerBuilder;
import org.opensearch.search.sort.SortBuilder;

/**
 * Immutable output of rendering one Search V3 template. {@code searchType} is the resolved template
 * override. Null means the template request uses query-then-fetch. {@code synonyms} holds the
 * synonyms, after the synonym cap, that the body or clauses read from a synonym list as they
 * rendered: they searched each of them, so matched fields take them too. A loop in a branch the
 * query does not take reads none. {@code rescore} is the parsed raw {@code rescore}, kept for
 * inspection. The request applier attaches a rescorer only through {@code engineStage}: the raw
 * {@code rescore}, or the engine stage ({@code ranking.rescore}), which compiles only then. Either
 * counts toward the leaf limit only when it is attached. It is null when the template has neither
 * or the request scrolls.
 */
public record RenderedSearchTemplate(
    @Nonnull QueryBuilder query,
    @Nullable QueryRescorerBuilder rescore,
    @Nullable List<AggregationBuilder> aggregations,
    @Nullable List<SortBuilder<?>> sorts,
    @Nonnull List<String> highlights,
    boolean matchedFields,
    @Nonnull List<String> queriedFields,
    @Nonnull String originalQuery,
    @Nonnull Map<String, NamedClause> namedClauses,
    int estimatedClauses,
    @Nonnull List<String> sourceFields,
    @Nonnull List<String> matchTierFields,
    @Nonnull Map<String, List<String>> queriedFieldSources,
    @Nullable SearchTemplateSearchType searchType,
    @Nonnull List<String> synonyms,
    @Nullable EngineStage engineStage) {

  public RenderedSearchTemplate {
    highlights = List.copyOf(highlights);
    queriedFields = List.copyOf(queriedFields);
    namedClauses = Map.copyOf(namedClauses);
    sourceFields = List.copyOf(sourceFields);
    matchTierFields = List.copyOf(matchTierFields);
    Map<String, List<String>> sources = new LinkedHashMap<>();
    queriedFieldSources.forEach((label, paths) -> sources.put(label, List.copyOf(paths)));
    queriedFieldSources = Map.copyOf(sources);
    aggregations = aggregations == null ? null : List.copyOf(aggregations);
    sorts = sorts == null ? null : List.copyOf(sorts);
    synonyms = List.copyOf(synonyms);
  }

  public record NamedClause(
      @Nonnull String urn, @Nonnull String path, @Nonnull String subfield, boolean analyzed) {}
}
