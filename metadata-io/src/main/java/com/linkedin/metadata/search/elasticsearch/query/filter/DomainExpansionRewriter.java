package com.linkedin.metadata.search.elasticsearch.query.filter;

import static com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriterSearchType.AUTOCOMPLETE;
import static com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriterSearchType.FULLTEXT_SEARCH;
import static com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriterSearchType.STRUCTURED_SEARCH;

import com.linkedin.metadata.config.resolver.ConfigKeyConstants;
import com.linkedin.metadata.config.search.QueryFilterRewriterConfiguration;
import com.linkedin.metadata.graph.cache.EntityGraphBinding;
import com.linkedin.metadata.graph.cache.KnownEntityGraph;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.client.HierarchyBindings;
import com.linkedin.metadata.graph.cache.client.HierarchyReadSpec;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Getter;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;

@Builder
public class DomainExpansionRewriter extends BaseQueryFilterRewriter {

  @Getter
  private final Set<QueryFilterRewriterSearchType> rewriterSearchTypes =
      Set.of(AUTOCOMPLETE, FULLTEXT_SEARCH, STRUCTURED_SEARCH);

  @Builder.Default private Condition defaultCondition = Condition.DESCENDANTS_INCL;

  /**
   * Startup value of {@code searchService.queryFilterRewriter.domainExpansion.includeDataProducts};
   * a per-operation override takes precedence.
   */
  @Builder.Default private boolean includeDataProducts = false;

  @Nonnull private final QueryFilterRewriterConfiguration.ExpansionRewriterConfiguration config;

  @Nonnull
  @Override
  public Set<String> getRewriterFieldNames() {
    return Set.of("domains.keyword");
  }

  @Nonnull
  @Override
  protected Set<String> rewriterFieldNames(@Nonnull OperationContext opContext) {
    return withSearchV3FilterField(opContext, "domains", getRewriterFieldNames());
  }

  @Nonnull
  @Override
  protected Optional<EntityGraphBinding> resolveEntityGraphBinding(
      @Nonnull OperationContext opContext) {
    Optional<HierarchyReadSpec> spec =
        HierarchyBindings.resolveByFilterFieldWithFallback(
            opContext, "domains.keyword", KnownEntityGraph.DOMAIN);
    return spec.map(HierarchyReadSpec::getBinding);
  }

  private boolean isIncludeDataProductsEnabled(OperationContext opContext) {
    return opContext.getConfig(
        ConfigKeyConstants.SearchService.QueryFilterRewriter.DomainExpansion.INCLUDE_DATA_PRODUCTS,
        includeDataProducts);
  }

  @Override
  public <T extends QueryBuilder> T rewrite(
      @Nonnull OperationContext opContext,
      @Nonnull QueryFilterRewriterContext rewriterContext,
      @Nullable T filterQuery) {

    if (filterQuery != null && isQueryTimeEnabled(rewriterContext)) {
      switch (rewriterContext.getCondition() == null
          ? defaultCondition
          : rewriterContext.getCondition()) {
        case DESCENDANTS_INCL:
          T expanded =
              expandUrnsByGraph(
                  opContext,
                  filterQuery,
                  Set.of("IsPartOf"),
                  RelationshipDirection.INCOMING,
                  config.getPageSize(),
                  config.getLimit());
          // Only an explicitly set Within: a null condition falls back to defaultCondition for
          // plain equality filters, which must not pick up data product assets.
          if (rewriterContext.getCondition() == Condition.DESCENDANTS_INCL
              && isIncludeDataProductsEnabled(opContext)) {
            return (T)
                DomainDataProductExpansion.apply(
                    opContext,
                    metricUtils,
                    expanded,
                    rewriterFieldNames(opContext),
                    config.getPageSize(),
                    config.getLimit());
          }
          return expanded;
        case ANCESTORS_INCL:
          return expandUrnsByGraph(
              opContext,
              filterQuery,
              Set.of("IsPartOf"),
              RelationshipDirection.OUTGOING,
              config.getPageSize(),
              config.getLimit());
        case RELATED_INCL:
          if (filterQuery instanceof TermsQueryBuilder termsQueryBuilder) {
            Optional<TermsQueryBuilder> cached =
                tryExpandTermsViaEntityGraphCache(
                    opContext,
                    termsQueryBuilder,
                    List.of(TraversalDirection.REVERSE, TraversalDirection.FORWARD),
                    config.getLimit());
            if (cached.isPresent()) {
              return (T) cached.get();
            }
          }
          // UNDIRECTED doesn't work at the graph service layer
          // RelationshipDirection.UNDIRECTED;
          T descendantQuery =
              expandUrnsByGraph(
                  opContext,
                  filterQuery,
                  Set.of("IsPartOf"),
                  RelationshipDirection.INCOMING,
                  config.getPageSize(),
                  config.getLimit());
          return expandUrnsByGraph(
              opContext,
              descendantQuery,
              Set.of("IsPartOf"),
              RelationshipDirection.OUTGOING,
              config.getPageSize(),
              config.getLimit());
      }
    }

    return filterQuery;
  }
}
