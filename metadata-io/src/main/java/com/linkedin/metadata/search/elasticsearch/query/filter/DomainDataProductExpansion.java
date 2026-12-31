package com.linkedin.metadata.search.elasticsearch.query.filter;

import static com.linkedin.metadata.Constants.DATA_PRODUCT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DOMAIN_ENTITY_NAME;
import static com.linkedin.metadata.search.utils.ESUtils.KEYWORD_SUFFIX;
import static com.linkedin.metadata.search.utils.QueryUtils.EMPTY_FILTER;
import static com.linkedin.metadata.search.utils.QueryUtils.newDisjunctiveFilter;
import static com.linkedin.metadata.search.utils.QueryUtils.newRelationshipFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.graph.cache.EntityGraphBinding;
import com.linkedin.metadata.graph.cache.GraphReadResult;
import com.linkedin.metadata.graph.cache.KnownEntityGraph;
import com.linkedin.metadata.graph.cache.ReadMissReason;
import com.linkedin.metadata.graph.cache.TraversalDirection;
import com.linkedin.metadata.graph.cache.client.EntityGraphCacheClients;
import com.linkedin.metadata.graph.cache.client.GraphExpandRequest;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver.Intent;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFieldModel;
import com.linkedin.metadata.utils.metrics.CascadeOperationContext;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.TermsQueryBuilder;

/**
 * Widens an already expanded domain terms filter so it also matches assets that belong to data
 * products in those domains.
 *
 * <p>This is a separate lookup rather than part of the domain hierarchy walk because assets in a
 * data product often carry no domain of their own: the data product's domain is not propagated to
 * its assets, so filtering on the domain field alone would miss them. The data products are found
 * through the {@code AssociatedWith} edge ({@code dataProduct -> domain}) and matched on the
 * assets' {@code dataProduct} field.
 *
 * <p>Data products share the domain expansion limit: they only get what the domains left over.
 *
 * <p>The lookup reads the {@code domainDataProduct} entity graph cache first and falls back to a
 * graph scroll, reported in the {@code datahub.filter_rewrite} metrics like the domain walk.
 */
@Slf4j
final class DomainDataProductExpansion {
  private static final String ASSOCIATED_WITH = "AssociatedWith";
  private static final String DATA_PRODUCT_FIELD = "dataProduct";
  private static final String DATA_PRODUCT_URN_PREFIX = "urn:li:" + DATA_PRODUCT_ENTITY_NAME + ":";

  private DomainDataProductExpansion() {}

  @Nonnull
  static QueryBuilder apply(
      @Nonnull OperationContext opContext,
      @Nullable MetricUtils metricUtils,
      @Nonnull QueryBuilder query,
      @Nonnull Set<String> domainFieldNames,
      int pageSize,
      int limit) {
    if (query instanceof TermsQueryBuilder terms && matchesField(terms, domainFieldNames)) {
      return expandTerms(opContext, metricUtils, terms, pageSize, limit);
    } else if (query instanceof BoolQueryBuilder bool) {
      return BaseQueryFilterRewriter.rewriteBoolClauses(
          bool, qb -> apply(opContext, metricUtils, qb, domainFieldNames, pageSize, limit));
    }
    return query;
  }

  private static QueryBuilder expandTerms(
      OperationContext opContext,
      @Nullable MetricUtils metricUtils,
      TermsQueryBuilder terms,
      int pageSize,
      int limit) {
    List<String> domainUrns =
        terms.values().stream().map(Object::toString).sorted().collect(Collectors.toList());
    int budget = limit - domainUrns.size();
    if (domainUrns.isEmpty() || budget <= 0) {
      if (!domainUrns.isEmpty()) {
        log.warn(
            "DomainDataProductExpansion skipped data product expansion for {}: the domain "
                + "expansion already reached limit {}; the filter is incomplete and results may "
                + "be missing. Raise the expansion limit if this is expected.",
            terms.fieldName(),
            limit);
      }
      return terms;
    }

    Set<String> dataProducts =
        findDataProductsInCache(opContext, domainUrns, budget)
            .orElseGet(
                () -> scrollDataProducts(opContext, metricUtils, domainUrns, pageSize, budget));
    if (dataProducts.isEmpty()) {
      return terms;
    }

    BoolQueryBuilder bool =
        QueryBuilders.boolQuery()
            .should(terms)
            .should(
                QueryBuilders.termsQuery(
                    dataProductField(opContext, terms.fieldName()), dataProducts.toArray()))
            .minimumShouldMatch(1)
            .queryName(terms.queryName());
    return bool;
  }

  /**
   * Data products of {@code domainUrns} from the {@code domainDataProduct} graph. Empty when the
   * graph is disabled, not built yet, or has more data products than {@code budget}: the scroll
   * then decides what to keep and warns about the truncation.
   *
   * <p>The graph only holds domains that have data products, and an expand misses with {@code
   * ABSENT} as soon as one root is not in it. A sub-domain walk almost always includes such a
   * domain, so the domains are expanded one at a time and an absent one counts as having no data
   * products. {@code ABSENT} is also what a read returns when there is no snapshot at all, so this
   * only holds once another domain was found in the graph; if none was, the scroll decides.
   */
  private static Optional<Set<String>> findDataProductsInCache(
      OperationContext opContext, List<String> domainUrns, int budget) {
    Optional<EntityGraphBinding> binding =
        opContext.getEntityGraphCache().bindingForKnownGraph(KnownEntityGraph.DOMAIN_DATA_PRODUCT);
    if (binding.isEmpty()) {
      return Optional.empty();
    }
    Set<String> dataProducts = new TreeSet<>();
    boolean anyDomainInGraph = false;
    for (String domainUrn : domainUrns) {
      // The walk counts the domain itself, so this limit leaves room for budget data products.
      // Reaching it is a miss.
      GraphReadResult result =
          EntityGraphCacheClients.expand(
              GraphExpandRequest.builder()
                  .opContext(opContext)
                  .cache(opContext.getEntityGraphCache())
                  .binding(binding.get())
                  .direction(TraversalDirection.REVERSE)
                  .roots(List.of(domainUrn))
                  .limit(1 + budget)
                  .build());
      if (result instanceof GraphReadResult.Miss miss) {
        if (miss.reason() == ReadMissReason.ABSENT) {
          continue;
        }
        return Optional.empty();
      }
      anyDomainInGraph = true;
      result.verticesOrEmpty().stream()
          .filter(urn -> urn.startsWith(DATA_PRODUCT_URN_PREFIX))
          .forEach(dataProducts::add);
      if (dataProducts.size() > budget) {
        return Optional.empty();
      }
    }
    return anyDomainInGraph ? Optional.of(dataProducts) : Optional.empty();
  }

  private static Set<String> scrollDataProducts(
      OperationContext opContext,
      @Nullable MetricUtils metricUtils,
      List<String> domainUrns,
      int pageSize,
      int budget) {
    try (CascadeOperationContext cascade =
        CascadeOperationContext.begin(
            metricUtils,
            DomainDataProductExpansion.class.getSimpleName(),
            null,
            -1,
            "datahub.filter_rewrite")) {
      cascade.recordHop(domainUrns.size());
      Set<String> dataProducts = scrollAssociatedWith(opContext, domainUrns, pageSize, budget);
      if (!dataProducts.isEmpty()) {
        cascade.recordEntitiesProcessed(dataProducts.size());
      }
      return dataProducts;
    }
  }

  private static Set<String> scrollAssociatedWith(
      OperationContext opContext, List<String> domainUrns, int pageSize, int budget) {
    Set<String> dataProducts = new TreeSet<>();
    String scrollId = null;
    do {
      RelatedEntitiesScrollResult result =
          opContext
              .getRetrieverContext()
              .getGraphRetriever()
              .scrollRelatedEntities(
                  Set.of(DATA_PRODUCT_ENTITY_NAME),
                  EMPTY_FILTER,
                  Set.of(DOMAIN_ENTITY_NAME),
                  newDisjunctiveFilter(buildCriterion("urn", Condition.EQUAL, domainUrns)),
                  Set.of(ASSOCIATED_WITH),
                  newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.OUTGOING),
                  Edge.EDGE_SORT_CRITERION,
                  scrollId,
                  pageSize,
                  null,
                  null);
      if (result == null || result.getEntities() == null || result.getEntities().isEmpty()) {
        break;
      }
      for (RelatedEntities related : result.getEntities()) {
        String dataProduct = related.getSourceUrn();
        if (dataProducts.contains(dataProduct)) {
          continue;
        }
        // Warn only when a data product is actually left out, not when the budget is met exactly.
        if (dataProducts.size() >= budget) {
          log.warn(
              "DomainDataProductExpansion truncated data product expansion at limit {}; the "
                  + "filter is incomplete and results may be missing. Raise the expansion limit "
                  + "if this is expected.",
              budget);
          return dataProducts;
        }
        dataProducts.add(dataProduct);
      }
      scrollId = result.getScrollId();
    } while (scrollId != null);
    return dataProducts;
  }

  private static String dataProductField(OperationContext opContext, String domainField) {
    if (domainField.endsWith(KEYWORD_SUFFIX)) {
      return DATA_PRODUCT_FIELD + KEYWORD_SUFFIX;
    }
    return V3SearchFieldModel.forSearchableEntities(opContext.getEntityRegistry())
        .resolver()
        .exactPath(DATA_PRODUCT_FIELD, Intent.FILTER);
  }

  private static boolean matchesField(TermsQueryBuilder terms, Set<String> fieldNames) {
    String queryField = StringUtils.removeEnd(terms.fieldName(), KEYWORD_SUFFIX);
    return fieldNames.stream()
        .anyMatch(name -> StringUtils.removeEnd(name, KEYWORD_SUFFIX).equals(queryField));
  }
}
