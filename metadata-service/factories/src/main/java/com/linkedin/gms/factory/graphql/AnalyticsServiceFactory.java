package com.linkedin.gms.factory.graphql;

import com.linkedin.datahub.graphql.analytics.service.AnalyticsService;
import com.linkedin.gms.factory.common.IndexConventionFactory;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Elasticsearch {@code analyticsService}, shared by the GraphQL analytics resolvers and the daily
 * telemetry report. It steps aside when {@code platformAnalytics.usageEvents.impl} names another
 * backend. Both consumers treat the bean as optional.
 *
 * <p>{@link AnalyticsService} is a class, not an interface, so an alternate registers a subclass
 * under the same bean name. It must serve every chart the class serves: the usage event charts, and
 * also the entity-index charts (entity counts, per-platform and per-domain breakdowns) that the
 * analytics page and the daily report read. The gate stays on the usage events property because
 * that is the index this service owns.
 *
 * <p>Not gated by {@code platformAnalytics.enabled}: the GraphQL engine checks that flag itself,
 * and the daily report uses the service either way.
 */
@Configuration
@ConditionalOnProperty(
    name = "platformAnalytics.usageEvents.impl",
    havingValue = "elasticsearch",
    matchIfMissing = true)
public class AnalyticsServiceFactory {

  @Bean(name = "analyticsService")
  @Nonnull
  protected AnalyticsService analyticsService(
      @Qualifier(IndexConventionFactory.INDEX_CONVENTION_BEAN) IndexConvention indexConvention,
      @Qualifier("entityRegistry") EntityRegistry entityRegistry,
      ConfigurationProvider configurationProvider) {
    ElasticSearchConfiguration elasticSearch = configurationProvider.getElasticSearch();
    return new AnalyticsService(
        indexConvention,
        entityRegistry,
        elasticSearch == null ? null : elasticSearch.getEntityIndex());
  }
}
