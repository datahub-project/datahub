package com.linkedin.gms.factory.recommendation.candidatesource;

import com.linkedin.gms.factory.common.IndexConventionFactory;
import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.recommendation.candidatesource.RecentlySearchedSource;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * Reads the usage event index, so it steps aside when {@code platformAnalytics.usageEvents.impl}
 * names another backend. That backend must then register all four usage-based source bean names,
 * which {@code RecommendationServiceFactory} requires.
 */
@Configuration
@ConditionalOnProperty(
    name = "platformAnalytics.usageEvents.impl",
    havingValue = "elasticsearch",
    matchIfMissing = true)
@Import({IndexConventionFactory.class})
public class RecentlySearchedCandidateSourceFactory {
  @Autowired
  @Qualifier(IndexConventionFactory.INDEX_CONVENTION_BEAN)
  private IndexConvention indexConvention;

  @Bean(name = "recentlySearchedCandidateSource")
  @Nonnull
  protected RecentlySearchedSource getInstance(SearchClusterRegistry searchClusterRegistry) {
    return new RecentlySearchedSource(
        searchClusterRegistry.clientFor(SearchComponent.USAGE), indexConvention);
  }
}
