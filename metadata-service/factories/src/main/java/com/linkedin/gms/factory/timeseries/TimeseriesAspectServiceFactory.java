package com.linkedin.gms.factory.timeseries;

import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.timeseries.elastic.ElasticSearchTimeseriesAspectService;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;

/**
 * Selects the {@code timeseriesAspectService} backend with {@code timeseriesAspectService.impl}.
 * Only {@code elasticsearch} is built in; an alternate implementation can be registered under
 * another value, as a {@code @Primary} bean named {@code timeseriesAspectService}.
 */
@Configuration
@ConditionalOnProperty(
    name = "timeseriesAspectService.impl",
    havingValue = "elasticsearch",
    matchIfMissing = true)
@Import({ElasticSearchTimeseriesAspectServiceFactory.class})
public class TimeseriesAspectServiceFactory {
  @Autowired
  @Qualifier("elasticSearchTimeseriesAspectService")
  private ElasticSearchTimeseriesAspectService _elasticSearchTimeseriesAspectService;

  @Bean(name = "timeseriesAspectService")
  @Primary
  @Nonnull
  protected TimeseriesAspectService getInstance() {
    return _elasticSearchTimeseriesAspectService;
  }
}
