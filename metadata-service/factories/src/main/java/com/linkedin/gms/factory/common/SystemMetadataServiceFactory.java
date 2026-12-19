package com.linkedin.gms.factory.common;

import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;

/**
 * Selects the {@code systemMetadataService} backend with {@code systemMetadataService.impl}. Only
 * {@code elasticsearch} is built in; an alternate implementation can be registered under another
 * value, as a {@code @Primary} bean named {@code systemMetadataService}.
 *
 * <p>Only the selector steps aside. The {@code elasticSearchSystemMetadataService} and {@code
 * esSystemMetadataDAO} beans stay registered whatever the value, because Elasticsearch task status
 * injects the service by name. Entity consistency checks go through {@code systemMetadataService}:
 * an alternate must implement {@link SystemMetadataService#scrollRecords} and {@link
 * SystemMetadataService#countRecords} for them.
 */
@Configuration
@Import({ElasticSearchSystemMetadataServiceFactory.class})
public class SystemMetadataServiceFactory {
  @Autowired
  @Qualifier("elasticSearchSystemMetadataService")
  private ElasticSearchSystemMetadataService _elasticSearchSystemMetadataService;

  @Nonnull
  @DependsOn({"elasticSearchSystemMetadataService"})
  @Bean(name = "systemMetadataService")
  @Primary
  @ConditionalOnProperty(
      name = "systemMetadataService.impl",
      havingValue = "elasticsearch",
      matchIfMissing = true)
  protected SystemMetadataService createInstance() {
    return _elasticSearchSystemMetadataService;
  }
}
