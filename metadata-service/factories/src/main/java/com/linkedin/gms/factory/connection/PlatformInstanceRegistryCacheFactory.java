package com.linkedin.gms.factory.connection;

import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.entity.EntityService;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PlatformInstanceRegistryCacheFactory {

  @Value("${platformInstanceRegistry.cacheRefreshIntervalSeconds:60}")
  private int cacheRefreshIntervalSeconds;

  @Bean(name = "platformInstanceRegistryCache", destroyMethod = "close")
  @Nonnull
  protected PlatformInstanceRegistryCache getInstance(
      final EntityService<?> entityService,
      @Qualifier("systemOperationContext") final OperationContext systemOperationContext) {
    return new PlatformInstanceRegistryCache(
        entityService, systemOperationContext, cacheRefreshIntervalSeconds);
  }
}
