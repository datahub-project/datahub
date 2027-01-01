package com.linkedin.gms.factory.connection;

import com.linkedin.metadata.connectionregistry.ConnectionClaimStore;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.entity.EntityService;
import io.datahubproject.metadata.context.OperationContext;
import java.time.Clock;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PlatformInstanceRegistryCacheFactory {

  @Value("${platformInstanceRegistry.cacheRefreshIntervalSeconds:60}")
  private int cacheRefreshIntervalSeconds;

  @Value("${platformInstanceRegistry.retiredClaimTtlDays:90}")
  private int retiredClaimTtlDays;

  @Bean(name = "connectionClaimStore")
  @Nonnull
  protected ConnectionClaimStore connectionClaimStore(
      final EntityService<?> entityService,
      @Qualifier("systemOperationContext") final OperationContext systemOperationContext) {
    return new ConnectionClaimStore(
        entityService, systemOperationContext, retiredClaimTtlDays, Clock.systemUTC());
  }

  @Bean(name = "platformInstanceRegistryCache", destroyMethod = "close")
  @Nonnull
  protected PlatformInstanceRegistryCache getInstance(
      @Qualifier("connectionClaimStore") final ConnectionClaimStore store) {
    return new PlatformInstanceRegistryCache(store, cacheRefreshIntervalSeconds, Clock.systemUTC());
  }
}
