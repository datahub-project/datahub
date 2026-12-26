package com.linkedin.gms.factory.connection;

import com.linkedin.metadata.connectionregistry.PlatformInstanceClaimService;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache;
import com.linkedin.metadata.entity.EntityService;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PlatformInstanceClaimServiceFactory {

  @Bean(name = "platformInstanceClaimService")
  @Nonnull
  protected PlatformInstanceClaimService getInstance(
      final EntityService<?> entityService,
      @Qualifier("platformInstanceRegistryCache") final PlatformInstanceRegistryCache cache,
      @Qualifier("systemOperationContext") final OperationContext systemOperationContext) {
    // Namespaces are accepted as sent until the server carries the namespace normalizer.
    return new PlatformInstanceClaimService(
        systemOperationContext, entityService, cache, (platform, namespace) -> true);
  }
}
