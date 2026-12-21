package com.linkedin.gms.factory.connection;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.connectionregistry.ConnectionClaimStore;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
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
      @Qualifier("connectionClaimStore") final ConnectionClaimStore store,
      @Qualifier("platformInstanceRegistryCache") final PlatformInstanceRegistryCache cache,
      @Qualifier("systemOperationContext") final OperationContext systemOperationContext) {
    return new PlatformInstanceClaimService(
        systemOperationContext,
        entityService,
        store,
        cache,
        PlatformInstanceClaimServiceFactory::isCanonical);
  }

  /**
   * Whether a client sent the namespace exactly as the shared normalizer writes it. A claim under
   * any other spelling would be stored under a key no consumer computes, so it is refused instead
   * of rewritten: a client whose normalizer drifted is told.
   */
  static boolean isCanonical(@Nonnull Urn platform, @Nonnull String namespace) {
    return namespace.equals(ConnectionKeys.normalizeNamespace(namespace, platform.getId()));
  }
}
