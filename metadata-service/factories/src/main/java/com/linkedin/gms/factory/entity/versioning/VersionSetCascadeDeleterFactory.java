package com.linkedin.gms.factory.entity.versioning;

import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.versioning.VersionSetCascadeDeleter;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSetCascadeDeleterImpl;
import com.linkedin.metadata.graph.GraphService;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;

@Configuration
public class VersionSetCascadeDeleterFactory {

  @Bean(name = "versionSetCascadeDeleter")
  @Nonnull
  protected VersionSetCascadeDeleter createInstance(
      EntityService<?> entityService,
      @Qualifier("graphService") @Lazy GraphService graphService,
      @Qualifier("hardDeleteService") @Lazy HardDeleteService hardDeleteService,
      @Qualifier("systemOperationContext") @Lazy OperationContext systemOperationContext) {
    return new VersionSetCascadeDeleterImpl(
        entityService, graphService, hardDeleteService, systemOperationContext);
  }
}
