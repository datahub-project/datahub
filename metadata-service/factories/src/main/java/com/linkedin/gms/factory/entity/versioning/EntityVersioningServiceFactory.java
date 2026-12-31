package com.linkedin.gms.factory.entity.versioning;

import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.EntityVersioningServiceImpl;
import com.linkedin.metadata.entity.versioning.VersionSetCascadeDeleter;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotLimits;
import io.datahubproject.metadata.context.OperationContext;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;

@Slf4j
@Configuration
public class EntityVersioningServiceFactory {

  @Bean(name = "entityVersioningService")
  @Nonnull
  protected EntityVersioningService createInstance(
      EntityService<?> entityService,
      @Qualifier("systemOperationContext") @Lazy OperationContext systemOperationContext,
      @Qualifier("versionSnapshotRules") VersionSnapshotRules versionSnapshotRules,
      @Value("${entityVersioning.snapshot.maxColumns:5000}") int maxColumns,
      @Value("${entityVersioning.snapshot.maxAspects:50000}") int maxAspects,
      @Value("${entityVersioning.snapshot.maxConcurrentAspectWrites:100000}")
          int maxConcurrentAspectWrites,
      @Value("${entityVersioning.snapshot.writeQueueTimeoutSeconds:60}")
          long writeQueueTimeoutSeconds,
      @Value("${featureFlags.entitySnapshotting:false}") boolean snapshottingEnabled,
      @Value("${entityService.impl:ebean}") String entityServiceImpl,
      VersionSetCascadeDeleter versionSetCascadeDeleter) {

    return new EntityVersioningServiceImpl(
        entityService,
        systemOperationContext,
        versionSnapshotRules,
        new VersionSnapshotLimits(
            maxColumns,
            maxAspects,
            maxConcurrentAspectWrites,
            TimeUnit.SECONDS.toMillis(writeQueueTimeoutSeconds),
            "cassandra".equalsIgnoreCase(entityServiceImpl)),
        snapshottingEnabled,
        versionSetCascadeDeleter);
  }
}
