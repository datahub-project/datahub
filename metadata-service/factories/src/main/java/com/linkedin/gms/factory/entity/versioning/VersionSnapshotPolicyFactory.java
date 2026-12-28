package com.linkedin.gms.factory.entity.versioning;

import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.policy.VersionSnapshotPolicyDefaults;
import com.linkedin.metadata.entity.versioning.policy.VersionSnapshotPolicyProvider;
import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

@Configuration
public class VersionSnapshotPolicyFactory {

  @Bean(name = "versionSnapshotPolicyDefaults")
  @Nonnull
  protected VersionSnapshotPolicyDefaults versionSnapshotPolicyDefaults(
      @Value("${entityVersioning.snapshotPolicy.pluginPath:}") String pluginPath,
      @Qualifier("entityRegistry") EntityRegistry entityRegistry) {
    return new VersionSnapshotPolicyDefaults(
        new PathMatchingResourcePatternResolver(), pluginPath, entityRegistry);
  }

  /**
   * The snapshot rules of each type: a stored versionSnapshotPolicy, read through the system entity
   * client and its cache, else the YAML default. The client and the system context are resolved on
   * first use, so entity registry plugins, which are built before either exists, can depend on it.
   */
  @Bean(name = "versionSnapshotRules")
  @Nonnull
  protected VersionSnapshotRules versionSnapshotRules(
      @Qualifier("systemEntityClient") ObjectProvider<SystemEntityClient> systemEntityClient,
      @Qualifier("systemOperationContext") @Lazy OperationContext systemOperationContext,
      @Qualifier("versionSnapshotPolicyDefaults") VersionSnapshotPolicyDefaults defaults) {
    return new VersionSnapshotPolicyProvider(
        systemEntityClient::getObject, () -> systemOperationContext, defaults);
  }
}
