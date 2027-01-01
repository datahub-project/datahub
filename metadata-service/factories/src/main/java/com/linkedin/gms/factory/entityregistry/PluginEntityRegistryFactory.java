package com.linkedin.gms.factory.entityregistry;

import com.datahub.plugins.metadata.aspect.SpringPluginFactory;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.aspect.plugins.PluginFactory;
import com.linkedin.metadata.aspect.plugins.config.PluginConfiguration;
import com.linkedin.metadata.config.EntityRegistryPluginConfiguration;
import com.linkedin.metadata.models.registry.PluginEntityRegistryLoader;
import com.linkedin.metadata.models.registry.RetiredNameConflictListener;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import java.io.FileNotFoundException;
import java.net.MalformedURLException;
import java.util.List;
import java.util.function.BiFunction;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PluginEntityRegistryFactory {

  /**
   * Refused load attempts of plugin versions whose names conflict with the tombstones: one at
   * startup, up to the loader's retry limit per version while running.
   */
  static final String RETIRED_NAME_CONFLICT_METRIC =
      "datahub.entity_registry.plugin.retired_name_conflict";

  @Value("${datahub.plugin.entityRegistry.path}")
  private String pluginRegistryPath;

  @Bean(name = "pluginEntityRegistry")
  @Nonnull
  protected PluginEntityRegistryLoader getInstance(
      @Nonnull final ConfigurationProvider configurationProvider,
      @Nullable final MetricUtils metricUtils)
      throws FileNotFoundException, MalformedURLException {
    EntityRegistryPluginConfiguration pluginConfiguration =
        configurationProvider.getDatahub().getPlugin().getEntityRegistry();
    BiFunction<PluginConfiguration, List<ClassLoader>, PluginFactory> pluginFactoryProvider =
        (config, loaders) -> new SpringPluginFactory(null, config, loaders);
    return new PluginEntityRegistryLoader(
        pluginConfiguration.getPath(),
        pluginConfiguration.getLoadDelaySeconds(),
        pluginConfiguration.isIgnoreFailureWhenLoadingRegistry(),
        pluginFactoryProvider,
        retiredNameConflictCounter(metricUtils));
  }

  /**
   * Counts each refused load attempt, tagged with the plugin and version. Without {@link
   * MetricUtils}, refusals are only logged.
   */
  @Nonnull
  static RetiredNameConflictListener retiredNameConflictCounter(
      @Nullable final MetricUtils metricUtils) {
    if (metricUtils == null) {
      return RetiredNameConflictListener.NONE;
    }
    return (registryName, registryVersion, conflict) ->
        metricUtils.incrementMicrometer(
            RETIRED_NAME_CONFLICT_METRIC,
            1,
            "plugin",
            registryName,
            "version",
            registryVersion.toString());
  }
}
