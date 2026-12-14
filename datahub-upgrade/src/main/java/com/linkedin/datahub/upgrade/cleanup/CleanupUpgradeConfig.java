package com.linkedin.datahub.upgrade.cleanup;

import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.config.OpenTelemetryConfig;
import com.linkedin.datahub.upgrade.extension.CleanupExtensions;
import com.linkedin.datahub.upgrade.shared.NoOpKafkaEventProducerConfig;
import com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgs;
import com.linkedin.datahub.upgrade.sqlsetup.config.SqlSetupConfig;
import com.linkedin.datahub.upgrade.sqlsetup.config.SqlSetupEbeanFactory;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.entity.RetentionBufferFactory;
import com.linkedin.gms.factory.entity.RetentionBufferSchedulingConfig;
import com.linkedin.gms.factory.search.BaseElasticSearchComponentsFactory;
import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.gms.factory.search.SearchV3IndexRebuild;
import com.linkedin.metadata.config.kafka.KafkaConfiguration;
import com.linkedin.metadata.utils.EnvironmentUtils;
import io.ebean.Database;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;

/**
 * Spring configuration for the Cleanup upgrade. Loads the minimal set of beans needed to tear down
 * Elasticsearch indices, Kafka topics, and the SQL database.
 *
 * <p>This context has no auto-configuration; extension configuration is loaded through {@link
 * CleanupExtensions}.
 */
@Slf4j
@Configuration
@CleanupExtensions
@Import({
  MetricsAutoConfiguration.class,
  OpenTelemetryConfig.class,
  SqlSetupConfig.class,
  SqlSetupEbeanFactory.class,
  NoOpKafkaEventProducerConfig.class
})
@ComponentScan(
    basePackages = {
      "com.linkedin.gms.factory.config",
      "com.linkedin.gms.factory.aws",
      "com.linkedin.gms.factory.common",
      "com.linkedin.gms.factory.entity",
      "com.linkedin.gms.factory.entityclient",
      "com.linkedin.gms.factory.plugins",
      "com.linkedin.gms.factory.entityregistry",
      "com.linkedin.gms.factory.search",
      "com.linkedin.gms.factory.timeseries",
      "com.linkedin.gms.factory.context",
      "com.linkedin.gms.factory.system_telemetry"
    },
    // Cleanup CLI only tears down ES/Kafka/DB — it never ingests, so keep the post-commit retention
    // buffer + drainer out (no cluster-wide drain lock held by a teardown job).
    excludeFilters = {
      @ComponentScan.Filter(
          type = FilterType.ASSIGNABLE_TYPE,
          classes = {RetentionBufferFactory.class, RetentionBufferSchedulingConfig.class})
    })
public class CleanupUpgradeConfig {

  /**
   * Cleanup tears indices down and serves no reads, so a missing V3 index after the cutover does
   * not stop it.
   */
  @Bean
  public SearchV3IndexRebuild searchV3IndexRebuild() {
    return new SearchV3IndexRebuild();
  }

  @Autowired(required = false)
  private BaseElasticSearchComponentsFactory.BaseElasticSearchComponents esComponents;

  @Autowired(required = false)
  private ConfigurationProvider configurationProvider;

  @Autowired(required = false)
  private KafkaProperties kafkaProperties;

  @Autowired(required = false)
  @Qualifier("ebeanServer")
  private Database ebeanServer;

  @Autowired(required = false)
  @Qualifier("sqlSetupArgs")
  private SqlSetupArgs sqlSetupArgs;

  @Autowired(required = false)
  @Nullable
  private SearchClusterRegistry searchClusterRegistry;

  @Bean(name = "cleanup")
  @Nonnull
  public Cleanup createCleanup() {
    boolean esEnabled = EnvironmentUtils.getBoolean("CLEANUP_ELASTICSEARCH_ENABLED", true);
    boolean kafkaEnabled = EnvironmentUtils.getBoolean("CLEANUP_KAFKA_ENABLED", true);
    boolean sqlEnabled = EnvironmentUtils.getBoolean("CLEANUP_SQL_ENABLED", true);

    List<UpgradeStep> steps = new ArrayList<>();

    // Order: ES first (so indices aren't queried during DB drop), then Kafka, then SQL
    if (esEnabled && esComponents != null) {
      steps.add(new DeleteElasticsearchIndicesStep(esComponents, searchClusterRegistry));
      log.info("Elasticsearch cleanup step enabled");
    } else if (esEnabled) {
      log.warn("Elasticsearch cleanup requested but ES components not available — skipping");
    }

    KafkaConfiguration kafkaConfig =
        configurationProvider != null ? configurationProvider.getKafka() : null;
    if (kafkaEnabled && kafkaConfig != null && kafkaProperties != null) {
      steps.add(new DeleteKafkaTopicsStep(kafkaConfig, kafkaProperties));
      log.info("Kafka cleanup step enabled");
    } else if (kafkaEnabled) {
      log.warn("Kafka cleanup requested but Kafka config not available — skipping");
    }

    if (sqlEnabled && ebeanServer != null && sqlSetupArgs != null) {
      steps.add(new DropDatabaseStep(ebeanServer, sqlSetupArgs));
      log.info("SQL cleanup step enabled");
    } else if (sqlEnabled) {
      log.warn("SQL cleanup requested but database not available — skipping");
    }

    return new Cleanup(steps);
  }
}
