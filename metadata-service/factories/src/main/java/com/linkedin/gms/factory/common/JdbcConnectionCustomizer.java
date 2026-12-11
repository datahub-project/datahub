package com.linkedin.gms.factory.common;

import com.linkedin.metadata.config.EbeanConfiguration;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.core.env.Environment;

/**
 * Extension point for customizing Ebean and JDBC connections across primary storage pools (GMS
 * primary, read pool, pgQueue, MCE consumer, pg_cron admin) and cloud-provider detection.
 *
 * <p>Discovered via Spring {@code ObjectProvider} and {@link java.util.ServiceLoader} so extensions
 * apply uniformly across GMS, consumers, {@code datahub-upgrade} (including {@code
 * SqlSetupUpgradeConfig}), and direct {@code DriverManager} callers without modifying OSS component
 * scans. OSS registers none by default.
 */
public interface JdbcConnectionCustomizer {

  enum PoolRole {
    PRIMARY,
    READ_POOL,
    PG_QUEUE,
    MCE_CONSUMER,
    PG_CRON_ADMIN
  }

  /**
   * Claim the cloud provider (e.g., {@code "gcp"}, {@code "azure"}) when this connector is active,
   * before generic environment-variable heuristics run. Return {@link Optional#empty()} when this
   * customizer does not apply.
   */
  default Optional<String> detectCloudProvider(@Nonnull JdbcConnectionContext context) {
    return Optional.empty();
  }

  /**
   * Claim-first hook invoked before {@link CrossCloudIamUtils#configureCrossCloudIam}. Returning a
   * non-empty {@link CrossCloudIamUtils.CrossCloudConfig} bypasses {@code CrossCloudIamUtils}
   * entirely so generic cloud heuristics do not emit conflicting driver/socket properties.
   */
  default Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
      @Nonnull JdbcConnectionContext context) {
    return Optional.empty();
  }

  /**
   * Optional post-processing hook invoked when no customizer claimed the datasource in {@link
   * #configure(JdbcConnectionContext)}.
   */
  default void postCustomize(
      @Nonnull MutableJdbcConnectionConfig config, @Nonnull JdbcConnectionContext context) {}

  /**
   * Declare whether the configured Ebean read pool targets a distinct replica endpoint (for entity
   * cache isolation) when connector-specific instance/endpoint settings govern routing beyond raw
   * JDBC URL equality. Return {@link Optional#empty()} when this customizer does not apply.
   */
  default Optional<Boolean> isDistinctReadEndpoint(
      @Nonnull EbeanConfiguration ebeanConfig, @Nullable Environment environment) {
    return Optional.empty();
  }
}
