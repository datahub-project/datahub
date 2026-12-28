package com.linkedin.gms.factory.common;

import com.linkedin.metadata.config.EbeanConfiguration;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.core.env.Environment;

/**
 * Extension point for customizing Ebean and JDBC connections across primary storage pools (GMS
 * primary, read pool, pgQueue, MCE consumer, pg_cron admin), pools that extension modules open
 * themselves, and cloud-provider detection.
 *
 * <p>Discovered via Spring {@code ObjectProvider} and {@link java.util.ServiceLoader} so extensions
 * apply uniformly across GMS, consumers, {@code datahub-upgrade} (including {@code
 * SqlSetupUpgradeConfig}), and direct {@code DriverManager} callers without modifying OSS component
 * scans. OSS registers none by default.
 */
public interface JdbcConnectionCustomizer {

  /**
   * The pool a connection is for. OSS pools use the constants below. A module that opens its own
   * pool names it with {@link #of(String)}, so customizers can configure it without a change to
   * OSS. Compare roles with {@link #equals(Object)}, not {@code ==}.
   */
  record PoolRole(@Nonnull String id) {
    public static final PoolRole PRIMARY = new PoolRole("PRIMARY");
    public static final PoolRole READ_POOL = new PoolRole("READ_POOL");
    public static final PoolRole PG_QUEUE = new PoolRole("PG_QUEUE");
    public static final PoolRole MCE_CONSUMER = new PoolRole("MCE_CONSUMER");
    public static final PoolRole PG_CRON_ADMIN = new PoolRole("PG_CRON_ADMIN");

    public PoolRole {
      if (id == null || id.isBlank()) {
        throw new IllegalArgumentException("PoolRole id must not be blank");
      }
    }

    /** The role with this id: an OSS constant when the id names one, otherwise a new role. */
    @Nonnull
    public static PoolRole of(@Nonnull String id) {
      return switch (id) {
        case "PRIMARY" -> PRIMARY;
        case "READ_POOL" -> READ_POOL;
        case "PG_QUEUE" -> PG_QUEUE;
        case "MCE_CONSUMER" -> MCE_CONSUMER;
        case "PG_CRON_ADMIN" -> PG_CRON_ADMIN;
        default -> new PoolRole(id);
      };
    }

    @Override
    public String toString() {
      return id;
    }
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
