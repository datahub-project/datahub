package com.linkedin.gms.factory.common;

import io.ebean.datasource.DataSourceConfig;
import java.sql.Connection;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/**
 * Default JDBC transaction isolation and driver timeouts for DataHub Ebean connection pools.
 *
 * <p>Each pool applies the isolation explicitly at {@link DataSourceConfig} build time so defaults
 * stay aligned across the main metadata DB, pgGraph, pgQueue, pgTimeseries, and embedded consumers
 * — and match {@link com.linkedin.metadata.entity.ebean.EbeanAspectDao}'s typical {@code
 * READ_COMMITTED} usage, reducing isolation churn when connections are borrowed from the pool.
 */
public final class EbeanPoolDefaults {

  /** Matches {@link Connection#TRANSACTION_READ_COMMITTED}. */
  public static final int DEFAULT_TRANSACTION_ISOLATION = Connection.TRANSACTION_READ_COMMITTED;

  public static final String CONNECT_TIMEOUT_PROPERTY = "connectTimeout";
  public static final String SOCKET_TIMEOUT_PROPERTY = "socketTimeout";

  private EbeanPoolDefaults() {}

  public static void applyDefaultTransactionIsolation(DataSourceConfig dataSourceConfig) {
    dataSourceConfig.setIsolationLevel(DEFAULT_TRANSACTION_ISOLATION);
  }

  /**
   * Adds connect and socket timeouts as JDBC driver properties. Call this after {@link
   * DataSourceConfig#setCustomProperties}, which replaces the whole property map.
   *
   * <p>A timeout that is not positive, or that the JDBC URL already sets, is left alone. URLs for
   * databases other than MySQL, MariaDB and PostgreSQL (for example H2) are not changed.
   */
  public static void applyDriverTimeouts(
      DataSourceConfig dataSourceConfig, int connectTimeoutSeconds, int socketTimeoutSeconds) {
    final String url = dataSourceConfig.getUrl();
    final TimeUnit driverUnit = driverTimeoutUnit(url);
    if (driverUnit == null) {
      return;
    }
    addTimeout(dataSourceConfig, url, CONNECT_TIMEOUT_PROPERTY, connectTimeoutSeconds, driverUnit);
    addTimeout(dataSourceConfig, url, SOCKET_TIMEOUT_PROPERTY, socketTimeoutSeconds, driverUnit);
  }

  private static void addTimeout(
      DataSourceConfig dataSourceConfig,
      String url,
      String property,
      int seconds,
      TimeUnit driverUnit) {
    if (seconds > 0 && !hasQueryParameter(url, property)) {
      dataSourceConfig.addProperty(
          property, Long.toString(driverUnit.convert(seconds, TimeUnit.SECONDS)));
    }
  }

  /**
   * Unit the driver expects for its timeout properties, or null when the driver is not one we set
   * timeouts for. The AWS wrapper takes milliseconds for every database and converts for pgjdbc.
   * Matches on the scheme because H2 URLs can contain {@code MODE=MySQL}.
   */
  private static TimeUnit driverTimeoutUnit(String url) {
    if (url == null) {
      return null;
    }
    final String normalized = url.toLowerCase(Locale.ROOT);
    if (normalized.startsWith("jdbc:postgresql:")) {
      return TimeUnit.SECONDS;
    }
    if (normalized.startsWith("jdbc:mysql:")
        || normalized.startsWith("jdbc:mariadb:")
        || normalized.startsWith("jdbc:aws-wrapper:")) {
      return TimeUnit.MILLISECONDS;
    }
    return null;
  }

  private static boolean hasQueryParameter(String url, String name) {
    final int queryStart = url.indexOf('?');
    return queryStart >= 0
        && Arrays.stream(url.substring(queryStart + 1).split("&"))
            .anyMatch(pair -> pair.split("=", 2)[0].equalsIgnoreCase(name));
  }
}
