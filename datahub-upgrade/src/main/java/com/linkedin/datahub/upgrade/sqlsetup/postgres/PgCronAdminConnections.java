package com.linkedin.datahub.upgrade.sqlsetup.postgres;

import com.linkedin.gms.factory.common.CrossCloudIamUtils;
import com.linkedin.gms.factory.common.JdbcConnectionContext;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizer;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizers;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties.PgCron.Admin;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties.PgCron.Iam;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import javax.annotation.Nullable;
import org.springframework.core.env.Environment;

/**
 * Opens JDBC connections to the PostgreSQL database that hosts pg_cron metadata ({@code
 * cron.database_name}), typically the {@code postgres} database while application DDL uses {@code
 * ebean.url}.
 */
public final class PgCronAdminConnections {

  private PgCronAdminConnections() {}

  /** Connects using {@link Admin} JDBC settings from Spring config. */
  public static Connection open(PostgresSqlSetupProperties props) throws SQLException {
    return open(props, null, JdbcConnectionCustomizers.load(null));
  }

  /**
   * Connects using {@link Admin} JDBC settings with optional Spring {@link Environment} and {@link
   * JdbcConnectionCustomizer} extensions (evaluated even when IAM is disabled so mTLS password-auth
   * connectors apply).
   */
  public static Connection open(
      PostgresSqlSetupProperties props,
      @Nullable Environment environment,
      List<JdbcConnectionCustomizer> customizers)
      throws SQLException {
    ResolvedConnection resolved = resolve(props, environment, customizers);
    if (!resolved.useCustomDriverPath()) {
      return DriverManager.getConnection(
          resolved.url(),
          resolved.user() != null ? resolved.user() : "",
          resolved.password() != null ? resolved.password() : "");
    }

    try {
      Class.forName(resolved.driver());
    } catch (ClassNotFoundException e) {
      throw new SQLException("JDBC driver not found: " + resolved.driver(), e);
    }

    return DriverManager.getConnection(resolved.url(), resolved.connectionProperties());
  }

  /** Visible for tests: resolves driver, URL, and JDBC properties without opening a socket. */
  static ResolvedConnection resolve(
      PostgresSqlSetupProperties props,
      @Nullable Environment environment,
      List<JdbcConnectionCustomizer> customizers) {
    Admin admin = props.getPgCron() != null ? props.getPgCron().getAdmin() : null;
    String rawUrl = admin != null ? admin.getJdbcUrl() : null;
    if (rawUrl == null || rawUrl.isBlank()) {
      throw new IllegalStateException(
          "postgres.pgCron.admin.jdbcUrl must be configured when pg_cron SqlSetup runs.");
    }
    String url = rawUrl.trim();
    String user = admin.getUsername();
    String pass = admin.getPassword();

    Iam iam = props.getPgCron() != null ? props.getPgCron().getIam() : null;
    boolean shouldUseIam = iam != null && (iam.isUseIamAuth() || iam.isPostgresUseIamAuth());

    String defaultDriver =
        admin.getDriver() != null && !admin.getDriver().isBlank()
            ? admin.getDriver().trim()
            : "org.postgresql.Driver";

    JdbcConnectionContext context =
        new JdbcConnectionContext(
            JdbcConnectionCustomizer.PoolRole.PG_CRON_ADMIN,
            url,
            defaultDriver,
            shouldUseIam,
            emptyToNull(iam != null ? iam.getCloudProvider() : null),
            false,
            environment,
            emptyToNull(iam != null ? iam.getAwsRegion() : null),
            emptyToNull(iam != null ? iam.getAwsAccessKeyId() : null),
            emptyToNull(iam != null ? iam.getAwsSecretAccessKey() : null),
            emptyToNull(iam != null ? iam.getAwsSessionToken() : null),
            emptyToNull(iam != null ? iam.getGoogleApplicationCredentials() : null),
            emptyToNull(iam != null ? iam.getGcpProject() : null),
            emptyToNull(iam != null ? iam.getInstanceConnectionName() : null));

    List<JdbcConnectionCustomizer> effectiveCustomizers =
        customizers != null ? customizers : List.of();
    Optional<CrossCloudIamUtils.CrossCloudConfig> claimed =
        JdbcConnectionCustomizers.configureOnly(context, effectiveCustomizers);

    if (claimed.isEmpty() && !shouldUseIam) {
      return new ResolvedConnection(false, defaultDriver, url, user, pass, new Properties());
    }

    CrossCloudIamUtils.CrossCloudConfig cfg =
        claimed.isPresent()
            ? claimed.get()
            : JdbcConnectionCustomizers.resolveUnclaimed(context, effectiveCustomizers);

    Properties connProps = new Properties();
    if (user != null && !user.isEmpty()) {
      connProps.setProperty("user", user);
    }
    if (!cfg.clearPassword && pass != null && !pass.isEmpty()) {
      connProps.setProperty("password", pass);
    }
    if (cfg.customProperties != null) {
      cfg.customProperties.forEach(connProps::setProperty);
    }

    return new ResolvedConnection(true, cfg.driver, cfg.url, user, pass, connProps);
  }

  record ResolvedConnection(
      boolean useCustomDriverPath,
      String driver,
      String url,
      @Nullable String user,
      @Nullable String password,
      Properties connectionProperties) {}

  private static String emptyToNull(String s) {
    if (s == null || s.isBlank()) {
      return null;
    }
    return s;
  }
}
