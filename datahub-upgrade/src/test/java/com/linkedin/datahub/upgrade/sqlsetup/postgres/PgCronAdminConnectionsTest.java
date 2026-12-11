package com.linkedin.datahub.upgrade.sqlsetup.postgres;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.gms.factory.common.CrossCloudIamUtils;
import com.linkedin.gms.factory.common.JdbcConnectionContext;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizer;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties.PgCron;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

public class PgCronAdminConnectionsTest {

  @Test(expectedExceptions = IllegalStateException.class)
  public void openFailsWhenJdbcUrlMissing() throws SQLException {
    PgCronAdminConnections.open(new PostgresSqlSetupProperties());
  }

  @Test
  public void openUsesPasswordCredentials() throws SQLException {
    PostgresSqlSetupProperties props = new PostgresSqlSetupProperties();
    PgCron pgCron = new PgCron();
    PgCron.Admin admin = new PgCron.Admin();
    admin.setJdbcUrl("jdbc:postgresql://localhost:5432/postgres");
    admin.setUsername("cron");
    admin.setPassword("secret");
    pgCron.setAdmin(admin);
    props.setPgCron(pgCron);

    try (var driverManager = mockStatic(DriverManager.class)) {
      Connection connection = mock(Connection.class);
      driverManager
          .when(() -> DriverManager.getConnection(anyString(), anyString(), anyString()))
          .thenReturn(connection);

      assertNotNull(PgCronAdminConnections.open(props));
    }
  }

  @Test
  public void resolve_invokesCustomizerEvenWhenIamDisabledAndHonorsClearPassword() {
    PostgresSqlSetupProperties props = new PostgresSqlSetupProperties();
    PgCron pgCron = new PgCron();
    PgCron.Admin admin = new PgCron.Admin();
    admin.setJdbcUrl("jdbc:postgresql:///postgres");
    admin.setUsername("postgres");
    admin.setPassword("bootstrap-pass");
    pgCron.setAdmin(admin);
    props.setPgCron(pgCron);

    JdbcConnectionCustomizer mTlsPasswordCustomizer =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            assertEquals(context.poolRole(), PoolRole.PG_CRON_ADMIN);
            assertFalse(context.shouldUseIam());
            return Optional.of(
                CrossCloudIamUtils.CrossCloudConfig.of(
                    "org.postgresql.Driver",
                    context.originalUrl(),
                    Map.of("socketFactory", "com.example.MtlsSocketFactory"),
                    false));
          }
        };

    PgCronAdminConnections.ResolvedConnection mTlsResolved =
        PgCronAdminConnections.resolve(props, null, List.of(mTlsPasswordCustomizer));
    assertTrue(mTlsResolved.useCustomDriverPath());
    assertEquals(mTlsResolved.connectionProperties().getProperty("password"), "bootstrap-pass");
    assertEquals(
        mTlsResolved.connectionProperties().getProperty("socketFactory"),
        "com.example.MtlsSocketFactory");

    JdbcConnectionCustomizer iamCustomizer =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            return Optional.of(
                CrossCloudIamUtils.CrossCloudConfig.of(
                    "org.postgresql.Driver",
                    context.originalUrl(),
                    Map.of("enableIam", "true"),
                    true));
          }
        };
    PgCronAdminConnections.ResolvedConnection iamResolved =
        PgCronAdminConnections.resolve(props, null, List.of(iamCustomizer));
    assertTrue(iamResolved.useCustomDriverPath());
    assertNull(iamResolved.connectionProperties().getProperty("password"));
    assertEquals(iamResolved.connectionProperties().getProperty("enableIam"), "true");
  }

  @Test
  public void resolve_invokesConfigureOnlyOnceWhenUnclaimedAndIamEnabled() {
    PostgresSqlSetupProperties props = new PostgresSqlSetupProperties();
    PgCron pgCron = new PgCron();
    PgCron.Admin admin = new PgCron.Admin();
    admin.setJdbcUrl("jdbc:postgresql://rds.amazonaws.com:5432/postgres");
    admin.setUsername("postgres");
    pgCron.setAdmin(admin);
    PgCron.Iam iam = new PgCron.Iam();
    iam.setUseIamAuth(true);
    pgCron.setIam(iam);
    props.setPgCron(pgCron);

    int[] configureCalls = {0};
    JdbcConnectionCustomizer unclaimed =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            configureCalls[0]++;
            return Optional.empty();
          }
        };

    PgCronAdminConnections.ResolvedConnection resolved =
        PgCronAdminConnections.resolve(props, null, List.of(unclaimed));
    assertTrue(resolved.useCustomDriverPath());
    assertEquals(configureCalls[0], 1);
  }
}
