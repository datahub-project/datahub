package com.linkedin.gms.factory.common;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.linkedin.gms.factory.aws.AwsClientFactory;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizer.PoolRole;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.entity.PrimaryStorageResolverFactory;
import com.linkedin.gms.factory.event.PgQueueEbeanConfigFactory;
import com.linkedin.metadata.config.DataHubConfiguration;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.ReadPoolConfiguration;
import com.linkedin.metadata.entity.storage.PrimaryStorageResolver;
import io.ebean.Database;
import io.ebean.datasource.DataSourceConfig;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.Test;

public class JdbcConnectionCustomizersTest {

  @Test
  public void resolve_claimFirstBypassesCrossCloudIamUtils() {
    JdbcConnectionContext ctx =
        new JdbcConnectionContext(
            JdbcConnectionCustomizer.PoolRole.PRIMARY,
            "jdbc:postgresql:///datahub",
            "org.postgresql.Driver",
            true,
            "auto",
            false,
            new MockEnvironment(),
            null,
            null,
            null,
            null,
            "/tmp/creds.json",
            "my-gcp-project",
            null);

    JdbcConnectionCustomizer customizer =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            return Optional.of(
                CrossCloudIamUtils.CrossCloudConfig.of(
                    "org.postgresql.Driver",
                    context.originalUrl(),
                    Map.of("socketFactory", "com.example.CustomSocketFactory"),
                    true));
          }
        };

    CrossCloudIamUtils.CrossCloudConfig result =
        JdbcConnectionCustomizers.resolve(ctx, List.of(customizer));

    assertEquals(result.driver, "org.postgresql.Driver");
    assertEquals(result.customProperties.get("socketFactory"), "com.example.CustomSocketFactory");
    assertNull(result.customProperties.get("cloudSqlInstance"));
    assertTrue(result.clearPassword);
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void resolve_multipleClaimantsFailFast() {
    JdbcConnectionContext ctx =
        new JdbcConnectionContext(
            JdbcConnectionCustomizer.PoolRole.PRIMARY,
            "jdbc:postgresql:///datahub",
            "org.postgresql.Driver",
            true,
            "auto",
            false,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null);

    JdbcConnectionCustomizer first =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            return Optional.of(
                CrossCloudIamUtils.CrossCloudConfig.of(
                    "org.postgresql.Driver", context.originalUrl(), Map.of("a", "1"), false));
          }
        };
    JdbcConnectionCustomizer second =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            return Optional.of(
                CrossCloudIamUtils.CrossCloudConfig.of(
                    "org.postgresql.Driver", context.originalUrl(), Map.of("b", "2"), false));
          }
        };

    JdbcConnectionCustomizers.resolve(ctx, List.of(first, second));
  }

  @Test
  public void resolve_postCustomizeRunsWhenUnclaimed() {
    JdbcConnectionContext ctx =
        new JdbcConnectionContext(
            JdbcConnectionCustomizer.PoolRole.PRIMARY,
            "jdbc:postgresql://localhost:5432/datahub",
            "org.postgresql.Driver",
            false,
            "auto",
            false,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null);

    JdbcConnectionCustomizer decorator =
        new JdbcConnectionCustomizer() {
          @Override
          public void postCustomize(
              @Nonnull MutableJdbcConnectionConfig config, @Nonnull JdbcConnectionContext context) {
            config.getCustomProperties().put("ApplicationName", "datahub-gms");
          }
        };

    CrossCloudIamUtils.CrossCloudConfig result =
        JdbcConnectionCustomizers.resolve(ctx, List.of(decorator));

    assertEquals(result.customProperties.get("ApplicationName"), "datahub-gms");
    assertFalse(result.clearPassword);
  }

  @Test
  public void localEbeanConfigFactory_appliesCustomizerAndClearsPassword() {
    LocalEbeanConfigFactory factory = new LocalEbeanConfigFactory();
    ReflectionTestUtils.setField(factory, "ebeanDatasourceUsername", "iam-user");
    ReflectionTestUtils.setField(factory, "ebeanDatasourcePassword", "default-datahub");
    ReflectionTestUtils.setField(factory, "ebeanDatasourceDriver", "org.postgresql.Driver");
    ReflectionTestUtils.setField(factory, "ebeanDatasourceUrl", "jdbc:postgresql:///datahub");
    ReflectionTestUtils.setField(factory, "postgresMetadataSchema", "public");
    ReflectionTestUtils.setField(factory, "ebeanMinConnections", 2);
    ReflectionTestUtils.setField(factory, "ebeanMaxConnections", 10);
    ReflectionTestUtils.setField(factory, "ebeanMaxInactiveTimeSecs", 120);
    ReflectionTestUtils.setField(factory, "ebeanMaxAgeMinutes", 120);
    ReflectionTestUtils.setField(factory, "ebeanLeakTimeMinutes", 15);
    ReflectionTestUtils.setField(factory, "ebeanWaitTimeoutMillis", 1000);
    ReflectionTestUtils.setField(factory, "ebeanAutoCommit", true);
    ReflectionTestUtils.setField(factory, "useIamAuth", true);
    ReflectionTestUtils.setField(factory, "postgresUseIamAuth", false);
    ReflectionTestUtils.setField(factory, "cloudProvider", "auto");

    JdbcConnectionCustomizer customizer =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            assertEquals(context.poolRole(), PoolRole.READ_POOL);
            assertTrue(context.urlInheritedFromPrimary());
            return Optional.of(
                CrossCloudIamUtils.CrossCloudConfig.of(
                    "org.postgresql.Driver",
                    "jdbc:postgresql:///datahub",
                    Map.of("socketFactory", "com.example.EnterpriseSocketFactory"),
                    true));
          }
        };
    ReflectionTestUtils.setField(factory, "jdbcConnectionCustomizers", providerOf(customizer));

    DataSourceConfig ds =
        factory.buildDataSourceConfig(
            "jdbc:postgresql:///datahub?instance=primary",
            JdbcConnectionCustomizer.PoolRole.READ_POOL,
            true,
            null);

    assertEquals(ds.getPassword(), "");
    assertEquals(ds.getDriver(), "org.postgresql.Driver");
    assertEquals(
        ds.getCustomProperties().get("socketFactory"), "com.example.EnterpriseSocketFactory");
  }

  @Test
  public void pgQueueEbeanConfigFactory_appliesCustomizerAndClearsPassword() {
    PgQueueEbeanConfigFactory factory = new PgQueueEbeanConfigFactory();
    ReflectionTestUtils.setField(factory, "username", "iam-user");
    ReflectionTestUtils.setField(factory, "password", "static-pass");
    ReflectionTestUtils.setField(factory, "driver", "org.postgresql.Driver");
    ReflectionTestUtils.setField(factory, "url", "jdbc:postgresql:///datahub");
    ReflectionTestUtils.setField(factory, "minConnections", 1);
    ReflectionTestUtils.setField(factory, "maxConnections", 4);
    ReflectionTestUtils.setField(factory, "maxInactiveTimeSecs", 120);
    ReflectionTestUtils.setField(factory, "maxAgeMinutes", 120);
    ReflectionTestUtils.setField(factory, "leakTimeMinutes", 15);
    ReflectionTestUtils.setField(factory, "waitTimeoutMillis", 1000);
    ReflectionTestUtils.setField(factory, "useIamAuth", true);
    ReflectionTestUtils.setField(factory, "postgresUseIamAuth", false);
    ReflectionTestUtils.setField(factory, "cloudProvider", "auto");

    JdbcConnectionCustomizer customizer =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            assertEquals(context.poolRole(), PoolRole.PG_QUEUE);
            return Optional.of(
                CrossCloudIamUtils.CrossCloudConfig.of(
                    "org.postgresql.Driver", context.originalUrl(), Map.of("k", "v"), true));
          }
        };
    ReflectionTestUtils.setField(factory, "jdbcConnectionCustomizers", providerOf(customizer));

    DataSourceConfig ds = factory.buildDataSourceConfig(null);

    assertEquals(ds.getPassword(), "");
    assertEquals(ds.getCustomProperties().get("k"), "v");
  }

  @Test
  public void primaryStorageResolverFactory_usesCustomizerForDistinctReadEndpoint() {
    PrimaryStorageResolverFactory factory = new PrimaryStorageResolverFactory();
    ConfigurationProvider configProvider = mock(ConfigurationProvider.class);
    EbeanConfiguration ebean = new EbeanConfiguration();
    ebean.setUrl("jdbc:postgresql:///datahub");
    ReadPoolConfiguration readPool = new ReadPoolConfiguration();
    readPool.setEnabled(true);
    ebean.setReadPool(readPool);
    DataHubConfiguration dataHub = new DataHubConfiguration();
    dataHub.setReadOnly(false);
    when(configProvider.getEbean()).thenReturn(ebean);
    when(configProvider.getDatahub()).thenReturn(dataHub);

    JdbcConnectionCustomizer customizer =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<Boolean> isDistinctReadEndpoint(
              @Nonnull EbeanConfiguration ebeanConfig, @Nullable Environment environment) {
            return Optional.of(true);
          }
        };
    ReflectionTestUtils.setField(factory, "configurationProvider", configProvider);
    ReflectionTestUtils.setField(factory, "jdbcConnectionCustomizers", providerOf(customizer));

    Database primaryDb = mock(Database.class);
    Database readDb = mock(Database.class);
    @SuppressWarnings("unchecked")
    ObjectProvider<Database> readPoolProvider = mock(ObjectProvider.class);
    when(readPoolProvider.getIfAvailable()).thenReturn(readDb);
    when(readPoolProvider.getObject()).thenReturn(readDb);

    PrimaryStorageResolver resolver =
        ReflectionTestUtils.invokeMethod(
            factory, "ebeanPrimaryStorageResolver", primaryDb, readPoolProvider);

    assertTrue(resolver.getRegistry().isDistinctReadEndpoint());
  }

  @Test
  public void awsClientFactory_nonAwsClaimBlocksIrsaFallthrough() {
    AwsClientFactory factory = new AwsClientFactory();
    ReflectionTestUtils.setField(factory, "ebeanUseIamAuth", true);
    ReflectionTestUtils.setField(factory, "ebeanCloudProvider", "auto");
    ReflectionTestUtils.setField(factory, "ebeanDatasourceUrl", "jdbc:postgresql:///datahub");

    JdbcConnectionCustomizer gcpClaimer =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<String> detectCloudProvider(@Nonnull JdbcConnectionContext context) {
            return Optional.of("gcp");
          }
        };
    ReflectionTestUtils.setField(factory, "jdbcConnectionCustomizers", providerOf(gcpClaimer));

    String prevToken = System.getProperty("aws.webIdentityTokenFile");
    System.setProperty("aws.webIdentityTokenFile", "/var/run/secrets/eks/token");
    try {
      Boolean isAws = ReflectionTestUtils.invokeMethod(factory, "isAwsCloudForEbean");
      assertFalse(isAws);
    } finally {
      if (prevToken == null) {
        System.clearProperty("aws.webIdentityTokenFile");
      } else {
        System.setProperty("aws.webIdentityTokenFile", prevToken);
      }
    }
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void isDistinctReadEndpoint_multipleClaimantsFailFast() {
    EbeanConfiguration ebean = new EbeanConfiguration();
    ebean.setUrl("jdbc:postgresql:///datahub");
    JdbcConnectionCustomizer first =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<Boolean> isDistinctReadEndpoint(
              @Nonnull EbeanConfiguration ebeanConfig, @Nullable Environment environment) {
            return Optional.of(true);
          }
        };
    JdbcConnectionCustomizer second =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<Boolean> isDistinctReadEndpoint(
              @Nonnull EbeanConfiguration ebeanConfig, @Nullable Environment environment) {
            return Optional.of(false);
          }
        };
    JdbcConnectionCustomizers.isDistinctReadEndpoint(ebean, null, List.of(first, second));
  }

  @Test
  public void jdbcConnectionContext_toStringRedactsSecrets() {
    JdbcConnectionContext ctx =
        new JdbcConnectionContext(
            JdbcConnectionCustomizer.PoolRole.PRIMARY,
            "jdbc:postgresql://host:5432/datahub",
            "org.postgresql.Driver",
            true,
            "auto",
            false,
            null,
            "us-east-1",
            "AKIA_EXAMPLE",
            "super-secret-aws-key",
            "super-secret-session-token",
            "/path/to/gcp-creds.json",
            "my-gcp-project",
            null);
    String rendered = ctx.toString();
    assertFalse(rendered.contains("super-secret-aws-key"));
    assertFalse(rendered.contains("super-secret-session-token"));
    assertFalse(rendered.contains("/path/to/gcp-creds.json"));
    assertTrue(rendered.contains("<redacted>"));
  }

  @Test
  public void awsClientFactory_builtInNonAwsDetectionBlocksIrsaFallthrough() {
    if (hasNonEmptyEnv("AWS_REGION")
        || hasNonEmptyEnv("AWS_ACCESS_KEY_ID")
        || hasNonEmptyEnv("AWS_SECRET_ACCESS_KEY")
        || hasNonEmptyEnv("AWS_SESSION_TOKEN")) {
      throw new org.testng.SkipException(
          "Skipping built-in non-AWS detection test because AWS_* env vars are set in host env");
    }
    AwsClientFactory factory = new AwsClientFactory();
    ReflectionTestUtils.setField(factory, "ebeanUseIamAuth", true);
    ReflectionTestUtils.setField(factory, "ebeanCloudProvider", "auto");
    ReflectionTestUtils.setField(
        factory, "ebeanDatasourceUrl", "jdbc:postgresql://cloudsql.googleapis.com:5432/datahub");

    String prevToken = System.getProperty("aws.webIdentityTokenFile");
    System.setProperty("aws.webIdentityTokenFile", "/var/run/secrets/eks/token");
    try {
      Boolean isAws = ReflectionTestUtils.invokeMethod(factory, "isAwsCloudForEbean");
      assertFalse(isAws);
    } finally {
      if (prevToken == null) {
        System.clearProperty("aws.webIdentityTokenFile");
      } else {
        System.setProperty("aws.webIdentityTokenFile", prevToken);
      }
    }
  }

  @Test
  public void poolRole_ofReturnsOssConstantsAndOpensExtensionRoles() {
    assertSame(PoolRole.of("PRIMARY"), PoolRole.PRIMARY);
    assertSame(PoolRole.of("PG_CRON_ADMIN"), PoolRole.PG_CRON_ADMIN);

    PoolRole extension = PoolRole.of("analytics_store");
    assertEquals(extension, new PoolRole("analytics_store"));
    assertNotEquals(extension, PoolRole.PRIMARY);
    assertEquals(extension.toString(), "analytics_store");
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void poolRole_rejectsBlankId() {
    PoolRole.of(" ");
  }

  @Test
  public void configureDataSource_extensionPoolIsClaimedAndPasswordCleared() {
    PoolRole extensionRole = PoolRole.of("analytics_store");
    JdbcConnectionCustomizer customizer =
        new JdbcConnectionCustomizer() {
          @Override
          public Optional<CrossCloudIamUtils.CrossCloudConfig> configure(
              @Nonnull JdbcConnectionContext context) {
            if (!extensionRole.equals(context.poolRole())) {
              return Optional.empty();
            }
            return Optional.of(
                CrossCloudIamUtils.CrossCloudConfig.of(
                    "com.example.Driver",
                    context.originalUrl() + "?sslmode=require",
                    Map.of("socketFactory", "com.example.SocketFactory"),
                    true));
          }
        };
    JdbcConnectionContext context =
        JdbcConnectionContext.fromEbeanSettings(
            extensionRole,
            "jdbc:postgresql://db/analytics",
            "org.postgresql.Driver",
            false,
            new MockEnvironment());

    DataSourceConfig ds = new DataSourceConfig();
    JdbcConnectionCustomizers.configureDataSource(
        ds, context, "analytics", "static-pass", List.of(customizer));

    assertEquals(ds.getUsername(), "analytics");
    assertEquals(ds.getPassword(), "");
    assertEquals(ds.getDriver(), "com.example.Driver");
    assertEquals(ds.getUrl(), "jdbc:postgresql://db/analytics?sslmode=require");
    assertEquals(ds.getCustomProperties().get("socketFactory"), "com.example.SocketFactory");
  }

  @Test
  public void fromEbeanSettings_readsSharedIamSettings() {
    MockEnvironment env =
        new MockEnvironment()
            .withProperty("ebean.postgresUseIamAuth", "true")
            .withProperty("ebean.cloudProvider", "aws")
            .withProperty("AWS_REGION", "us-east-1");

    JdbcConnectionContext context =
        JdbcConnectionContext.fromEbeanSettings(
            PoolRole.of("analytics_store"), "jdbc:postgresql://db/a", null, true, env);

    assertTrue(context.shouldUseIam());
    assertEquals(context.cloudProvider(), "aws");
    assertEquals(context.awsRegion(), "us-east-1");
    assertTrue(context.urlInheritedFromPrimary());
    assertSame(context.environment(), env);

    JdbcConnectionContext defaults =
        JdbcConnectionContext.fromEbeanSettings(
            PoolRole.PRIMARY, "jdbc:postgresql://db/a", null, false, new MockEnvironment());
    assertFalse(defaults.shouldUseIam());
    assertEquals(defaults.cloudProvider(), "auto");
    assertNull(defaults.awsRegion());
  }

  @SuppressWarnings("unchecked")
  private static ObjectProvider<JdbcConnectionCustomizer> providerOf(
      JdbcConnectionCustomizer... customizers) {
    ObjectProvider<JdbcConnectionCustomizer> provider = mock(ObjectProvider.class);
    when(provider.orderedStream()).thenAnswer(inv -> Stream.of(customizers));
    return provider;
  }

  private static boolean hasNonEmptyEnv(String name) {
    String v = System.getenv(name);
    return v != null && !v.isEmpty();
  }
}
