package com.linkedin.gms.factory.common;

import com.linkedin.metadata.config.postgres.JdbcUrlParser;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.ebean.config.DatabaseConfig;
import io.ebean.datasource.DataSourceConfig;
import io.ebean.datasource.DataSourcePoolListener;
import java.sql.Connection;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;

@Slf4j
@Configuration
public class LocalEbeanConfigFactory {

  @Value("${ebean.username}")
  private String ebeanDatasourceUsername;

  @Value("${ebean.password}")
  private String ebeanDatasourcePassword;

  @Value("${ebean.driver}")
  private String ebeanDatasourceDriver;

  @Value("${ebean.url}")
  private String ebeanDatasourceUrl;

  /** Metadata schema ({@code DATAHUB_POSTGRES_SCHEMA}). Applied to Postgres Ebean URLs. */
  @Value("${postgres.schema:public}")
  private String postgresMetadataSchema;

  @Value("${ebean.minConnections:2}")
  private Integer ebeanMinConnections;

  @Value("${ebean.maxConnections:50}")
  private Integer ebeanMaxConnections;

  @Value("${ebean.maxInactiveTimeSeconds:120}")
  private Integer ebeanMaxInactiveTimeSecs;

  @Value("${ebean.maxAgeMinutes:120}")
  private Integer ebeanMaxAgeMinutes;

  @Value("${ebean.leakTimeMinutes:15}")
  private Integer ebeanLeakTimeMinutes;

  @Value("${ebean.waitTimeoutMillis:1000}")
  private Integer ebeanWaitTimeoutMillis;

  @Value("${ebean.autoCommit:true}")
  private Boolean ebeanAutoCommit;

  @Value("${ebean.autoCreateDdl:false}")
  private Boolean ebeanAutoCreate;

  @Value("${ebean.postgresUseIamAuth:false}")
  private Boolean postgresUseIamAuth;

  @Value("${ebean.useIamAuth:false}")
  private Boolean useIamAuth;

  @Value("${ebean.cloudProvider:auto}")
  private String cloudProvider;

  // Environment variable properties for cloud detection
  @Value("${AWS_REGION:#{null}}")
  private String awsRegion;

  @Value("${AWS_ACCESS_KEY_ID:#{null}}")
  private String awsAccessKeyId;

  @Value("${AWS_SECRET_ACCESS_KEY:#{null}}")
  private String awsSecretAccessKey;

  @Value("${AWS_SESSION_TOKEN:#{null}}")
  private String awsSessionToken;

  @Value("${GOOGLE_APPLICATION_CREDENTIALS:#{null}}")
  private String googleApplicationCredentials;

  @Value("${GCP_PROJECT:#{null}}")
  private String gcpProject;

  @Value("${INSTANCE_CONNECTION_NAME:#{null}}")
  private String instanceConnectionName;

  @Autowired(required = false)
  @Qualifier("defaultAwsCredentialsProvider")
  private AwsCredentialsProvider defaultAwsCredentialsProvider;

  @Autowired(required = false)
  private ObjectProvider<JdbcConnectionCustomizer> jdbcConnectionCustomizers;

  @Autowired(required = false)
  private Environment environment;

  public static DataSourcePoolListener getListenerToTrackCounts(
      MetricUtils metricUtils, String metricName) {
    final String counterName = "ebeans_connection_pool_size_" + metricName;
    return new DataSourcePoolListener() {
      @Override
      public void onAfterBorrowConnection(Connection connection) {
        if (metricUtils != null) metricUtils.increment(counterName, 1);
      }

      @Override
      public void onBeforeReturnConnection(Connection connection) {
        if (metricUtils != null) metricUtils.increment(counterName, -1);
      }
    };
  }

  @Bean("ebeanDataSourceConfig")
  public DataSourceConfig buildDataSourceConfig(MetricUtils metricUtils) {
    log.debug(
        "Building ebean datasource (shared AWS credentials present={})",
        defaultAwsCredentialsProvider != null);
    return buildDataSourceConfig(ebeanDatasourceUrl, metricUtils);
  }

  public DataSourceConfig buildDataSourceConfig(String dataSourceUrl, MetricUtils metricUtils) {
    return buildDataSourceConfig(
        dataSourceUrl, JdbcConnectionCustomizer.PoolRole.PRIMARY, false, metricUtils);
  }

  public DataSourceConfig buildDataSourceConfig(
      String dataSourceUrl,
      JdbcConnectionCustomizer.PoolRole poolRole,
      boolean urlInheritedFromPrimary,
      MetricUtils metricUtils) {
    DataSourceConfig dataSourceConfig = new DataSourceConfig();

    // Configure cross-cloud IAM authentication (with extension customizers evaluated first)
    boolean shouldUseIam = useIamAuth || postgresUseIamAuth;

    JdbcConnectionContext context =
        new JdbcConnectionContext(
            poolRole,
            dataSourceUrl,
            ebeanDatasourceDriver,
            shouldUseIam,
            cloudProvider,
            urlInheritedFromPrimary,
            environment,
            awsRegion,
            awsAccessKeyId,
            awsSecretAccessKey,
            awsSessionToken,
            googleApplicationCredentials,
            gcpProject,
            instanceConnectionName);

    CrossCloudIamUtils.CrossCloudConfig crossCloudConfig =
        JdbcConnectionCustomizers.resolve(
            context, JdbcConnectionCustomizers.load(jdbcConnectionCustomizers));

    dataSourceConfig.setUsername(ebeanDatasourceUsername);
    dataSourceConfig.setPassword(crossCloudConfig.clearPassword ? "" : ebeanDatasourcePassword);
    dataSourceConfig.setUrl(
        JdbcUrlParser.applyPostgresMetadataSchema(crossCloudConfig.url, postgresMetadataSchema));
    dataSourceConfig.setDriver(crossCloudConfig.driver);
    dataSourceConfig.setMinConnections(ebeanMinConnections);
    dataSourceConfig.setMaxConnections(ebeanMaxConnections);
    dataSourceConfig.setMaxInactiveTimeSecs(ebeanMaxInactiveTimeSecs);
    dataSourceConfig.setMaxAgeMinutes(ebeanMaxAgeMinutes);
    dataSourceConfig.setLeakTimeMinutes(ebeanLeakTimeMinutes);
    dataSourceConfig.setWaitTimeoutMillis(ebeanWaitTimeoutMillis);
    dataSourceConfig.setAutoCommit(ebeanAutoCommit);
    dataSourceConfig.setListener(getListenerToTrackCounts(metricUtils, "main"));
    EbeanPoolDefaults.applyDefaultTransactionIsolation(dataSourceConfig);

    // Set custom properties for IAM authentication
    if (crossCloudConfig.customProperties != null) {
      dataSourceConfig.setCustomProperties(crossCloudConfig.customProperties);
    }

    return dataSourceConfig;
  }

  @Bean(name = "gmsEbeanDatabaseConfig")
  protected DatabaseConfig createInstance(
      @Qualifier("ebeanDataSourceConfig") DataSourceConfig config,
      List<EbeanConfigCustomizer> customizers) {
    DatabaseConfig serverConfig = new DatabaseConfig();
    serverConfig.setName("gmsEbeanDatabaseConfig");
    serverConfig.setDataSourceConfig(config);
    serverConfig.setDdlGenerate(ebeanAutoCreate);
    serverConfig.setDdlRun(ebeanAutoCreate);
    customizers.forEach(customizer -> customizer.customize(serverConfig));
    return serverConfig;
  }
}
