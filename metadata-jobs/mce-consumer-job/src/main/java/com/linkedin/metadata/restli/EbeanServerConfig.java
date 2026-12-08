package com.linkedin.metadata.restli;

import static com.linkedin.gms.factory.common.LocalEbeanConfigFactory.getListenerToTrackCounts;

import com.linkedin.gms.factory.common.CrossCloudIamUtils;
import com.linkedin.gms.factory.common.EbeanPoolDefaults;
import com.linkedin.gms.factory.common.JdbcConnectionContext;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizer;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizers;
import com.linkedin.metadata.config.postgres.JdbcUrlParser;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.ebean.datasource.DataSourceConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;

@Configuration
public class EbeanServerConfig {
  @Value("${ebean.username}")
  private String ebeanDatasourceUsername;

  @Value("${ebean.password}")
  private String ebeanDatasourcePassword;

  @Value("${ebean.driver}")
  private String ebeanDatasourceDriver;

  @Value("${ebean.minConnections:1}")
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

  @Value("${ebean.autoCreateDdl:false}")
  private Boolean ebeanAutoCreate;

  @Value("${ebean.postgresUseIamAuth:false}")
  private Boolean postgresUseIamAuth;

  @Value("${ebean.useIamAuth:false}")
  private Boolean useIamAuth;

  @Value("${ebean.cloudProvider:auto}")
  private String cloudProvider;

  /** Metadata schema ({@code DATAHUB_POSTGRES_SCHEMA}). Applied to Postgres Ebean URLs. */
  @Value("${postgres.schema:public}")
  private String postgresMetadataSchema;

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
  private ObjectProvider<JdbcConnectionCustomizer> jdbcConnectionCustomizers;

  @Autowired(required = false)
  private Environment environment;

  @Bean("ebeanDataSourceConfig")
  @Primary
  @DependsOn("defaultAwsCredentialsProvider")
  public DataSourceConfig buildDataSourceConfig(
      @Value("${ebean.url}") String dataSourceUrl, MetricUtils metricUtils) {
    DataSourceConfig dataSourceConfig = new DataSourceConfig();

    // Configure cross-cloud IAM authentication (with extension customizers evaluated first)
    boolean shouldUseIam = useIamAuth || postgresUseIamAuth;

    JdbcConnectionContext context =
        new JdbcConnectionContext(
            JdbcConnectionCustomizer.PoolRole.MCE_CONSUMER,
            dataSourceUrl,
            ebeanDatasourceDriver,
            shouldUseIam,
            cloudProvider,
            false,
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
    dataSourceConfig.setListener(getListenerToTrackCounts(metricUtils, "mce-consumer"));
    EbeanPoolDefaults.applyDefaultTransactionIsolation(dataSourceConfig);

    // Set custom properties for IAM authentication
    if (crossCloudConfig.customProperties != null) {
      dataSourceConfig.setCustomProperties(crossCloudConfig.customProperties);
    }

    return dataSourceConfig;
  }
}
