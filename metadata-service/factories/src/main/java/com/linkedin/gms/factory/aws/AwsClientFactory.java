package com.linkedin.gms.factory.aws;

import com.linkedin.gms.factory.common.CrossCloudIamUtils;
import com.linkedin.gms.factory.common.JdbcConnectionContext;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizer;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizers;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.gms.factory.kafka.DataHubMskIamClientCallbackHandler;
import com.linkedin.gms.factory.kafka.KafkaMskIamAuth;
import com.linkedin.metadata.config.ObjectStorageConfiguration;
import com.linkedin.metadata.config.search.EmbeddingProviderConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.utils.aws.AwsClientCredentials;
import jakarta.annotation.Nullable;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.utils.SdkAutoCloseable;

/**
 * Process-wide AWS credential and object-storage client lifecycle for GMS.
 *
 * <p>Centralizes one process-owned {@link DefaultCredentialsProvider} ({@code builder().build()},
 * closed on shutdown) and shared S3 clients so IRSA refresh tasks are not orphaned by per-call
 * credential-chain construction. Callers should inject these beans rather than creating their own
 * credential providers or S3 clients.
 *
 * <p>Non-AWS environments (no region/endpoint, no IAM auth, no Bedrock, no MSK IAM, no
 * object-storage role) skip bean creation and do not fail startup.
 */
@Slf4j
@Configuration
public class AwsClientFactory {

  private static final String OBJECT_STORAGE_SESSION_NAME = "object-storage-session";

  @Autowired(required = false)
  private ConfigurationProvider configurationProvider;

  @Autowired(required = false)
  private KafkaProperties kafkaProperties;

  @Value("${ebean.useIamAuth:false}")
  private boolean ebeanUseIamAuth;

  @Value("${ebean.postgresUseIamAuth:false}")
  private boolean ebeanPostgresUseIamAuth;

  @Value("${ebean.cloudProvider:auto}")
  private String ebeanCloudProvider = "auto";

  @Value("${ebean.url:#{null}}")
  @Nullable
  private String ebeanDatasourceUrl;

  @Autowired(required = false)
  @Nullable
  private ObjectProvider<JdbcConnectionCustomizer> jdbcConnectionCustomizers;

  @Autowired(required = false)
  @Nullable
  private Environment environment;

  @Nullable private DefaultCredentialsProvider defaultCredentialsProvider;
  @Nullable private StsAssumeRoleCredentialsProvider objectStorageRoleCredentialsProvider;
  @Nullable private S3Client managedObjectStorageS3Client;
  @Nullable private S3Presigner managedObjectStorageS3Presigner;

  /**
   * The only place in GMS that constructs {@link DefaultCredentialsProvider}.
   *
   * <p>Uses {@code builder().build()} once (not deprecated {@code create()}) and stores the result
   * for {@link PreDestroy} {@code close()}. Callers must inject this bean and must not {@code
   * close()} it. Created when AWS region/endpoint, web identity, OpenSearch IAM auth, Bedrock
   * embedding, Ebean JDBC IAM, MSK IAM, or object-storage role assumption is configured. Also bound
   * into JDBC and MSK IAM so they reuse this provider.
   */
  @Bean(name = "defaultAwsCredentialsProvider")
  @Nullable
  protected AwsCredentialsProvider defaultAwsCredentialsProvider() {
    if (!isAwsCredentialsRequired()) {
      log.debug(
          "Skipping DefaultCredentialsProvider (no AWS region/endpoint, web identity, OpenSearch IAM, Bedrock, Ebean IAM, MSK IAM, or object-storage roleArn)");
      return null;
    }
    log.info("Creating shared DefaultCredentialsProvider bean");
    defaultCredentialsProvider = DefaultCredentialsProvider.builder().build();
    AwsJdbcIamAuth.installSharedCredentials(defaultCredentialsProvider);
    DataHubMskIamClientCallbackHandler.installSharedCredentials(defaultCredentialsProvider);
    return defaultCredentialsProvider;
  }

  @Bean(name = "objectStorageCredentialsProvider")
  @Nullable
  protected AwsCredentialsProvider objectStorageCredentialsProvider(
      @Autowired(required = false) @Qualifier("defaultAwsCredentialsProvider")
          AwsCredentialsProvider defaultProvider,
      @Autowired(required = false) @Qualifier("stsClient") StsClient stsClient) {
    String roleArn = getObjectStorageRoleArn();
    if (roleArn == null) {
      return defaultProvider;
    }
    if (stsClient == null) {
      // Soft-skip so search-only / non-AWS processes that import this factory still start.
      // objectStorageS3Client fails fast when roleArn is set with AWS region/endpoint present.
      log.warn(
          "datahub.objectStorage.roleArn is set but StsClient is unavailable; skipping assume-role credentials");
      return null;
    }
    log.info("Creating shared StsAssumeRoleCredentialsProvider for object storage");
    objectStorageRoleCredentialsProvider =
        StsAssumeRoleCredentialsProvider.builder()
            .stsClient(stsClient)
            .refreshRequest(r -> r.roleArn(roleArn).roleSessionName(OBJECT_STORAGE_SESSION_NAME))
            .asyncCredentialUpdateEnabled(true)
            .build();
    return objectStorageRoleCredentialsProvider;
  }

  @Bean(name = "objectStorageS3Client")
  @Nullable
  protected S3Client objectStorageS3Client(
      @Autowired(required = false) @Qualifier("objectStorageCredentialsProvider")
          AwsCredentialsProvider credentialsProvider) {
    String roleArn = getObjectStorageRoleArn();
    boolean hasRoleArn = roleArn != null;

    String endpointUrl = envOrProperty("AWS_ENDPOINT_URL");
    boolean hasAwsEndpoint = endpointUrl != null && !endpointUrl.isEmpty();
    boolean hasAwsRegion = hasAwsRegion();

    if (!hasRoleArn && !hasAwsEndpoint && !hasAwsRegion) {
      log.debug(
          "Skipping shared object storage S3Client (no roleArn, AWS_ENDPOINT_URL, AWS_REGION, or aws.region)");
      return null;
    }

    if (hasRoleArn && credentialsProvider == null) {
      // Soft-skip so search-only contexts that import AwsClientFactory without StsClientFactory
      // (e.g. MAE) still start when DATAHUB_ROLE_ARN is present alongside AWS_REGION.
      log.warn(
          "datahub.objectStorage.roleArn is set but assume-role credentials are unavailable; "
              + "skipping shared S3Client (object storage will be unavailable until StsClient is wired)");
      return null;
    }

    AwsCredentialsProvider resolvedCredentials = credentialsProvider;
    if (resolvedCredentials == null) {
      if (hasAwsEndpoint) {
        // LocalStack / custom endpoint: never fall through to the IRSA default chain.
        resolvedCredentials =
            StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));
      } else {
        log.debug(
            "Skipping shared object storage S3Client (no explicit credentials provider; "
                + "AWS SDK would otherwise build a new IRSA DefaultCredentialsProvider)");
        return null;
      }
    }

    try {
      var clientBuilder = S3Client.builder();
      clientBuilder.credentialsProvider(resolvedCredentials);
      if (hasAwsEndpoint) {
        clientBuilder.endpointOverride(java.net.URI.create(endpointUrl));
        clientBuilder.forcePathStyle(true);
        if (!hasAwsRegion) {
          clientBuilder.region(Region.US_EAST_1);
        }
      }

      log.info("Creating shared object storage S3Client bean");
      managedObjectStorageS3Client = clientBuilder.build();
      return managedObjectStorageS3Client;
    } catch (Exception e) {
      // Explicit role assumption misconfiguration should fail fast. Opportunistic
      // region/endpoint-only setup (including invalid LocalStack URLs in tests / non-AWS)
      // soft-skips.
      if (hasRoleArn) {
        throw new IllegalStateException("Failed to create shared object storage S3Client", e);
      }
      if (isExpectedNonAwsFailure(e) || isInvalidEndpointConfiguration(e)) {
        log.debug(
            "Skipping shared object storage S3Client (AWS SDK not usable in this environment): {}",
            e.getMessage());
        return null;
      }
      throw new IllegalStateException("Failed to create shared object storage S3Client", e);
    }
  }

  @Bean(name = "objectStorageS3Presigner")
  @Nullable
  protected S3Presigner objectStorageS3Presigner(
      @Autowired(required = false) @Qualifier("objectStorageS3Client") S3Client s3Client) {
    if (s3Client == null) {
      return null;
    }
    managedObjectStorageS3Presigner = buildPresigner(s3Client);
    return managedObjectStorageS3Presigner;
  }

  @PreDestroy
  public void shutdown() {
    closeQuietly(managedObjectStorageS3Presigner);
    managedObjectStorageS3Presigner = null;
    closeQuietly(managedObjectStorageS3Client);
    managedObjectStorageS3Client = null;
    closeQuietly(objectStorageRoleCredentialsProvider);
    objectStorageRoleCredentialsProvider = null;
    if (defaultCredentialsProvider != null) {
      AwsJdbcIamAuth.resetIfInstalled(defaultCredentialsProvider);
      DataHubMskIamClientCallbackHandler.resetIfInstalled(defaultCredentialsProvider);
      closeQuietly(defaultCredentialsProvider);
      defaultCredentialsProvider = null;
    }
  }

  @Nonnull
  private static S3Presigner buildPresigner(@Nonnull S3Client s3Client) {
    var presignerBuilder =
        S3Presigner.builder()
            .credentialsProvider(AwsClientCredentials.requireFrom(s3Client))
            .region(s3Client.serviceClientConfiguration().region());

    String endpointUrl = envOrProperty("AWS_ENDPOINT_URL");
    if (endpointUrl != null && !endpointUrl.isEmpty()) {
      presignerBuilder.endpointOverride(java.net.URI.create(endpointUrl));
      presignerBuilder.serviceConfiguration(
          software.amazon.awssdk.services.s3.S3Configuration.builder()
              .pathStyleAccessEnabled(true)
              .build());
    }

    return presignerBuilder.build();
  }

  @Nullable
  private ObjectStorageConfiguration getObjectStorageConfiguration() {
    return resolveObjectStorageConfiguration(configurationProvider);
  }

  @Nullable
  private String getObjectStorageRoleArn() {
    return resolveObjectStorageRoleArn(configurationProvider);
  }

  /**
   * Shared object-storage roleArn lookup for factories that need to know whether STS/S3 should be
   * created for assume-role.
   */
  @Nullable
  public static String resolveObjectStorageRoleArn(
      @Nullable ConfigurationProvider configurationProvider) {
    ObjectStorageConfiguration objectStorageConfiguration =
        resolveObjectStorageConfiguration(configurationProvider);
    if (objectStorageConfiguration == null) {
      return null;
    }
    String roleArn = objectStorageConfiguration.getRoleArn();
    if (roleArn == null || roleArn.trim().isEmpty()) {
      return null;
    }
    return roleArn.trim();
  }

  public static boolean isObjectStorageRoleArnConfigured(
      @Nullable ConfigurationProvider configurationProvider) {
    return resolveObjectStorageRoleArn(configurationProvider) != null;
  }

  @Nullable
  private static ObjectStorageConfiguration resolveObjectStorageConfiguration(
      @Nullable ConfigurationProvider configurationProvider) {
    if (configurationProvider == null || configurationProvider.getDatahub() == null) {
      return null;
    }
    return configurationProvider.getDatahub().getObjectStorage();
  }

  static boolean isAwsConfigured() {
    return hasAwsEndpoint() || hasAwsRegion() || hasWebIdentityConfiguration();
  }

  private static boolean hasWebIdentityConfiguration() {
    return (hasText(envOrProperty("AWS_ROLE_ARN"))
            && hasText(envOrProperty("AWS_WEB_IDENTITY_TOKEN_FILE")))
        || (hasText(System.getProperty("aws.roleArn"))
            && hasText(System.getProperty("aws.webIdentityTokenFile")));
  }

  /** True when semantic search uses aws-bedrock and a target region is configured. */
  boolean isBedrockEmbeddingConfigured() {
    if (configurationProvider == null || configurationProvider.getElasticSearch() == null) {
      return false;
    }
    EntityIndexConfiguration entityIndex =
        configurationProvider.getElasticSearch().getEntityIndex();
    if (entityIndex == null) {
      return false;
    }
    SemanticSearchConfiguration semanticSearch = entityIndex.getSemanticSearch();
    if (semanticSearch == null || !semanticSearch.isEnabled()) {
      return false;
    }
    EmbeddingProviderConfiguration embeddingProvider = semanticSearch.getEmbeddingProvider();
    if (embeddingProvider == null || !"aws-bedrock".equalsIgnoreCase(embeddingProvider.getType())) {
      return false;
    }
    EmbeddingProviderConfiguration.BedrockConfig bedrock = embeddingProvider.getBedrock();
    return bedrock != null
        && bedrock.getAwsRegion() != null
        && !bedrock.getAwsRegion().trim().isEmpty();
  }

  /** True when any configured search cluster signs OpenSearch requests with AWS IAM. */
  boolean isOpenSearchIamAuthConfigured() {
    if (configurationProvider == null || configurationProvider.getElasticSearch() == null) {
      return false;
    }
    return configurationProvider.getElasticSearch().resolvedClusters().values().stream()
        .anyMatch(cluster -> cluster.isConfigured() && cluster.isOpensearchUseAwsIamAuth());
  }

  /** True when object storage is configured to assume an IAM role. */
  boolean isObjectStorageRoleArnConfigured() {
    return isObjectStorageRoleArnConfigured(configurationProvider);
  }

  /**
   * True when Ebean/Postgres JDBC uses AWS IAM token authentication on AWS.
   *
   * <p>{@code ebean.useIamAuth} is cross-cloud (GCP Cloud SQL uses it too). Do not construct an AWS
   * credential chain for GCP or traditional / on-prem databases.
   */
  boolean isEbeanIamAuthConfigured() {
    if (!ebeanUseIamAuth && !ebeanPostgresUseIamAuth) {
      return false;
    }
    return isAwsCloudForEbean();
  }

  /**
   * Explicit {@code ebean.cloudProvider} wins. In {@code auto}, consult {@link
   * JdbcConnectionCustomizer#detectCloudProvider} first, then {@link
   * CrossCloudIamUtils#detectCloudProvider}. When a non-AWS cloud (e.g. {@code gcp}) is detected,
   * return {@code false} rather than falling through to IRSA. Only when detection is inconclusive
   * ({@code traditional}) treat IRSA (web-identity token file) as AWS so EKS without {@code
   * AWS_REGION} still shares one credential chain.
   */
  boolean isAwsCloudForEbean() {
    if (ebeanCloudProvider != null
        && !ebeanCloudProvider.isBlank()
        && !"auto".equalsIgnoreCase(ebeanCloudProvider)) {
      return "aws".equalsIgnoreCase(ebeanCloudProvider);
    }
    JdbcConnectionContext context =
        new JdbcConnectionContext(
            JdbcConnectionCustomizer.PoolRole.PRIMARY,
            ebeanDatasourceUrl,
            null,
            ebeanUseIamAuth || ebeanPostgresUseIamAuth,
            "auto",
            false,
            environment,
            envOrProperty("AWS_REGION"),
            envOrProperty("AWS_ACCESS_KEY_ID"),
            envOrProperty("AWS_SECRET_ACCESS_KEY"),
            envOrProperty("AWS_SESSION_TOKEN"),
            envOrProperty("GOOGLE_APPLICATION_CREDENTIALS"),
            envOrProperty("GCP_PROJECT"),
            envOrProperty("INSTANCE_CONNECTION_NAME"));
    Optional<String> claimedCloud =
        JdbcConnectionCustomizers.detectCloudProvider(
            context, JdbcConnectionCustomizers.load(jdbcConnectionCustomizers));
    if (claimedCloud.isPresent()) {
      return "aws".equalsIgnoreCase(claimedCloud.get());
    }
    String detected =
        CrossCloudIamUtils.detectCloudProvider(
            ebeanDatasourceUrl,
            "auto",
            envOrProperty("AWS_REGION"),
            envOrProperty("AWS_ACCESS_KEY_ID"),
            envOrProperty("AWS_SECRET_ACCESS_KEY"),
            envOrProperty("AWS_SESSION_TOKEN"),
            envOrProperty("GOOGLE_APPLICATION_CREDENTIALS"),
            envOrProperty("GCP_PROJECT"),
            envOrProperty("INSTANCE_CONNECTION_NAME"));
    if ("aws".equalsIgnoreCase(detected)) {
      return true;
    }
    if (detected != null && !"traditional".equalsIgnoreCase(detected)) {
      return false;
    }
    return hasIrsaWebIdentity();
  }

  private static boolean hasIrsaWebIdentity() {
    return hasWebIdentityConfiguration()
        || hasText(envOrProperty("AWS_WEB_IDENTITY_TOKEN_FILE"))
        || hasText(System.getProperty("aws.webIdentityTokenFile"));
  }

  boolean isAwsCredentialsRequired() {
    return isAwsConfigured()
        || isBedrockEmbeddingConfigured()
        || isOpenSearchIamAuthConfigured()
        || isObjectStorageRoleArnConfigured()
        || isEbeanIamAuthConfigured()
        || isMskIamAuthConfigured();
  }

  /**
   * True when Kafka clients use AWS MSK IAM (documented {@code AWS_MSK_IAM} / {@code
   * IAMLoginModule} setup), including Pod Identity and instance-profile credentials without an
   * explicit region.
   */
  boolean isMskIamAuthConfigured() {
    List<Map<String, Object>> clients = new ArrayList<>();
    if (kafkaProperties == null) {
      clients.add(effectiveKafkaClientProperties(null, null));
    } else {
      Map<String, String> common = kafkaProperties.getProperties();
      clients.add(
          effectiveKafkaClientProperties(common, kafkaProperties.getConsumer().getProperties()));
      clients.add(
          effectiveKafkaClientProperties(common, kafkaProperties.getProducer().getProperties()));
      clients.add(
          effectiveKafkaClientProperties(common, kafkaProperties.getAdmin().getProperties()));
    }
    return clients.stream().anyMatch(KafkaMskIamAuth::isMskIam);
  }

  /**
   * One Kafka client's effective SASL settings: common properties, then that client's overlay, then
   * documented {@code SPRING_KAFKA_PROPERTIES_*} env fallbacks. Inspected separately so a non-IAM
   * producer cannot hide an IAM consumer (or the reverse).
   */
  private Map<String, Object> effectiveKafkaClientProperties(
      @Nullable Map<String, String> common, @Nullable Map<String, String> overlay) {
    Map<String, Object> props = new HashMap<>();
    putStringProperties(props, common);
    putStringProperties(props, overlay);
    if (!hasText(stringValue(props.get("sasl.mechanism")))) {
      putIfHasText(
          props, "sasl.mechanism", envOrProperty("SPRING_KAFKA_PROPERTIES_SASL_MECHANISM"));
    }
    if (!hasText(stringValue(props.get("sasl.jaas.config")))) {
      putIfHasText(
          props, "sasl.jaas.config", envOrProperty("SPRING_KAFKA_PROPERTIES_SASL_JAAS_CONFIG"));
    }
    return props;
  }

  private static void putStringProperties(
      Map<String, Object> dest, @Nullable Map<String, String> source) {
    if (source == null || source.isEmpty()) {
      return;
    }
    dest.putAll(source);
  }

  private static void putIfHasText(Map<String, Object> dest, String key, @Nullable String value) {
    if (hasText(value)) {
      dest.put(key, value);
    }
  }

  @Nullable
  private static String stringValue(@Nullable Object value) {
    return value == null ? null : value.toString();
  }

  private static boolean hasAwsEndpoint() {
    String endpointUrl = envOrProperty("AWS_ENDPOINT_URL");
    return endpointUrl != null && !endpointUrl.isEmpty();
  }

  private static boolean hasAwsRegion() {
    String awsRegion = envOrProperty("AWS_REGION");
    if (awsRegion != null && !awsRegion.trim().isEmpty()) {
      return true;
    }
    String awsRegionProp = System.getProperty("aws.region");
    return awsRegionProp != null && !awsRegionProp.trim().isEmpty();
  }

  private static boolean hasText(@Nullable String value) {
    return value != null && !value.trim().isEmpty();
  }

  static boolean isExpectedNonAwsFailure(@Nonnull Throwable error) {
    Throwable current = error;
    while (current != null) {
      if (current instanceof SdkClientException) {
        String msg = current.getMessage();
        if (msg != null
            && (msg.contains("Unable to load region")
                || msg.contains("EC2 metadata service")
                || msg.contains("Unable to load credentials"))) {
          return true;
        }
      }
      current = current.getCause();
    }
    return false;
  }

  static boolean isInvalidEndpointConfiguration(@Nonnull Throwable error) {
    Throwable current = error;
    while (current != null) {
      if (current instanceof IllegalArgumentException
          || current instanceof java.net.URISyntaxException) {
        String msg = current.getMessage();
        if (msg != null
            && (msg.contains("URI")
                || msg.contains("uri")
                || msg.contains("Illegal character")
                || msg.contains("endpoint"))) {
          return true;
        }
      }
      current = current.getCause();
    }
    return false;
  }

  @Nullable
  private static String envOrProperty(@Nonnull String name) {
    String value = System.getenv(name);
    if (value == null || value.isEmpty()) {
      value = System.getProperty(name);
    }
    return value;
  }

  private static void closeQuietly(@Nullable SdkAutoCloseable closeable) {
    if (closeable == null) {
      return;
    }
    try {
      closeable.close();
    } catch (Exception e) {
      log.warn("Failed to close AWS client during shutdown", e);
    }
  }
}
