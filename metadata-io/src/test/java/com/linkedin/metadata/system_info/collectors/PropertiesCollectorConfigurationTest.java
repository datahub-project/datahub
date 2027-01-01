package com.linkedin.metadata.system_info.collectors;

import static org.testng.Assert.*;

import com.linkedin.metadata.spring.YamlPropertySourceFactory;
import com.linkedin.metadata.system_info.PropertyInfo;
import com.linkedin.metadata.system_info.SystemPropertiesInfo;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.PropertySource;
import org.springframework.core.env.Environment;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.Test;

/**
 * Integration test that validates all configuration properties are explicitly classified as either
 * sensitive (should be redacted) or non-sensitive (should not be redacted).
 *
 * <p>This test prevents sensitive data leaks by requiring conscious classification of every
 * configuration property. If a new property is added, this test will fail until the property is
 * explicitly added to either SENSITIVE_PROPERTIES or NON_SENSITIVE_PROPERTIES.
 */
@Slf4j
@SpringBootTest(classes = {PropertiesCollectorConfigurationTest.TestConfiguration.class})
public class PropertiesCollectorConfigurationTest extends AbstractTestNGSpringContextTests {

  @Autowired private PropertiesCollector propertiesCollector;

  @Configuration
  @PropertySource(value = "classpath:/application.yaml", factory = YamlPropertySourceFactory.class)
  static class TestConfiguration {

    @Bean
    public PropertiesCollector propertiesCollector(Environment environment) {
      return new PropertiesCollector(environment);
    }
  }

  /**
   * Property keys that contain sensitive data and MUST be redacted. If you add a new sensitive
   * configuration property, add its key here.
   */
  private static final Set<String> SENSITIVE_PROPERTIES =
      Set.of(
          "password",
          "trustStorePassword",
          "keyPassword",
          "encryptionKey",
          "signingKey",
          "systemClientSecret",
          "datahub.gms.truststore.password",
          "datahub.gms.keystore.password",
          "datahub.gms.keystore.keyPassword",
          "datasourcePassword",
          "keyStorePassword",
          "salt",
          // Database passwords
          "ebean.password",
          "cassandra.datasourcePassword",
          "neo4j.password",
          // Services encryption
          "secretService.encryptionKey",
          // Embedding provider API keys
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.openai.apiKey",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.cohere.apiKey",
          // Environment variables that may contain sensitive paths/credentials
          "GIT_ASKPASS", // Can contain path to credential helper
          "PWD", // Current directory may contain sensitive info
          // CDC db password
          "mclProcessing.cdcSource.debeziumConfig.config.database.password",
          // Postgres PgQueue/PgCron credentials
          "postgres.pgQueue.pool.password",
          "postgres.pgCron.admin.password",
          "postgres.pgCron.iam.awsSecretAccessKey",
          "postgres.pgCron.iam.awsSessionToken",
          // Auth token for fetching the per-connector CLI version matrix from a private host
          // (e.g. "token ghp_xxx" for a private GitHub repo, "Bearer ey..." for OIDC). Property
          // name intentionally ends with "Token" so PropertiesCollector's keyword-based redaction
          // catches it without needing a new keyword in SENSITIVE_PATTERNS.
          "ingestion.cliVersionMatrix.authToken");

  /**
   * Template patterns for sensitive properties that contain dynamic parts. Use [*] for numeric
   * indices and * for single property segments.
   */
  private static final Set<String> SENSITIVE_PROPERTY_TEMPLATES =
      Set.of(
          // Authentication and token service with dynamic indices
          "authentication.systemClientSecret",
          "authentication.tokenService.signingKey",
          "authentication.tokenService.salt",
          "authentication.authenticators[*].configs.signingKey",
          "authentication.authenticators[*].configs.salt",
          // Per-cluster search credentials and TLS secrets
          "elasticsearch.clusters.*.password",
          "elasticsearch.clusters.*.sslContext.keyPassword",
          "elasticsearch.clusters.*.sslContext.trustStorePassword",
          "elasticsearch.clusters.*.sslContext.keyStorePassword",
          "elasticsearch.clusters.*.proxy.password",
          // Source credentials a remote-reindex copy hands to the target cluster
          "elasticsearch.clusterMigration.*.copy.remote.password");

  /**
   * Template patterns for non-sensitive configuration properties that contain dynamic parts. Use
   * [*] for numeric indices and * for single property segments. Note: Environment variables are
   * handled separately and don't need templates here.
   */
  private static final Set<String> NON_SENSITIVE_PROPERTY_TEMPLATES =
      Set.of(
          // Authentication configuration (not credentials) with dynamic indices
          "authentication.authenticators[*].type",
          "authentication.authenticators[*].configs.enabled",
          "authentication.authenticators[*].configs.guestUser",
          // Spring autoconfigure exclusions with dynamic indices
          "spring.autoconfigure.exclude[*]",
          // Cache configuration with dynamic entity/aspect combinations
          "cache.client.entityClient.entityAspectTTLSeconds.*.*",
          // External vector stores by operator-chosen name: limits and capabilities, not
          // credentials. A store field that carries a secret needs its own sensitive entry.
          "elasticsearch.entityIndex.semanticSearch.stores.*.capabilities[*]",
          "elasticsearch.entityIndex.semanticSearch.stores.*.timeoutMillis",
          "elasticsearch.entityIndex.semanticSearch.stores.*.maxK",
          "elasticsearch.entityIndex.semanticSearch.stores.*.resultTtlMillis",
          // Gradle test worker properties (Java system properties)
          "org.gradle.test.worker*",
          // System update properties
          "systemUpdate.*.enabled",
          "systemUpdate.*.batchSize",
          "systemUpdate.*.limit",
          "systemUpdate.*.delayMs",
          // K8 scale-down and Kubernetes config (label selectors, KEDA, rollout, env JSON - not
          // secrets)
          "systemUpdate.kubernetesScaleDown.*",

          // Consistency checks configuration
          "consistencyChecks.checks.*.*",
          "consistencyChecks.gracePeriodSeconds",

          // Entity consistency per-check upgrade config
          "systemUpdate.entityConsistency.checks.*.*",
          // Indexed list binding when systemMetadataFilterConfig.entityTypes (or sibling lists)
          // have non-empty defaults; bare keys alone do not match entityTypes[0] etc.
          "systemUpdate.entityConsistency.entityTypes[*]",
          "systemUpdate.entityConsistency.checkIds[*]",
          "systemUpdate.entityConsistency.systemMetadataFilterConfig.aspectFilters[*]",
          "systemUpdate.entityConsistency.systemMetadataFilterConfig.entityTypes[*]",

          // Kafka topic Configs
          "kafka.topics.*.name",
          "kafka.topics.*.displayName",
          "kafka.topics.*.partitions",
          "kafka.topics.*.enabled",
          "kafka.topics.*.pollEnabled",
          "kafka.topics.*.replicationFactor",
          "kafka.topics.*.configProperties.max.message.bytes",
          "kafka.topics.*.configProperties.retention.ms",
          "kafka.topicDefaults.configProperties.max.message.bytes",
          "kafka.topicDefaults.configProperties.retention.ms",
          "kafka.topicDefaults.partitions",
          "kafka.topicDefaults.replicationFactor",
          "kafka.setup.preCreateTopics",
          "kafka.setup.autoIncreasePartitions",
          "kafka.setup.useConfluentSchemaRegistry",
          "kafka.setup.reconcileExistingTopicConfigs",
          // IAM authentication flags
          "*.postgresUseIamAuth",
          "*.opensearchUseAwsIamAuth",
          // Bulk rules
          "featureFlags.*",
          "*.*nabled",
          "*.*.*nabled",
          "*.*.*.*nabled",
          "*.*.*.*.*nabled",
          "*.consumerGroupSuffix",
          "*.*.consumerGroupSuffix",
          "*.*.*.consumerGroupSuffix",
          "authentication.authenticators[*].configs.trustedIssuers",
          "authentication.authenticators[*].configs.allowedAudiences",
          "authentication.authenticators[*].configs.jwksUri",
          "authentication.authenticators[*].configs.userIdClaim",
          "authentication.authenticators[*].configs.algorithm",
          "authentication.authenticators[*].configs.discoveryUri",
          // Per-cluster connection, sizing, shim and TLS settings (secrets are classified as
          // sensitive templates above)
          "elasticsearch.clusters.*.uri",
          "elasticsearch.clusters.*.username",
          "elasticsearch.clusters.*.opensearchUseAwsIamAuth",
          "elasticsearch.clusters.*.region",
          "elasticsearch.clusters.*.dataNodeCount",
          "elasticsearch.clusters.*.threadCount",
          "elasticsearch.clusters.*.index.*",
          "elasticsearch.clusters.*.shim.*",
          "elasticsearch.clusters.*.sslContext.protocol",
          "elasticsearch.clusters.*.sslContext.secureRandomImplementation",
          "elasticsearch.clusters.*.sslContext.trustStoreFile",
          "elasticsearch.clusters.*.sslContext.trustStoreType",
          "elasticsearch.clusters.*.sslContext.keyStoreFile",
          "elasticsearch.clusters.*.sslContext.keyStoreType",
          "elasticsearch.clusters.*.proxy.host",
          "elasticsearch.clusters.*.proxy.port",
          "elasticsearch.clusters.*.proxy.scheme",
          "elasticsearch.clusters.*.proxy.username",
          "elasticsearch.clusters.*.proxy.useSystemProxyProperties",
          // Search V3 template URN slots vary by intent, surface, and search engine.
          "elasticsearch.search.v3.templates.defaults.*.*",
          "elasticsearch.search.v3.templates.surfaces.*.*.*",
          // Per-family non-entity index migration (graph, timeseries, systemMetadata, usage)
          "elasticsearch.clusterMigration.processRole",
          "elasticsearch.clusterMigration.liveWriterWaitMinutes",
          "elasticsearch.clusterMigration.*.targetCluster",
          "elasticsearch.clusterMigration.*.copy.*",
          "elasticsearch.clusterMigration.*.copy.remote.host",
          "elasticsearch.clusterMigration.*.copy.remote.username",
          "elasticsearch.clusterMigration.*.copy.remote.external",
          "elasticsearch.clusterMigration.*.copy.remote.socketTimeout",
          "elasticsearch.clusterMigration.*.copy.remote.connectTimeout",
          // Postgres PgQueue configuration (non-credential settings)
          "postgres.pgQueue.topicDefaults.*",
          "postgres.pgQueue.topics.*.*",
          "postgres.pgQueue.maintenance.*",
          "postgres.pgQueue.retention.*",
          "postgres.pgQueue.producer.*",
          "datahub.gms.rateLimits.capacity.rules[*].*",
          "datahub.gms.rateLimits.endpoint.rules[*].*",
          "datahub.gms.rateLimits.scoped.heavyResolvers.*.*");

  /**
   * Property keys that should NOT be redacted. Add new non-sensitive properties here when they are
   * added to configuration.
   *
   * <p>Note: This includes properties that may contain sensitive keywords but are actually
   * configuration settings, not secrets.
   */
  private static final Set<String> NON_SENSITIVE_PROPERTIES =
      Set.of(
          // Authentication and authorization configuration (not credentials)
          "authentication",
          "authentication.systemClientId",
          "authenticators",
          "logAuthenticatorExceptions",
          "authorization",
          "authorization.defaultAuthorizer.cachePolicyFetchSize",
          "authorization.defaultAuthorizer.cacheRefreshIntervalSecs",
          "authorization.restApiAuthorization",
          "authorization.registryApi.authenticatedReadEnabled",
          "authorization.view.recommendations.peerGroupEnabled",
          "defaultAuthorizer",
          "restApiAuthorization",
          "authentication.enabled",
          "authentication.enforceExistenceEnabled",
          "authentication.excludedPaths",
          "authentication.logAuthenticatorExceptions",
          "authentication.passwordResetTokenExpirationMs",
          "authentication.inviteTokens.ttlMs",
          "authentication.inviteTokens.legacyGracePeriodMs",
          "authentication.sessionTokenDurationMs",
          "authentication.verboseAuthFailureLogging",
          "authentication.unavailableRetryAfterSeconds",
          "authentication.unavailableRetryAfterJitterPercent",
          "authentication.accessTokens.allowNoExpiry",
          "authentication.accessTokens.allowedDurations",
          "authentication.tokenService.issuer",
          "authentication.tokenService.signingAlgorithm",
          "authorization.defaultAuthorizer.enabled",
          "authorization.view.enabled",
          "authorization.view.queryEntities.enabled",
          "authorization.view.queryEntities.requireAllSubjects",
          "authorization.view.unrestrictedEntityTypes.value",
          "authorization.view.unrestrictedEntityTypes.add",
          "authorization.view.unrestrictedEntityTypes.remove",
          // Service and component names
          "secretService",
          "secretService.v1AlgorithmEnabled",
          "secretService.callerGuardMode",
          "kubernetes.serviceHost",
          "kubernetes.operationsApiEnabled",
          "tokenService",
          // Configuration keys and settings (not secret keys)
          "key",
          "corpUserKey",
          "structuredPropertyKey",
          "keyStoreType",
          "keyStoreFile",
          "keyspace",
          "cassandra.keyspace",
          "maxObjectKeys",
          "elasticsearch.index.maxObjectKeys",
          "mainTokenizer",
          // Cache configuration
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.corpUserCredentials",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.corpUserKey",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.corpUserSettings",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.corpUserStatus",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.corpUserInfo",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.corpUserEditableInfo",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.globalTags",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.groupMembership",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.nativeGroupMembership",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.roleMembership",
          "cache.client.entityClient.entityAspectTTLSeconds.corpuser.status",
          "cache.client.entityClient.entityAspectTTLSeconds.structuredProperty.structuredPropertyKey",
          "cache.client.entityClient.entityAspectTTLSeconds.structuredProperty.propertyDefinition",
          "cache.client.entityClient.entityAspectTTLSeconds.structuredProperty.status",
          "cache.client.entityClient.entityAspectTTLSeconds.dataset.usageFeatures",
          "cache.client.entityClient.entityAspectTTLSeconds.dataset.storageFeatures",
          "cache.client.entityClient.entityAspectTTLSeconds.dashboard.dashboardUsageStatistics",
          "cache.client.entityClient.entityAspectTTLSeconds.chart.usageFeatures",
          "cache.client.entityClient.entityAspectTTLSeconds.telemetry.telemetryClientId",
          "cache.client.entityClient.defaultTTLSeconds",
          "cache.client.entityClient.enabled",
          "cache.client.entityClient.maxBytes",
          "cache.client.entityClient.statsEnabled",
          "cache.client.entityClient.statsIntervalSeconds",
          "cache.client.usageClient.defaultTTLSeconds",
          "cache.client.usageClient.enabled",
          "cache.client.usageClient.maxBytes",
          "cache.client.usageClient.statsEnabled",
          "cache.client.usageClient.statsIntervalSeconds",
          "cache.homepage.entityCounts.ttlSeconds",
          "cache.entityCounts.keyAspect.enabled",
          "cache.entityCounts.keyAspect.maxEntityTypes",
          "cache.entityCounts.keyAspect.ttlSeconds",
          "cache.entityCounts.keyAspect.singleFlight.pollIntervalMillis",
          "cache.entityCounts.keyAspect.singleFlight.staleBuildingMillis",
          "cache.entityCounts.keyAspect.singleFlight.waiterMaxMillis",
          "cache.primary.maxSize",
          "cache.primary.ttlSeconds",
          "cache.search.lineage.lightningThreshold",
          "cache.search.lineage.partialTtlSeconds",
          "cache.search.lineage.ttlSeconds",
          // Authentication mode flags (not credentials)
          "opensearchUseAwsIamAuth",
          "postgresUseIamAuth",
          // Time durations and settings
          "sessionTokenDurationMs",
          // Kafka serializer/deserializer class names
          "kafka.serde.event.key.serializer",
          "kafka.serde.event.key.deserializer",
          "kafka.serde.event.key.delegateDeserializer",
          "kafka.serde.usageEvent.key.serializer",
          "kafka.serde.usageEvent.key.deserializer",
          "kafka.serde.event.value.serializer",
          "kafka.serde.event.value.deserializer",
          "kafka.serde.event.value.delegateDeserializer",
          "kafka.serde.usageEvent.value.serializer",
          "kafka.serde.usageEvent.value.deserializer",
          "kafka.bootstrapServers",
          "kafka.consumer.bootstrapServers",
          "kafka.consumer.securityProtocol",
          "kafka.consumer.schemaRegistryUrl",
          "kafka.consumer.healthCheckEnabled",
          "kafka.consumer.maxPartitionFetchBytes",
          "kafka.consumer.mcl.aspectsToDrop",
          "kafka.consumer.mcl.autoOffsetReset",
          "kafka.consumer.mcl.fineGrainedLoggingEnabled",
          "kafka.consumer.mcp.autoOffsetReset",
          "kafka.consumer.metrics.maxExpectedValue",
          "kafka.consumer.metrics.slo",
          "kafka.consumer.pe.autoOffsetReset",
          "kafka.consumer.stopOnDeserializationError",
          "kafka.consumer.authExceptionRetryIntervalSeconds",
          "kafka.consumer.maxAuthExceptionRetries",
          "kafka.consumerPool.initialSize",
          "kafka.consumerPool.maxSize",
          "kafka.consumerPool.validationTimeoutSeconds",
          "kafka.consumerPool.validationCacheIntervalMinutes",
          "kafka.listener.concurrency",
          "kafka.producer.backoffTimeout",
          "kafka.producer.bootstrapServers",
          "kafka.producer.securityProtocol",
          "kafka.producer.schemaRegistryUrl",
          "kafka.producer.compressionType",
          "kafka.producer.deliveryTimeout",
          "kafka.producer.initializationRetryBackoffMs",
          "kafka.producer.initializationRetryCount",
          "kafka.producer.initializationRetryMaxBackoffMs",
          "kafka.producer.initializationRetryMaxTotalWaitMs",
          "kafka.producer.maxRequestSize",
          "kafka.producer.requestTimeout",
          "kafka.producer.retryCount",
          "kafka.schemaRegistry.awsGlue.region",
          "kafka.schemaRegistry.awsGlue.registryName",
          "kafka.schemaRegistry.type",
          "kafka.schemaRegistry.url",
          "kafka.schema.registry.security.protocol",
          "kafka.topics.dataHubUsage",
          "spring.kafka.security.protocol",
          // Entity/field names that happen to contain sensitive keywords
          "corpUserCredentials",
          // Environment variables (paths and non-sensitive settings)
          "auth",
          "SSH_AUTH_SOCK",
          "VSCODE_GIT_ASKPASS_MAIN",
          "VSCODE_GIT_ASKPASS_NODE",
          "VSCODE_GIT_ASKPASS_EXTRA_ARGS",
          "VSCODE_GIT_IPC_HANDLE",
          "VSCODE_INJECTION",
          "VSCODE_PROFILE_INITIALIZED",
          "VSCODE_DEBUGPY_ADAPTER_ENDPOINTS",
          "APPLICATION_NAME",
          "BUNDLED_DEBUGPY_PATH",
          "COLORTERM",
          "COMMAND_MODE",
          "COMPOSER_NO_INTERACTION",
          "CONSOLE_LOG_CHARSET",
          "CURSOR_AGENT",
          "CURSOR_TRACE_ID",
          "DISABLE_AUTO_UPDATE",
          "FILE_LOG_CHARSET",
          "FNM_ARCH",
          "FNM_COREPACK_ENABLED",
          "FNM_DIR",
          "FNM_LOGLEVEL",
          "FNM_MULTISHELL_PATH",
          "FNM_NODE_DIST_MIRROR",
          "FNM_RESOLVE_ENGINES",
          "FNM_VERSION_FILE_STRATEGY",
          "HOMEBREW_CELLAR",
          "HOMEBREW_PREFIX",
          "HOMEBREW_REPOSITORY",
          "HOME",
          "INFOPATH",
          "JAVA_HOME",
          "LANG",
          "LOGGED_APPLICATION_NAME",
          "LOGNAME",
          "MallocNanoZone",
          "ORIGINAL_XDG_CURRENT_DESKTOP",
          "PAGER",
          "PATH",
          "PID",
          "PIP_NO_INPUT",
          "PYDEVD_DISABLE_FILE_VALIDATION",
          "PYENV_SHELL",
          "SHELL",
          "SHLVL",
          "STRICT_URN_VALIDATION_ENABLED",
          "TERM",
          "TERM_PROGRAM",
          "TERM_PROGRAM_VERSION",
          "TMPDIR",
          "USER",
          "USER_ZDOTDIR",
          "XPC_FLAGS",
          "XPC_SERVICE_NAME",
          "ZDOTDIR",
          "__CFBundleIdentifier",
          "__CF_USER_TEXT_ENCODING",
          "ftp.nonProxyHosts",
          "http.nonProxyHosts",
          "npm_config_yes",
          "socksNonProxyHosts",
          "ELASTIC_VERSION",
          // Java system properties
          "apple.awt.application.name",
          "file.encoding",
          "file.separator",
          "stderr.encoding",
          "stdin.encoding",
          "stdout.encoding",
          "java.awt.headless",
          "java.class.path",
          "java.class.version",
          "java.home",
          "java.io.tmpdir",
          "java.library.path",
          "java.runtime.name",
          "java.runtime.version",
          "java.specification.maintenance.version",
          "java.specification.name",
          "java.specification.vendor",
          "java.specification.version",
          "java.vendor",
          "java.vendor.url",
          "java.vendor.url.bug",
          "java.vendor.version",
          "java.version",
          "java.version.date",
          "java.vm.compressedOopsMode",
          "java.vm.info",
          "java.vm.name",
          "java.vm.specification.name",
          "java.vm.specification.vendor",
          "java.vm.specification.version",
          "java.vm.vendor",
          "java.vm.version",
          "jdk.debug",
          "line.separator",
          "native.encoding",
          "os.arch",
          "os.name",
          "os.version",
          "path.separator",
          "sun.arch.data.model",
          "sun.boot.library.path",
          "sun.cpu.endian",
          "sun.io.unicode.encoding",
          "sun.java.command",
          "sun.java.launcher",
          "sun.jnu.encoding",
          "sun.management.compiler",
          // JNA (Java Native Access) properties
          "jna.loaded",
          "jna.platform.library.path",
          "jnidispatch.path",
          // Java CRaC (Coordinated Restore at Checkpoint) properties
          "sun.java.crac_command",
          "user.country",
          "user.dir",
          "user.home",
          "user.language",
          "user.name",
          "user.timezone",
          "user.variant",
          // Spring and application configuration
          "baseUrl",
          "bootstrap.policies.file",
          "bootstrap.servlets.waitTimeout",
          "configEntityRegistry.path",
          "configEntityRegistry.resource",
          "configEntityRegistry.useOptimizedLoading",
          "spring.application.name",
          "spring.application.pid",
          "spring.error.include-exception",
          "spring.error.include-message",
          "spring.error.include-stacktrace",
          "spring.error.whitelabel.enabled",
          "spring.jmx.enabled",
          "spring.mvc.servlet.path",
          "spring.mvc.throw-exception-if-no-handler-found",
          "spring.lifecycle.timeout-per-shutdown-phase",
          "spring.web.resources.add-mappings",
          "server.server-header",
          "server.shutdown",
          // DataHub configuration
          "datahub.gms.async.request-timeout-ms",
          "datahub.gms.host",
          "datahub.gms.port",
          "datahub.gms.sslContext.protocol",
          "datahub.gms.truststore.path",
          "datahub.gms.truststore.type",
          "datahub.gms.keystore.path",
          "datahub.gms.keystore.type",
          "datahub.gms.uri",
          "datahub.gms.useSSL",
          "datahub.metrics.hookLatency.maxExpectedValue",
          "datahub.metrics.hookLatency.percentiles",
          "datahub.metrics.hookLatency.slo",
          "datahub.metrics.entityCounts.enabled",
          "datahub.metrics.entityCounts.updateIntervalSeconds",
          "datahub.metrics.entityCounts.initialDelaySeconds",
          "datahub.metrics.entityCounts.skipCache",
          "datahub.plugin.auth.path",
          "datahub.plugin.entityRegistry.loadDelaySeconds",
          "datahub.plugin.entityRegistry.ignoreFailureWhenLoadingRegistry",
          "datahub.plugin.entityRegistry.path",
          "datahub.plugin.pluginSecurityMode",
          "datahub.plugin.retention.path",
          "datahub.serverEnv",
          "datahub.serverType",
          "datahub.objectStorage.uri",
          "datahub.objectStorage.bucket",
          "datahub.objectStorage.path",
          "datahub.objectStorage.provider",
          "datahub.objectStorage.roleArn",
          "datahub.objectStorage.presignedUploadUrlExpirationSeconds",
          "datahub.objectStorage.presignedDownloadUrlExpirationSeconds",
          "datahub.objectStorage.assetPathPrefix",
          "datahub.objectStorage.multipartThresholdBytes",
          "datahub.objectStorage.multipartPartSizeBytes",
          "datahub.readOnly",
          "datahub.usage.aggregation.enabled",
          "datahub.usage.aggregation.micrometerExport.enabled",
          "datahub.usage.aggregation.flush.maxWindowSeconds",
          "datahub.usage.aggregation.flush.maxCardinality",
          "datahub.usage.aggregation.flush.scheduledIntervalSeconds",
          "datahub.usage.aggregation.flush.retryAttempts",
          "datahub.usage.aggregation.flush.retryInitialBackoffMillis",
          "datahub.usage.aggregation.flush.alignmentPeriodSeconds",
          "datahub.usage.aggregation.flush.includeAgentNameDimension",
          // Post-commit retention buffer (coalesce + drain)
          "datahub.retention.buffer.mapName",
          "datahub.retention.buffer.lockMapName",
          "datahub.retention.buffer.maxPendingEntries",
          "datahub.retention.buffer.drainBatchSize",
          "datahub.retention.buffer.drainIntervalMs",
          "datahub.retention.buffer.drainLockLeaseMs",
          // Messaging transport
          "datahub.messaging.transport",
          // Feature flags
          "featureFlags.graphQLAspectOptimizationEnabled",
          "featureFlags.alwaysEmitChangeLog",
          "featureFlags.alternateMCPValidation",
          "featureFlags.assetSummaryPageV1",
          "featureFlags.datasetSummaryPageV1",
          "featureFlags.businessAttributeEntityEnabled",
          "featureFlags.cdcModeChangeLog",
          "featureFlags.createMcpServersEnabled",
          "featureFlags.postCommitRetentionEnabled",
          "featureFlags.retentionBufferEnabled",
          "featureFlags.dataContractsEnabled",
          "featureFlags.documentationFileUploadV1",
          "featureFlags.editableDatasetNameEnabled",
          "featureFlags.multipleDataProductsPerAsset",
          "featureFlags.entityVersioning",
          "featureFlags.entitySnapshotting",
          "entityVersioning.snapshotPolicy.pluginPath",
          "entityVersioning.snapshot.maxColumns",
          "entityVersioning.snapshot.maxAspects",
          "entityVersioning.snapshot.maxConcurrentAspectWrites",
          "entityVersioning.snapshot.writeQueueTimeoutSeconds",
          "featureFlags.erModelRelationshipFeatureEnabled",
          "featureFlags.fineGrainedLineageNotAllowedForPlatforms",
          "featureFlags.graphServiceDiffModeEnabled",
          "featureFlags.hideDbtSourceInLineage",
          "featureFlags.lineageSearchCacheEnabled",
          "featureFlags.logicalModelsEnabled",
          "featureFlags.metricsEnabled",
          "featureFlags.nestedDomainsEnabled",
          "featureFlags.platformBrowseV2",
          "elasticsearch.search.pointInTimeCreationEnabled",
          "featureFlags.preProcessHooks.reprocessEnabled",
          "featureFlags.preProcessHooks.uiEnabled",
          "featureFlags.readOnlyModeEnabled",
          "featureFlags.schemaFieldCLLEnabled",
          "featureFlags.schemaFieldEntityFetchEnabled",
          "featureFlags.schemaFieldLineageIgnoreStatus",
          "featureFlags.searchServiceDiffModeEnabled",
          "featureFlags.showAccessManagement",
          "featureFlags.showAcrylInfo",
          "featureFlags.showApplicationsFeatureToggle",
          "featureFlags.showAutoCompleteResults",
          "featureFlags.showBrowseV2",
          "featureFlags.showHasSiblingsFilter",
          "featureFlags.showHomePageRedesign",
          "featureFlags.showHomepageUserRole",
          "featureFlags.showIngestionSourceLastRunControls",
          "featureFlags.showIntroducePage",
          "featureFlags.showLineageExpandMore",
          "featureFlags.showManageStructuredProperties",
          "featureFlags.showManageTags",
          "featureFlags.showNavBarRedesign",
          "featureFlags.showProductUpdates",
          "featureFlags.showGithubStarPrompt",
          "featureFlags.productUpdatesJsonUrl",
          "featureFlags.productUpdatesJsonFallbackResource",
          "featureFlags.showStatsTabRedesign",
          "featureFlags.showSearchBarAutocompleteRedesign",
          "featureFlags.showSearchFiltersV2",
          "featureFlags.showSeparateSiblings",
          "featureFlags.showSimplifiedHomepageByDefault",
          "featureFlags.showTestsInHealthIcon",
          "featureFlags.mcpServerEnabled",
          "featureFlags.i18nEnabled",
          "featureFlags.timeseriesAspectBatchLoadEnabled",
          "featureFlags.timeseriesAspectAggBatchLoadEnabled",
          "featureFlags.entityHealthBatchLoadEnabled",
          "featureFlags.datasetStatsSummaryBatchLoadEnabled",
          "featureFlags.lineageCountOnlyEnabled",
          "featureFlags.themeDarkModeEnabled",
          "featureFlags.themeV2Default",
          "featureFlags.themeV2Enabled",
          "featureFlags.themeV2Toggleable",
          // Database configuration (non-sensitive settings)
          "cassandra.datacenter",
          "cassandra.datasourceUsername",
          "cassandra.hosts",
          "cassandra.port",
          "cassandra.readPool.datacenter",
          "cassandra.readPool.enabled",
          "cassandra.readPool.hosts",
          "cassandra.readPool.maxConnections",
          "cassandra.readPool.minConnections",
          "cassandra.readPool.port",
          "cassandra.useSsl",
          "ebean.autoCommit",
          "ebean.autoCreateDdl",
          "ebean.batchGetMethod",
          "ebean.queryKeysCountForBatch",
          "ebean.entityWriteAdvisoryLockEnabled",
          "ebean.entityWriteLockBackend",
          "ebean.entityWriteLockAcquireTimeoutSeconds",
          "ebean.entityWriteLockLeaseSeconds",
          "ebean.optimisticLockingEnabled",
          "ebean.scopedRetryEnabled",
          "ebean.optimisticWriteBatchEnabled",
          "ebean.optimisticWriteBatchMinSize",
          "ebean.cloudProvider",
          "ebean.connectTimeoutSeconds",
          "ebean.socketTimeoutSeconds",
          "ebean.driver",
          "ebean.leakTimeMinutes",
          "ebean.maxAgeMinutes",
          "ebean.maxConnections",
          "ebean.maxInactiveTimeSeconds",
          "ebean.minConnections",
          "ebean.readPool.enabled",
          "ebean.readPool.leakTimeMinutes",
          "ebean.readPool.maxAgeMinutes",
          "ebean.readPool.maxConnections",
          "ebean.readPool.maxInactiveTimeSeconds",
          "ebean.readPool.minConnections",
          "ebean.readPool.url",
          "ebean.readPool.waitTimeoutMillis",
          "ebean.transactionRetry.backoffSqlStates",
          "ebean.transactionRetry.backoffVendorCodes",
          "ebean.transactionRetry.initialBackoffMs",
          "ebean.transactionRetry.maxBackoffMs",
          "ebean.transactionRetry.retryAfterSeconds",
          "ebean.url",
          "ebean.useIamAuth",
          "ebean.username",
          "ebean.waitTimeoutMillis",
          "neo4j.connectionLivenessCheckTimeout",
          "neo4j.database",
          "neo4j.maxConnectionAcquisitionTimeout",
          "neo4j.maxConnectionLifetimeInSeconds",
          "neo4j.maxConnectionPoolSize",
          "neo4j.maxTransactionRetryTime",
          "neo4j.uri",
          "neo4j.username",
          // Elasticsearch configuration
          "elasticsearch.buildIndices.allowDocCountMismatch",
          "elasticsearch.buildIndices.cloneIndices",
          "elasticsearch.buildIndices.reindexBatchSize",
          "elasticsearch.buildIndices.reindexBatchTargetBytes",
          "elasticsearch.buildIndices.reindexBatchMinSize",
          "elasticsearch.buildIndices.reindexBatchAssumedChunks",
          "elasticsearch.buildIndices.reindexMaxSlices",
          "elasticsearch.buildIndices.reindexNoProgressRetryMinutes",
          "elasticsearch.buildIndices.waitForUnresolvedReindexTask",
          "elasticsearch.buildIndices.reconcileInPlaceMappingUpdates",
          "elasticsearch.buildIndices.clusterHealthCheckIntervalSeconds",
          "elasticsearch.buildIndices.clusterHeapThresholdPercent",
          "elasticsearch.buildIndices.enableIndexThrottling",
          "elasticsearch.buildIndices.enableParallelReindex",
          "elasticsearch.buildIndices.maxConcurrentFinalizations",
          "elasticsearch.buildIndices.maxConcurrentLargeReindex",
          "elasticsearch.buildIndices.maxConcurrentNormalReindex",
          "elasticsearch.buildIndices.maxConcurrentReindex",
          "elasticsearch.buildIndices.maxConcurrentSettingsUpdates",
          "elasticsearch.buildIndices.maxReindexHours",
          "elasticsearch.buildIndices.normalIndexCostThreshold",
          "elasticsearch.buildIndices.reindexOptimizationEnabled",
          "elasticsearch.buildIndices.replicaSyncTimeoutMinutes",
          "elasticsearch.buildIndices.retentionUnit",
          "elasticsearch.buildIndices.retentionValue",
          "elasticsearch.buildIndices.taskCheckIntervalSeconds",
          "elasticsearch.buildIndices.slowOperationTimeoutSeconds",
          "elasticsearch.buildIndices.taskPollIntervalSeconds",
          "elasticsearch.buildIndices.catchUpSqlPageSize",
          "elasticsearch.buildIndices.catchUpFlushInterval",
          "elasticsearch.buildIndices.catchUpFlushBytesThreshold",
          "elasticsearch.buildIndices.countRetryMaxAttempts",
          "elasticsearch.buildIndices.countRetryWaitSeconds",
          "elasticsearch.buildIndices.createIndexRetryEnabled",
          "elasticsearch.buildIndices.rollbackDualWriteEnabled",
          "elasticsearch.buildIndices.maxBackfillHours",
          "elasticsearch.buildIndices.backfillBatchSize",
          "elasticsearch.bulkDelete.batchSize",
          "elasticsearch.bulkDelete.numRetries",
          "elasticsearch.bulkDelete.pollInterval",
          "elasticsearch.bulkDelete.pollIntervalUnit",
          "elasticsearch.bulkDelete.slices",
          "elasticsearch.bulkDelete.timeout",
          "elasticsearch.bulkDelete.timeoutUnit",
          "elasticsearch.bulkProcessor.async",
          "elasticsearch.bulkProcessor.enableBatchDelete",
          "elasticsearch.bulkProcessor.flushPeriod",
          "elasticsearch.bulkProcessor.numRetries",
          "elasticsearch.bulkProcessor.refreshPolicy",
          "elasticsearch.bulkProcessor.requestsLimit",
          "elasticsearch.bulkProcessor.sizeLimit",
          "elasticsearch.bulkProcessor.slowByQueryOperationTimeoutSeconds",
          "elasticsearch.bulkProcessor.threadCount",
          "elasticsearch.bulkProcessor.retryInterval",
          "elasticsearch.bulkProcessor.itemRequeueEnabled",
          "elasticsearch.bulkProcessor.itemRequeueMaxAttempts",
          "elasticsearch.bulkProcessor.ackAfterTransfer",
          "elasticsearch.bulkProcessor.ackAfterTransferTimeoutSeconds",
          "elasticsearch.bulkProcessor.closeTimeoutSeconds",
          "elasticsearch.connectionRequestTimeout",
          "elasticsearch.socketTimeout",
          "elasticsearch.host",
          "elasticsearch.implementation",
          "elasticsearch.index.batchSizeOverrides",
          "elasticsearch.index.enableMappingsReindex",
          "elasticsearch.index.enableSettingsReindex",
          "elasticsearch.index.entitySettingsOverrides",
          "elasticsearch.index.maxArrayLength",
          "elasticsearch.index.maxColumns",
          "elasticsearch.index.maxReindexHours",
          "elasticsearch.index.maxValueLength",
          "elasticsearch.index.minSearchFilterLength",
          "elasticsearch.index.numRetries",
          "elasticsearch.index.prefix",
          "elasticsearch.index.refreshIntervalSeconds",
          "elasticsearch.index.refreshIntervals.aspects",
          "elasticsearch.index.refreshIntervals.entities",
          "elasticsearch.index.refreshIntervals.entitySeconds",
          "elasticsearch.index.refreshIntervals.graphSeconds",
          "elasticsearch.index.refreshIntervals.systemMetadataSeconds",
          "elasticsearch.index.refreshIntervals.timeseriesSeconds",
          "elasticsearch.index.refreshIntervals.usageSeconds",
          "elasticsearch.index.settingsOverrides",
          "elasticsearch.index.structuredPropertyMappingCacheTtlSeconds",
          "elasticsearch.index.structuredPropertyRestateEnabled",
          "elasticsearch.pathPrefix",
          "elasticsearch.port",
          "elasticsearch.readPool.connectionRequestTimeout",
          "elasticsearch.readPool.enabled",
          "elasticsearch.readPool.maxConnections",
          "elasticsearch.readPool.socketTimeout",
          "elasticsearch.readPool.threadCount",
          "elasticsearch.search.canonicalization.time.bucketSize",
          "elasticsearch.search.canonicalization.time.bucketSizeUnit",
          "elasticsearch.search.canonicalization.time.rounding",
          "elasticsearch.search.canonicalization.time.timezone",
          "elasticsearch.search.custom.autoCompleteFieldConfigDefault",
          "elasticsearch.search.custom.enabled",
          "elasticsearch.search.custom.file",
          "elasticsearch.search.custom.searchFieldConfigDefault",
          "elasticsearch.search.defaultMaxAggValues",
          "elasticsearch.search.exactMatch.caseSensitivityFactor",
          "elasticsearch.search.exactMatch.enableStructured",
          "elasticsearch.search.exactMatch.exactFactor",
          "elasticsearch.search.exactMatch.exclusive",
          "elasticsearch.search.exactMatch.prefixFactor",
          "elasticsearch.search.exactMatch.withPrefix",
          "elasticsearch.search.graph.batchSize",
          "elasticsearch.search.graph.boostViaNodes",
          "elasticsearch.search.graph.enableMultiPathSearch",
          "elasticsearch.search.graph.graphStatusEnabled",
          "elasticsearch.search.graph.impact.keepAlive",
          "elasticsearch.search.graph.impact.maxHops",
          "elasticsearch.search.graph.impact.maxRelations",
          "elasticsearch.search.graph.impact.partialResults",
          "elasticsearch.search.graph.impact.searchQueryTimeReservation",
          "elasticsearch.search.graph.impact.slices",
          "elasticsearch.search.graph.lineageMaxHops",
          "elasticsearch.search.graph.maxThreads",
          "elasticsearch.search.graph.pointInTimeCreationEnabled",
          "elasticsearch.search.graph.queryOptimization",
          "elasticsearch.search.graph.sliceFutureDrainTimeoutSeconds",
          "elasticsearch.search.graph.timeoutSeconds",
          "elasticsearch.search.maxTermBucketSize",
          "elasticsearch.search.partial.factor",
          "elasticsearch.search.partial.urnFactor",
          "elasticsearch.search.structuredProperties.cacheTtlSeconds",
          "elasticsearch.search.structuredProperties.defaultTextWeight",
          "elasticsearch.search.structuredProperties.maxProperties",
          "elasticsearch.search.structuredProperties.pageSize",
          "elasticsearch.search.structuredProperties.stemmedFactor",
          "elasticsearch.search.wordGram.fourGramFactor",
          "elasticsearch.search.wordGram.threeGramFactor",
          "elasticsearch.search.wordGram.twoGramFactor",
          "elasticsearch.threadCount",
          "elasticsearch.useSSL",
          "elasticsearch.search.validation.maxQueryLength",
          "elasticsearch.search.validation.regex",
          "elasticsearch.search.validation.maxLengthEnabled",
          "elasticsearch.search.validation.enabled",
          "elasticsearch.search.defaultEntityTypes.value",
          "elasticsearch.search.defaultEntityTypes.add",
          "elasticsearch.search.defaultEntityTypes.remove",
          "elasticsearch.search.autocompleteEntityTypes.value",
          "elasticsearch.search.autocompleteEntityTypes.add",
          "elasticsearch.search.autocompleteEntityTypes.remove",
          "elasticsearch.search.browseEntityTypes.value",
          "elasticsearch.search.browseEntityTypes.add",
          "elasticsearch.search.browseEntityTypes.remove",
          "elasticsearch.search.prioritizedSourceEntityTypes.value",
          "elasticsearch.search.prioritizedSourceEntityTypes.add",
          "elasticsearch.search.prioritizedSourceEntityTypes.remove",
          "elasticsearch.search.prioritizedDatahubEntityTypes.value",
          "elasticsearch.search.prioritizedDatahubEntityTypes.add",
          "elasticsearch.search.prioritizedDatahubEntityTypes.remove",
          "elasticsearch.search.v3.businessAttributeExpansionEnabled",
          "elasticsearch.search.v3.deferMatchedFieldSource",
          "elasticsearch.search.v3.templates.cacheMaximumSize",
          "elasticsearch.search.v3.templates.concurrency.corePoolSize",
          "elasticsearch.search.v3.templates.concurrency.keepAlive",
          "elasticsearch.search.v3.templates.concurrency.maxPoolSize",
          "elasticsearch.search.v3.templates.concurrency.queueSize",
          "elasticsearch.search.v3.templates.documentRerankTimeoutSeconds",
          "elasticsearch.search.v3.templates.enabled",
          "elasticsearch.search.v3.templates.hybridKeywordScale",
          "elasticsearch.search.v3.templates.maxLeafClauses",
          "elasticsearch.search.v3.templates.maxParentDepth",
          "elasticsearch.search.v3.templates.maxRouteHops",
          "elasticsearch.search.v3.templates.maxRoutePatternLength",
          "elasticsearch.search.v3.templates.maxRoutes",
          "elasticsearch.search.v3.templates.maxRankingSignals",
          "elasticsearch.search.v3.templates.maxRankingWindow",
          "elasticsearch.search.v3.templates.source",
          "elasticsearch.search.v3.templates.rollout.mode",
          "elasticsearch.search.v3.templates.rollout.percent",
          "elasticsearch.search.v3.templates.rollout.searchEntities",
          "elasticsearch.search.v3.templates.rollout.searchEntitiesPercent",
          "elasticsearch.search.v3.templates.rollout.scrollEntities",
          "elasticsearch.search.v3.templates.rollout.scrollEntitiesPercent",
          "elasticsearch.search.v3.templates.rollout.aggregateEntities",
          "elasticsearch.search.v3.templates.rollout.aggregateEntitiesPercent",
          "elasticsearch.search.v3.templates.rollout.semanticSearch",
          "elasticsearch.search.v3.templates.rollout.semanticSearchPercent",
          // Additional DataHub services and features
          "businessAttribute.fetchRelatedEntitiesBatchSize",
          "businessAttribute.fetchRelatedEntitiesCount",
          "businessAttribute.keepAliveTime",
          "businessAttribute.threadCount",
          "chromeExtension.enabled",
          "chromeExtension.lineageEnabled",
          "entityChangeEvents.consumerGroupSuffix",
          "entityChangeEvents.enabled",
          "entityChangeEvents.entityExclusions",
          "entityClient.java.get.batchSize",
          "entityClient.java.ingest.batchSize",
          "entityClient.numRetries",
          "entityClient.restli.get.batchConcurrency",
          "entityClient.restli.get.batchQueueSize",
          "entityClient.restli.get.batchSize",
          "entityClient.restli.get.batchThreadKeepAlive",
          "entityClient.restli.ingest.batchConcurrency",
          "entityClient.restli.ingest.batchQueueSize",
          "entityClient.restli.ingest.batchSize",
          "entityClient.restli.ingest.batchThreadKeepAlive",
          "entityClient.retryInterval",
          "hardDelete.graph-reference-cleanup-limit",
          "hardDelete.graph-reference-over-limit",
          "hardDelete.delete-dependents-enabled",
          "hardDelete.dependents-in-request-limit",
          "entityService.deleteReferenceWriteLimit",
          "entityService.impl",
          "entityService.retention.applyOnBootstrap",
          "entityService.retention.applyOnPolicyChange",
          "entityService.retention.enabled",
          "entityService.retention.overwriteNonSystemPolicies",
          "entityService.syncIngestStamping",
          "entityService.semanticNoOp.defaultRulesJson",
          "entityService.semanticNoOp.enabled",
          "entityService.semanticNoOp.rulesJson",
          "eventsApi.enabled",
          "forms.hook.consumerGroupSuffix",
          "forms.hook.enabled",
          "graphQL.concurrency.corePoolSize",
          "graphQL.concurrency.keepAlive",
          "graphQL.concurrency.maxPoolSize",
          "graphQL.concurrency.queueSize",
          "graphQL.concurrency.scaleWithProcessors",
          "graphQL.concurrency.separateThreadPool",
          "graphQL.concurrency.stackSize",
          "graphQL.documentCache.enabled",
          "graphQL.documentCache.maximumWeightBytes",
          "graphQL.metrics.enabled",
          "graphQL.metrics.fieldLevelEnabled",
          "graphQL.metrics.fieldLevelOperations",
          "graphQL.metrics.fieldLevelPathEnabled",
          "graphQL.metrics.fieldLevelPaths",
          "graphQL.metrics.percentiles",
          "graphQL.metrics.trivialDataFetchersEnabled",
          "graphQL.query.complexityLimit",
          "graphQL.query.depthLimit",
          "graphQL.query.directChildDefaultCount",
          "graphQL.query.directChildMaxCount",
          "graphQL.query.introspectionEnabled",
          "graphQL.query.maxParentDepth",
          "graphQL.query.maxSiblingGroupUrns",
          "graphQL.query.maxVisitedUrns",
          "graphQL.query.slowQueryThresholdMs",
          "graphQL.query.streamResponse",
          "graphQL.shapeLogging.enabled",
          "graphQL.shapeLogging.fieldCountThreshold",
          "graphQL.shapeLogging.durationThresholdMs",
          "graphQL.shapeLogging.responseSizeThresholdBytes",
          "graphQL.shapeLogging.errorCountThreshold",
          "graphQL.otel.enableOtelGraphqlTraces",
          "graphQL.otel.resolverSpans.enabled",
          "graphQL.otel.resolverSpans.includeTrivialDataFetchers",
          "graphQL.otel.resolverSpans.topLevelOnly",
          "graphQL.otel.resolverSpans.allowedPaths",
          "graphService.limit.results.apiDefault",
          "graphService.limit.results.max",
          "graphService.limit.results.strict",
          "graphService.type",
          "healthCheck.cacheDurationSeconds",
          "homePage.firstInPersonalSidebar",
          "icebergCatalog.enablePublicRead",
          "icebergCatalog.publiclyReadableTag",
          "incidents.hook.consumerGroupSuffix",
          "incidents.hook.enabled",
          "incidents.hook.maxIncidentHistory",
          "ingestion.batchRefreshCount",
          "ingestion.clientWriteTracking.enabled",
          "ingestion.clientWriteTracking.maxTrackedKeys",
          "ingestion.clientWriteTracking.maxVersionTags",
          "ingestion.clientWriteTracking.summaryIntervalSeconds",
          "ingestion.defaultCliVersion",
          "ingestion.deploymentId",
          "ingestion.enabled",
          "ingestion.maxSerializedStringLength",
          "ingestion.cliVersionMatrix.refreshSeconds",
          // Storage location of the matrix document (s3://, gs://, file://, http(s)://).
          // Non-sensitive,
          // matching the existing datahub.objectStorage.uri classification.
          "ingestion.cliVersionMatrix.uri",
          "ingestionMetrics.enabled",
          "ingestionScheduler.consumerGroupSuffix",
          "ingestionScheduler.enabled",
          "ingestionSourceRunEvents.hook.consumerGroupSuffix",
          "ingestionSourceRunEvents.hook.enabled",
          "ingestion.scheduler.refreshIntervalSeconds",
          "path-mappings./",
          // Management and monitoring
          "management.defaults.metrics.export.enabled",
          "management.endpoints.jmx.enabled",
          "management.endpoints.web.exposure.include",
          "management.health.defaults.enabled",
          "management.metrics.cache.enabled",
          "management.metrics.export.jmx.enabled",
          "management.metrics.export.prometheus.enabled",
          "management.metrics.tags.application",
          "management.server.port",
          "management.otlp.tracing.export.enabled",
          "management.simple.metrics.export.enabled",
          "management.tracing.enabled",
          "management.tracing.propagation.type",
          // System metadata and updates
          "systemMetadataService.limit.results.apiDefault",
          "systemMetadataService.limit.results.max",
          "systemMetadataService.limit.results.strict",
          "systemUpdate.backOffFactor",
          "systemUpdate.bootstrap.mcpConfig",
          "systemUpdate.cdcMode",
          "systemUpdate.browsePathsV2.batchSize",
          "systemUpdate.browsePathsV2.enabled",
          "systemUpdate.dataProductAssets.batchSize",
          "systemUpdate.dataProductAssets.delayMs",
          "systemUpdate.dataProductAssets.enabled",
          "systemUpdate.dataProductAssets.limit",
          "systemUpdate.dataProductAssets.reprocess.enabled",
          "systemUpdate.browsePathsV2.reprocess.enabled",
          "systemUpdate.dashboardInfo.batchSize",
          "systemUpdate.dashboardInfo.delayMs",
          "systemUpdate.dashboardInfo.enabled",
          "systemUpdate.dashboardInfo.limit",
          "systemUpdate.dataJobNodeCLL.batchSize",
          "systemUpdate.dataJobNodeCLL.delayMs",
          "systemUpdate.dataJobNodeCLL.enabled",
          "systemUpdate.dataJobNodeCLL.limit",
          "systemUpdate.datasetAliases.batchSize",
          "systemUpdate.datasetAliases.delayMs",
          "systemUpdate.datasetAliases.enabled",
          "systemUpdate.datasetAliases.reprocess.enabled",
          "systemUpdate.deleteOrphanedDocumentChildren.reprocess.enabled",
          "systemUpdate.deleteRetiredEntities.pausedTombstones",
          "systemUpdate.deleteRetiredEntities.immediateDeleteTombstones",
          "systemUpdate.deleteRetiredEntities.forceRescanTombstones",
          "systemUpdate.deleteRetiredEntities.rolloutWaitSeconds",
          "systemUpdate.deleteRetiredEntities.inCombinedJob",
          "systemUpdate.deleteRetiredEntities.primaryStorageBatchSize",
          "systemUpdate.deleteRetiredEntities.searchDeleteBatchSize",
          "systemUpdate.deleteRetiredEntities.searchDeleteRequestsPerSecond",
          "systemUpdate.deleteRetiredEntities.writers",
          "systemUpdate.domainDescription.batchSize",
          "systemUpdate.domainDescription.delayMs",
          "systemUpdate.domainDescription.enabled",
          "systemUpdate.domainDescription.limit",
          "systemUpdate.edgeStatus.batchSize",
          "systemUpdate.edgeStatus.delayMs",
          "systemUpdate.edgeStatus.enabled",
          "systemUpdate.edgeStatus.limit",
          "systemUpdate.ingestionIndices.batchSize",
          "systemUpdate.ingestionIndices.delayMs",
          "systemUpdate.ingestionIndices.enabled",
          "systemUpdate.ingestionIndices.limit",
          "systemUpdate.ingestionSourceRunEvents.batchSize",
          "systemUpdate.ingestionSourceRunEvents.enabled",
          "systemUpdate.ingestionSourceRunEvents.reprocess.enabled",
          "systemUpdate.initialBackOffMs",
          "systemUpdate.lifecycleStagesDataContracts.reprocess.enabled",
          "systemUpdate.maxBackOffs",
          "systemUpdate.ownershipTypes.batchSize",
          "systemUpdate.ownershipTypes.enabled",
          "systemUpdate.ownershipTypes.reprocess.enabled",
          "systemUpdate.policyFields.batchSize",
          "systemUpdate.policyFields.enabled",
          "systemUpdate.policyFields.reprocess.enabled",
          "systemUpdate.viewAllQueriesPrivilege.batchSize",
          "systemUpdate.viewAllQueriesPrivilege.enabled",
          "systemUpdate.viewAllQueriesPrivilege.reprocess.enabled",
          "systemUpdate.viewEntityQueriesPrivilege.batchSize",
          "systemUpdate.viewEntityQueriesPrivilege.enabled",
          "systemUpdate.viewEntityQueriesPrivilege.reprocess.enabled",
          "systemUpdate.processInstanceHasRunEvents.batchSize",
          "systemUpdate.processInstanceHasRunEvents.delayMs",
          "systemUpdate.processInstanceHasRunEvents.enabled",
          "systemUpdate.processInstanceHasRunEvents.reprocess.enabled",
          "systemUpdate.processInstanceHasRunEvents.totalDays",
          "systemUpdate.processInstanceHasRunEvents.windowDays",
          "systemUpdate.propertyDefinitions.batchSize",
          "systemUpdate.propertyDefinitions.delayMs",
          "systemUpdate.propertyDefinitions.enabled",
          "systemUpdate.propertyDefinitions.limit",
          "systemUpdate.removeQueryEdges.enabled",
          "systemUpdate.removeQueryEdges.numRetries",
          "systemUpdate.schemaFieldsDocIds.batchSize",
          "systemUpdate.schemaFieldsDocIds.delayMs",
          "systemUpdate.schemaFieldsDocIds.enabled",
          "systemUpdate.schemaFieldsDocIds.limit",
          "systemUpdate.schemaFieldsFromSchemaMetadata.batchSize",
          "systemUpdate.schemaFieldsFromSchemaMetadata.delayMs",
          "systemUpdate.schemaFieldsFromSchemaMetadata.enabled",
          "systemUpdate.schemaFieldsFromSchemaMetadata.limit",
          "systemUpdate.schemaFieldsFromSchemaMetadata.reprocess.enabled",
          "systemUpdate.waitForSystemUpdate",
          "systemUpdate.entityConsistency.checkIds",
          "systemUpdate.entityConsistency.dryRun",
          "systemUpdate.entityConsistency.entityTypes",
          "systemUpdate.entityConsistency.gracePeriodSeconds",
          "systemUpdate.entityConsistency.progressLogIntervalMs",
          "systemUpdate.entityConsistency.progressWarmupMs",
          "systemUpdate.entityConsistency.systemMetadataFilterConfig.aspectFilters",
          "systemUpdate.entityConsistency.systemMetadataFilterConfig.entityTypes",
          "systemUpdate.entityConsistency.systemMetadataFilterConfig.gePitEpochMs",
          "systemUpdate.entityConsistency.systemMetadataFilterConfig.includeSoftDeleted",
          "systemUpdate.entityConsistency.systemMetadataFilterConfig.keyAspectOnly",
          "systemUpdate.entityConsistency.systemMetadataFilterConfig.lePitEpochMs",
          // Additional configuration
          "metadataChangeProposal.consumer.batch.enabled",
          "metadataChangeProposal.consumer.batch.size",
          "metadataChangeProposal.sideEffects.aliases.enabled",
          "metadataChangeProposal.sideEffects.dataProductAssets.enabled",
          "metadataChangeProposal.sideEffects.dataProductAssets.maxFanoutPerCommit",
          "metadataChangeProposal.sideEffects.domainReferenceDetach.enabled",
          "metadataChangeProposal.sideEffects.domainReferenceDetach.maxFanoutPerCommit",
          "metadataChangeProposal.sideEffects.roleReferenceDetach.enabled",
          "metadataChangeProposal.sideEffects.roleReferenceDetach.pageSize",
          "metadataChangeProposal.sideEffects.dataProductUnset.enabled",
          "metadataChangeProposal.sideEffects.schemaField.enabled",
          "metadataChangeProposal.sideEffects.schemaField.domain.enabled",
          "metadataChangeProposal.sideEffects.schemaField.ownership.enabled",
          "metadataChangeProposal.throttle.components.apiRequests.enabled",
          "metadataChangeProposal.throttle.components.mceConsumer.enabled",
          "metadataChangeProposal.throttle.timeseries.enabled",
          "metadataChangeProposal.throttle.timeseries.initialIntervalMs",
          "metadataChangeProposal.throttle.timeseries.maxAttempts",
          "metadataChangeProposal.throttle.timeseries.maxIntervalMs",
          "metadataChangeProposal.throttle.timeseries.multiplier",
          "metadataChangeProposal.throttle.timeseries.threshold",
          "metadataChangeProposal.throttle.updateIntervalMs",
          "metadataChangeProposal.throttle.versioned.enabled",
          "metadataChangeProposal.throttle.versioned.initialIntervalMs",
          "metadataChangeProposal.throttle.versioned.maxAttempts",
          "metadataChangeProposal.throttle.versioned.maxIntervalMs",
          "metadataChangeProposal.throttle.versioned.multiplier",
          "metadataChangeProposal.throttle.versioned.threshold",
          "metadataChangeProposal.validation.extensions.enabled",
          "metadataChangeProposal.validation.ignoreUnknown",
          "metadataChangeProposal.validation.privilegeConstraints.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.assertion.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.assertion.maxFutureSkewSeconds",
          "metadataChangeProposal.validation.aspectAuthorization.assetSettings.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.dataPlatformInstance.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.corpUserCredentials.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.logicalParent.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.formAssignment.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.dataProductMembership.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.privilegeGrant.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.versionProperties.enabled",
          "metadataChangeProposal.validation.aspectAuthorization.viewSearchTemplate.enabled",
          "metadataChangeProposal.validation.urlValidation.allowHttp",
          "metadataChangeProposal.validation.urlValidation.enabled",
          "metadataChangeProposal.validation.urlValidation.extraDenyHosts",
          "metadataTests.enabled",
          "platformAnalytics.enabled",
          "platformAnalytics.usageExport.aspectTypes",
          "platformAnalytics.usageExport.enabled",
          "platformAnalytics.usageExport.usageEventTypes",
          "platformAnalytics.usageExport.userFilters",
          "searchBar.apiVariant",
          "searchCard.showDescription",
          "searchFlags.defaultSkipHighlighting",
          "searchQuickFilters.datahubEntityCount",
          "searchQuickFilters.platformCount",
          "searchQuickFilters.sourceEntityCount",
          "searchService.cache.hazelcast.serviceName",
          "searchService.cache.hazelcast.singleNodeLocalAddress",
          "searchService.cache.hazelcast.service-dns-timeout",
          "searchService.cache.hazelcast.kubernetes-api-retries",
          "searchService.cache.hazelcast.resolve-not-ready-addresses",
          "searchService.cache.hazelcast.serializationAllowList.classNames",
          "searchService.cache.hazelcast.serializationAllowList.packagePrefixes",
          "searchService.cacheImplementation",
          "searchService.enableCache",
          "searchService.enableEviction",
          "searchService.limit.results.apiDefault",
          "searchService.limit.results.max",
          "searchService.limit.results.strict",
          "searchService.lineage.maxParentsToValidate",
          "searchService.queryFilterRewriter.containerExpansion.enabled",
          "searchService.queryFilterRewriter.containerExpansion.limit",
          "searchService.queryFilterRewriter.containerExpansion.pageSize",
          "searchService.queryFilterRewriter.documentExpansion.enabled",
          "searchService.queryFilterRewriter.documentExpansion.limit",
          "searchService.queryFilterRewriter.documentExpansion.pageSize",
          "searchService.queryFilterRewriter.domainExpansion.enabled",
          "searchService.queryFilterRewriter.domainExpansion.includeDataProducts",
          "searchService.queryFilterRewriter.domainExpansion.limit",
          "searchService.queryFilterRewriter.domainExpansion.pageSize",
          "searchService.resultBatchSize",
          "siblings.consumerGroupSuffix",
          "siblings.enabled",
          "siblings.maxGroupHops",
          "springdoc.api-docs.path",
          "springdoc.api-docs.version",
          "springdoc.cache.disabled",
          "springdoc.groups.enabled",
          "springdoc.swagger-ui.disable-swagger-default-url",
          "springdoc.swagger-ui.path",
          "springdoc.swagger-ui.urls-primary-name",
          "structuredProperties.enabled",
          "structuredProperties.dropMissingPropertyValuesWithWarning",
          "structuredProperties.dropOversizedKeywordValuesFromIndex",
          "structuredProperties.keywordMaxLength",
          "structuredProperties.systemUpdateEnabled",
          "structuredProperties.copyToMismatchReindexEnabled",
          "structuredProperties.typeMismatchReindexEnabled",
          "structuredProperties.writeEnabled",
          "trace.executor.keep-alive-seconds",
          "trace.executor.queue-size",
          "trace.executor.shutdown-timeout-seconds",
          "trace.executor.thread-pool-size",
          "trace.futures.cancel-on-timeout",
          "trace.ingress.parentMode",
          "trace.kafka.consumerPool.borrowTimeoutMs",
          "trace.kafka.consumerPool.enabled",
          "trace.kafka.consumerPool.groupId.mclTimeseries",
          "trace.kafka.consumerPool.groupId.mclVersioned",
          "trace.kafka.consumerPool.groupId.mcp",
          "trace.kafka.consumerPool.groupId.mcpFailed",
          "trace.kafka.consumerPool.initialSize",
          "trace.kafka.consumerPool.leaveGroupOnClose",
          "trace.kafka.consumerPool.maxSize",
          "trace.kafka.consumerPool.validationCacheIntervalMinutes",
          "trace.kafka.consumerPool.validationTimeoutSeconds",
          "trace.pgqueue.peek-batch-limit",
          "trace.pgqueue.peek-max-rounds",
          "trace.pollDurationMs",
          "trace.pollMaxAttempts",
          "trace.searchCommitGraceMillis",
          "trace.timeout-seconds",
          "telemetry.enabledCli",
          "telemetry.enabledIngestion",
          "telemetry.enabledServer",
          "telemetry.enableThirdPartyLogging",
          "timeseriesAspectService.batchAggMaxUrnsPerBatch",
          "timeseriesAspectService.batchLoadEnabled",
          "timeseriesAspectService.limit.results.apiDefault",
          "timeseriesAspectService.limit.results.max",
          "timeseriesAspectService.limit.results.strict",
          "timeseriesAspectService.query.concurrency",
          "timeseriesAspectService.query.queueSize",
          "timeseriesAspectService.query.threadKeepAlive",
          "timeseriesAspectService.topHitsPerBucketLimit",
          "timeseriesAspectService.topHitsThreshold",
          "updateIndices.consumerGroupSuffix",
          "updateIndices.enabled",
          "usageClient.numRetries",
          "usageClient.retryInterval",
          "usageClient.timeoutMs",
          "views.enabled",
          "visualConfig.application.showSidebarSectionWhenEmpty",
          "visualConfig.appTitle",
          "visualConfig.assets.faviconUrl",
          "visualConfig.assets.logoUrl",
          "visualConfig.entityProfile.domainDefaultTab",
          "visualConfig.hideGlossary",
          "visualConfig.queriesTab.queriesTabResultSize",
          "visualConfig.searchResult.enableNameHighlight",
          "visualConfig.showFullTitleInLineage",
          "visualConfig.theme.themeId",
          // Gradle and test-specific properties
          "datahub.wiring.coverage.dir",
          "org.gradle.internal.worker.tmpdir",
          "org.springframework.boot.test.context.SpringBootTestContextBootstrapper",
          "datahub.policies.systemPolicyUrnList",
          // Base Path
          "datahub.basePath",
          "server.servlet.context-path",
          "datahub.gms.basePath",
          "datahub.gms.basePathEnabled",
          // Aspect size validation configuration
          "datahub.validation.aspectSize.prePatch.enabled",
          "datahub.validation.aspectSize.prePatch.warnSizeBytes",
          "datahub.validation.aspectSize.prePatch.maxSizeBytes",
          "datahub.validation.aspectSize.prePatch.oversizedRemediation",
          "datahub.validation.aspectSize.postPatch.enabled",
          "datahub.validation.aspectSize.postPatch.warnSizeBytes",
          "datahub.validation.aspectSize.postPatch.maxSizeBytes",
          "datahub.validation.aspectSize.postPatch.oversizedRemediation",
          "datahub.validation.aspectSize.metrics.sizeBuckets",
          // CDC (Change Data Capture) configuration properties
          "kafka.serde.cdc.key.serializer",
          "kafka.serde.cdc.key.deserializer",
          "kafka.serde.cdc.key.delegateDeserializer",
          "kafka.serde.cdc.value.serializer",
          "kafka.serde.cdc.value.deserializer",
          "kafka.serde.cdc.value.delegateDeserializer",
          "mclProcessing.cdcSource.enabled",
          "mclProcessing.cdcSource.configureSource",
          "mclProcessing.cdcSource.type",
          "mclProcessing.cdcSource.debeziumConfig.type",
          "mclProcessing.cdcSource.debeziumConfig.name",
          "mclProcessing.cdcSource.debeziumConfig.url",
          "mclProcessing.cdcSource.debeziumConfig.requestTimeoutMillis",
          "mclProcessing.cdcSource.debeziumConfig.config.tasks.max",
          "mclProcessing.cdcSource.debeziumConfig.config.topic.prefix",
          "mclProcessing.cdcSource.debeziumConfig.config.database.user",
          "mclProcessing.cdcSource.debeziumConfig.config.database.dbname",
          "mclProcessing.cdcSource.debeziumConfig.config.schema.history.internal.kafka.topic",
          "mclProcessing.cdcSource.debeziumConfig.config.value.converter.schemas.enable",
          "mclProcessing.cdcSource.debeziumConfig.config.key.converter",
          "mclProcessing.cdcSource.debeziumConfig.config.value.converter",
          "mclProcessing.cdcSource.debeziumConfig.config.message.key.columns",
          "mclProcessing.cdcSource.debeziumConfig.config.transforms",
          "mclProcessing.cdcSource.debeziumConfig.config.transforms.route.type",
          "mclProcessing.cdcSource.debeziumConfig.config.transforms.route.regex",
          "mclProcessing.cdcSource.debeziumConfig.config.transforms.route.replacement",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.connector.class",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.plugin.name",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.table.include.list",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.schema.include.list",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.publication.autocreate.mode",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.publication.name",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.message.key.columns",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.slot.name",
          "mclProcessing.cdcSource.debeziumConfig.postgresConfig.database.server.name",
          "mclProcessing.cdcSource.debeziumConfig.mysqlConfig.connector.class",
          "mclProcessing.cdcSource.debeziumConfig.mysqlConfig.plugin.name",
          "mclProcessing.cdcSource.debeziumConfig.mysqlConfig.table.include.list",
          "mclProcessing.cdcSource.debeziumConfig.mysqlConfig.database.server.id",
          "mclProcessing.cdcSource.debeziumConfig.mysqlConfig.database.include.list",
          "elasticsearch.entityIndex.v2.cleanup",
          "elasticsearch.entityIndex.v2.idHashAlgo",
          "elasticsearch.entityIndex.v2.docIds.schemaField.hashIdEnabled",
          "elasticsearch.entityIndex.v2.mainTokenizer",
          "elasticsearch.componentCluster.searchV2",
          "elasticsearch.componentCluster.searchV3",
          "elasticsearch.componentCluster.semantic",
          "elasticsearch.componentCluster.graph",
          "elasticsearch.componentCluster.timeseries",
          "elasticsearch.componentCluster.systemMetadata",
          "elasticsearch.componentCluster.usage",
          "elasticsearch.entityIndex.v2.coalesceBatchUpdates",
          "elasticsearch.entityIndex.v3.analyzerConfig",
          "elasticsearch.entityIndex.v3.mappingConfig",
          "elasticsearch.entityIndex.v3.cleanup",
          "elasticsearch.entityIndex.v3.keywordReadEnabled",
          "elasticsearch.entityIndex.v3.cutoverAcknowledged",
          "elasticsearch.entityIndex.v3.hybridReadEnabled",
          "elasticsearch.entityIndex.v3.maxFieldsLimit",
          "elasticsearch.entityIndex.v3.minTokenLength",
          // Semantic search configuration
          "elasticsearch.entityIndex.semanticSearch.enabled",
          "elasticsearch.entityIndex.semanticSearch.enabledEntities",
          "elasticsearch.entityIndex.semanticSearch.minSimilarity",
          "elasticsearch.entityIndex.semanticSearch.models.text_embedding_3_large.vectorDimension",
          "elasticsearch.entityIndex.semanticSearch.models.text_embedding_3_large.knnEngine",
          "elasticsearch.entityIndex.semanticSearch.models.text_embedding_3_large.spaceType",
          "elasticsearch.entityIndex.semanticSearch.models.text_embedding_3_large.efConstruction",
          "elasticsearch.entityIndex.semanticSearch.models.text_embedding_3_large.m",
          "elasticsearch.entityIndex.semanticSearch.embeddingsUpdate.batchSize",
          "elasticsearch.entityIndex.semanticSearch.embeddingsUpdate.maxTextLength",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.type",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.maxCharacterLength",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.bedrock.awsRegion",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.bedrock.model",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.openai.model",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.openai.endpoint",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.cohere.model",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.cohere.endpoint",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.local.endpoint",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.local.model",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.vertexai.projectId",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.vertexai.location",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.vertexai.model",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.vertexai.outputDimensionality",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.onnx.modelName",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.onnx.modelDir",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.onnx.intraOpThreads",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.onnx.pooling",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.onnx.queryInstruction",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.classical.model",
          "elasticsearch.entityIndex.semanticSearch.embeddingProvider.classical.acknowledgeLexicalOnly",
          "elasticsearch.entityIndex.semanticSearch.models.nomic_embed_text.vectorDimension",
          "elasticsearch.entityIndex.semanticSearch.models.nomic_embed_text.knnEngine",
          "elasticsearch.entityIndex.semanticSearch.models.nomic_embed_text.spaceType",
          "elasticsearch.entityIndex.semanticSearch.models.nomic_embed_text.efConstruction",
          "elasticsearch.entityIndex.semanticSearch.models.nomic_embed_text.m",
          "elasticsearch.entityIndex.semanticSearch.models.gemini_embedding_001.vectorDimension",
          "elasticsearch.entityIndex.semanticSearch.models.gemini_embedding_001.knnEngine",
          "elasticsearch.entityIndex.semanticSearch.models.gemini_embedding_001.spaceType",
          "elasticsearch.entityIndex.semanticSearch.models.gemini_embedding_001.efConstruction",
          "elasticsearch.entityIndex.semanticSearch.models.gemini_embedding_001.m",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_s.vectorDimension",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_s.knnEngine",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_s.spaceType",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_s.efConstruction",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_s.m",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_l.vectorDimension",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_l.knnEngine",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_l.spaceType",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_l.efConstruction",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_l.m",
          "elasticsearch.entityIndex.semanticSearch.models.bge_base_en_v1_5.vectorDimension",
          "elasticsearch.entityIndex.semanticSearch.models.bge_base_en_v1_5.knnEngine",
          "elasticsearch.entityIndex.semanticSearch.models.bge_base_en_v1_5.spaceType",
          "elasticsearch.entityIndex.semanticSearch.models.bge_base_en_v1_5.efConstruction",
          "elasticsearch.entityIndex.semanticSearch.models.bge_base_en_v1_5.m",
          "elasticsearch.entityIndex.semanticSearch.models.hash_v1_2048.vectorDimension",
          "elasticsearch.entityIndex.semanticSearch.models.hash_v1_2048.knnEngine",
          "elasticsearch.entityIndex.semanticSearch.models.hash_v1_2048.spaceType",
          "elasticsearch.entityIndex.semanticSearch.models.hash_v1_2048.efConstruction",
          "elasticsearch.entityIndex.semanticSearch.models.hash_v1_2048.m",
          "elasticsearch.entityIndex.semanticSearch.models.text_embedding_3_large.binding",
          "elasticsearch.entityIndex.semanticSearch.models.text_embedding_3_large.serviceOwned",
          "elasticsearch.entityIndex.semanticSearch.models.nomic_embed_text.binding",
          "elasticsearch.entityIndex.semanticSearch.models.nomic_embed_text.serviceOwned",
          "elasticsearch.entityIndex.semanticSearch.models.gemini_embedding_001.binding",
          "elasticsearch.entityIndex.semanticSearch.models.gemini_embedding_001.serviceOwned",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_s.binding",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_s.serviceOwned",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_l.binding",
          "elasticsearch.entityIndex.semanticSearch.models.snowflake_arctic_embed_l.serviceOwned",
          "elasticsearch.entityIndex.semanticSearch.models.bge_base_en_v1_5.binding",
          "elasticsearch.entityIndex.semanticSearch.models.bge_base_en_v1_5.serviceOwned",
          "elasticsearch.entityIndex.semanticSearch.models.hash_v1_2048.binding",
          "elasticsearch.entityIndex.semanticSearch.models.hash_v1_2048.serviceOwned",
          "elasticsearch.entityIndex.semanticSearch.profiles.generationEnabled",
          "elasticsearch.entityIndex.semanticSearch.profiles.defaultBinding",
          "elasticsearch.entityIndex.semanticSearch.profiles.bindings.documentText.triggers.documentInfo[0]",
          "elasticsearch.entityIndex.semanticSearch.profiles.bindings.documentText.triggers.semanticText[0]",
          "elasticsearch.entityIndex.semanticSearch.profiles.bindings.documentText.includes",
          "elasticsearch.entityIndex.semanticSearch.profiles.bindings.external.external",
          // MAE consumer (shared YAML; active when MAE_CONSUMER_ENABLED=true)
          "maeConsumer.enabled",
          "maeConsumer.elasticsearch.socketTimeoutMs",
          "maeConsumer.elasticsearch.connectionRequestTimeoutMs",
          // MCE consumer pgQueue poll tuning
          "mceConsumer.pgQueue.metadataChangeProposalMaxBatch",
          "mceConsumer.pgQueue.metadataChangeProposalEmptyPollSleepMillis",
          "mceConsumer.pgQueue.batchMetadataChangeProposalMaxBatch",
          "maeConsumer.pgQueue.usageEventsMaxBatch",
          "maeConsumer.pgQueue.usageEventsEmptyPollSleepMillis",
          "maeConsumer.pgQueue.metadataChangeLogMaxBatch",
          "maeConsumer.pgQueue.metadataChangeLogEmptyPollSleepMillis",
          "peConsumer.pgQueue.platformEventMaxBatch",
          "peConsumer.pgQueue.platformEventEmptyPollSleepMillis",
          // Metadata Change Log configuration
          "metadataChangeLog.consumer.batch.enabled",
          "metadataChangeLog.consumer.batch.size",
          "metadataChangeLog.consumer.batch.maxMessages",
          "metadataChangeLog.consumer.batch.maxAgeMs",
          "metadataChangeLog.throttle.timeseries.entityIndex.enabled",
          "metadataChangeLog.throttle.timeseries.timeseriesIndex.enabled",
          "metadataChangeLog.throttle.timeseries.observe.enabled",
          "metadataChangeLog.throttle.timeseries.refreshPeriodSeconds",
          "metadataChangeLog.throttle.timeseries.refreshOverrides",
          "metadataChangeLog.throttle.timeseries.maxCacheUrns",

          // Elasticsearch Build Indices - Adaptive throttling configuration
          "elasticsearch.buildIndices.clusterHeapYellowThresholdPercent",
          "elasticsearch.buildIndices.docCountValidationRetryCount",
          "elasticsearch.buildIndices.docCountValidationRetrySleepMs",
          "elasticsearch.buildIndices.normalTierRequestsPerSecond",
          "elasticsearch.buildIndices.throttledTierRequestsPerSecond",
          "elasticsearch.buildIndices.normalTierRefreshInterval",
          "elasticsearch.buildIndices.throttledTierRefreshInterval",
          "elasticsearch.buildIndices.writeRejectionRedThreshold",
          "elasticsearch.buildIndices.yellowStabilitySeconds",
          "elasticsearch.buildIndices.greenStabilitySeconds",
          "elasticsearch.buildIndices.redRecoverySeconds",

          // Elasticsearch Build Indices - Parallel reindex execution configuration
          "elasticsearch.buildIndices.rethrottleExecutorPoolSize",
          "elasticsearch.buildIndices.minimumReplicasForPromotion",
          // Postgres PgQueue configuration
          "postgres.pgQueue.store",
          "postgres.pgQueue.inmemorySpoolFile",
          "postgres.pgQueue.inheritKafkaTopics",
          "postgres.pgQueue.schema",
          "postgres.pgQueue.tablePrefix",
          "postgres.pgQueue.pool.driver",
          "postgres.pgQueue.pool.leakTimeMinutes",
          "postgres.pgQueue.pool.maxAgeMinutes",
          "postgres.pgQueue.pool.maxConnections",
          "postgres.pgQueue.pool.maxInactiveTimeSeconds",
          "postgres.pgQueue.pool.minConnections",
          "postgres.pgQueue.pool.url",
          "postgres.pgQueue.pool.username",
          "postgres.pgQueue.pool.waitTimeoutMillis",
          "postgres.pgQueue.consumerPoll.emptyPollSleepMinMillis",
          "postgres.pgQueue.consumerPoll.missingTopicSleepMillis",
          "postgres.pgQueue.consumerPoll.errorRecoverySleepMillis",
          // Postgres PgCron configuration
          "postgres.pgCron.cronSchema",
          "postgres.pgCron.admin.driver",
          "postgres.pgCron.admin.jdbcUrl",
          "postgres.pgCron.admin.username",
          "postgres.pgCron.iam.awsAccessKeyId",
          "postgres.pgCron.iam.awsRegion",
          "postgres.pgCron.iam.cloudProvider",
          "postgres.pgCron.iam.gcpProject",
          "postgres.pgCron.iam.googleApplicationCredentials",
          "postgres.pgCron.iam.instanceConnectionName",
          "postgres.pgCron.iam.postgresUseIamAuth",
          "postgres.pgCron.iam.useIamAuth",
          // Postgres schema
          "postgres.schema",
          // Bootstrap configuration
          "bootstrap.async.workerThreads",
          // GMS HTTP service rate limiting (under datahub.gms)
          "datahub.gms.rateLimits.enabled",
          "datahub.gms.rateLimits.configFile.path",
          "datahub.gms.rateLimits.configJson",
          "datahub.gms.rateLimits.failOpen",
          "datahub.gms.rateLimits.clientClassEnabled",
          "datahub.gms.rateLimits.minRetryAfterSeconds",
          "datahub.gms.rateLimits.retryAfterJitterPercent",
          "datahub.gms.rateLimits.excludedPaths",
          "datahub.gms.rateLimits.capacity.default.enabled",
          "datahub.gms.rateLimits.capacity.default.initialLimit",
          "datahub.gms.rateLimits.capacity.default.minLimit",
          "datahub.gms.rateLimits.capacity.default.maxLimit",
          "datahub.gms.rateLimits.capacity.enabled",
          "datahub.gms.rateLimits.capacity.graphql.pathPattern",
          "datahub.gms.rateLimits.capacity.graphql.operationRulesEnabled",
          "datahub.gms.rateLimits.capacity.graphql.enabled",
          "datahub.gms.rateLimits.capacity.graphql.initialLimit",
          "datahub.gms.rateLimits.capacity.graphql.minLimit",
          "datahub.gms.rateLimits.capacity.graphql.maxLimit",
          "datahub.gms.rateLimits.capacity.rules",
          "datahub.gms.rateLimits.endpoint.enabled",
          "datahub.gms.rateLimits.endpoint.hazelcastMapName",
          "datahub.gms.rateLimits.endpoint.bucketMaxIdleSeconds",
          "datahub.gms.rateLimits.endpoint.bucketMaxSize",
          "datahub.gms.rateLimits.endpoint.rules",
          "datahub.gms.rateLimits.metrics.detailed",
          "datahub.gms.rateLimits.tenantId",
          "datahub.gms.rateLimits.scoped.enabled",
          "datahub.gms.rateLimits.scoped.refundDisabled",
          "datahub.gms.rateLimits.scoped.actor.disabled",
          "datahub.gms.rateLimits.scoped.actor.capacity",
          "datahub.gms.rateLimits.scoped.actor.refillTokens",
          "datahub.gms.rateLimits.scoped.actor.refillPeriodSeconds",
          "datahub.gms.rateLimits.scoped.browser.disabled",
          "datahub.gms.rateLimits.scoped.browser.capacity",
          "datahub.gms.rateLimits.scoped.browser.refillTokens",
          "datahub.gms.rateLimits.scoped.browser.refillPeriodSeconds",
          "datahub.gms.rateLimits.scoped.sdk.disabled",
          "datahub.gms.rateLimits.scoped.sdk.capacity",
          "datahub.gms.rateLimits.scoped.sdk.refillTokens",
          "datahub.gms.rateLimits.scoped.sdk.refillPeriodSeconds",
          "datahub.gms.rateLimits.scoped.global.disabled",
          "datahub.gms.rateLimits.scoped.global.capacity",
          "datahub.gms.rateLimits.scoped.global.refillTokens",
          "datahub.gms.rateLimits.scoped.global.refillPeriodSeconds",
          "datahub.gms.rateLimits.scoped.actor.exemptSystemActor",
          "datahub.gms.rateLimits.scoped.browser.exemptSystemActor",
          "datahub.gms.rateLimits.scoped.sdk.exemptSystemActor",
          "datahub.gms.rateLimits.scoped.global.exemptSystemActor",
          "datahub.gms.rateLimits.scoped.actor.perActor",
          "datahub.gms.rateLimits.scoped.browser.perActor",
          "datahub.gms.rateLimits.scoped.sdk.perActor",
          "datahub.gms.rateLimits.scoped.global.perActor",
          "datahub.gms.rateLimits.scoped.heavyResolvers",
          "datahub.gms.entityGraphCache.enabled",
          "datahub.gms.entityGraphCache.configFile.enabled",
          "datahub.gms.entityGraphCache.configFile.path",
          "datahub.gms.entityGraphCache.configJson",
          "datahub.gms.entityGraphCache.eviction.local.enabled",
          "datahub.gms.entityGraphCache.eviction.local.maxViews",
          "datahub.gms.entityGraphCache.eviction.local.maxEstimatedBytes",
          "datahub.gms.entityGraphCache.eviction.memoryPressure.enabled",
          "datahub.gms.entityGraphCache.eviction.memoryPressure.checkIntervalSeconds",
          "datahub.gms.entityGraphCache.eviction.memoryPressure.heapUsageThresholdPercent",
          "datahub.gms.entityGraphCache.eviction.memoryPressure.action",
          "datahub.gms.entityGraphCache.eviction.memoryPressure.cooldownSeconds",
          "datahub.gms.entityGraphCache.eviction.memoryPressure.hysteresisPercent",
          "datahub.gms.entityGraphCache.eviction.hazelcast.evictionPolicy",
          "datahub.gms.entityGraphCache.eviction.hazelcast.maxSizePerNode",
          "datahub.gms.entityGraphCache.eviction.hazelcast.maxSizePolicy",
          "datahub.gms.entityGraphCache.eviction.hazelcast.heapMaxSizePercent",
          "datahub.gms.entityGraphCache.eviction.hazelcast.ttlSeconds",
          "datahub.gms.entityGraphCache.eviction.hazelcast.backupCount"

          // TODO: Add more properties as they are discovered during testing
          // When this test fails due to unclassified properties, add them to
          // either SENSITIVE_PROPERTIES or NON_SENSITIVE_PROPERTIES
          );

  /**
   * Convert a template pattern to a regex pattern. Templates use [*] for numeric indices and * for
   * single property segments.
   */
  private String templateToRegex(String template) {
    return template
        .replace(".", "\\.") // Escape dots: . → \.
        .replace("[*]", "\\[\\d+\\]") // Array indices: [*] → [\d+]
        .replace("*", "[^.]*"); // Segments: * → [^.]* (zero or more non-dot chars)
  }

  /** Check if a property key matches any of the sensitive templates */
  private boolean matchesSensitiveTemplate(String key) {
    return SENSITIVE_PROPERTY_TEMPLATES.stream()
        .anyMatch(template -> key.matches(templateToRegex(template)));
  }

  /** Check if a property key matches any of the non-sensitive templates */
  private boolean matchesNonSensitiveTemplate(String key) {
    return NON_SENSITIVE_PROPERTY_TEMPLATES.stream()
        .anyMatch(template -> key.matches(templateToRegex(template)));
  }

  /**
   * Main test that ensures every configuration property is explicitly classified.
   *
   * <p>FAIL CONDITIONS: - Property is redacted but not in SENSITIVE_PROPERTIES - Property is not
   * redacted but not in NON_SENSITIVE_PROPERTIES - Property is in both lists - Property is not in
   * either list
   */
  @Test
  public void testAllPropertiesAreExplicitlyClassified() {
    SystemPropertiesInfo systemInfo = propertiesCollector.collect();
    Map<String, PropertyInfo> properties = systemInfo.getProperties();

    // Separate properties by source type
    Map<String, PropertyInfo> configProperties = new HashMap<>();
    Map<String, PropertyInfo> environmentVariables = new HashMap<>();

    for (Map.Entry<String, PropertyInfo> entry : properties.entrySet()) {
      if ("OriginAwareSystemEnvironmentPropertySource".equals(entry.getValue().getSourceType())) {
        environmentVariables.put(entry.getKey(), entry.getValue());
      } else {
        configProperties.put(entry.getKey(), entry.getValue());
      }
    }

    log.info(
        "📊 Property Classification: {} configuration properties, {} environment variables",
        configProperties.size(),
        environmentVariables.size());

    // Test explicit classification for configuration properties only
    testConfigurationPropertiesClassification(configProperties);

    // Handle environment variables with a separate policy
    handleEnvironmentVariables(environmentVariables);
  }

  /**
   * Test explicit classification for configuration properties (application.yaml, etc.) These must
   * be explicitly classified as sensitive or non-sensitive.
   */
  private void testConfigurationPropertiesClassification(
      Map<String, PropertyInfo> configProperties) {
    Set<String> unclassifiedProperties = new HashSet<>();
    Set<String> misclassifiedProperties = new HashSet<>();
    int sensitiveCount = 0;
    int nonSensitiveCount = 0;

    for (Map.Entry<String, PropertyInfo> entry : configProperties.entrySet()) {
      String key = entry.getKey();
      PropertyInfo info = entry.getValue();
      boolean isRedacted = "***REDACTED***".equals(info.getValue());

      // Check if property is in both lists (should never happen)
      if (SENSITIVE_PROPERTIES.contains(key) && NON_SENSITIVE_PROPERTIES.contains(key)) {
        fail(
            "Property '"
                + key
                + "' is in both SENSITIVE_PROPERTIES and NON_SENSITIVE_PROPERTIES lists");
      }

      // Classify the property
      if (isRedacted) {
        sensitiveCount++;
        if (!SENSITIVE_PROPERTIES.contains(key) && !matchesSensitiveTemplate(key)) {
          misclassifiedProperties.add(
              key + " (is redacted but not in SENSITIVE_PROPERTIES or templates)");
        }
      } else {
        nonSensitiveCount++;
        if (!NON_SENSITIVE_PROPERTIES.contains(key) && !matchesNonSensitiveTemplate(key)) {
          unclassifiedProperties.add(
              key + " (not redacted, needs to be added to NON_SENSITIVE_PROPERTIES or templates)");
        }
      }

      // Also check that properties in SENSITIVE_PROPERTIES are actually redacted
      if ((SENSITIVE_PROPERTIES.contains(key) || matchesSensitiveTemplate(key)) && !isRedacted) {
        misclassifiedProperties.add(
            key
                + " (in SENSITIVE_PROPERTIES/templates but not redacted, value: "
                + info.getValue()
                + ")");
      }
    }

    // Report any issues
    if (!unclassifiedProperties.isEmpty()) {
      log.error("Unclassified configuration properties found: {}", unclassifiedProperties);
      fail(
          "Found unclassified configuration properties. Add them to NON_SENSITIVE_PROPERTIES: "
              + unclassifiedProperties);
    }

    if (!misclassifiedProperties.isEmpty()) {
      log.error("Misclassified configuration properties found: {}", misclassifiedProperties);
      fail("Found misclassified configuration properties: " + misclassifiedProperties);
    }

    // Success logging
    log.info("✅ All {} configuration properties are properly classified:", configProperties.size());
    log.info("  - {} sensitive properties (redacted)", sensitiveCount);
    log.info("  - {} non-sensitive properties", nonSensitiveCount);
    log.info("  - {} properties in SENSITIVE_PROPERTIES list", SENSITIVE_PROPERTIES.size());
    log.info("  - {} properties in NON_SENSITIVE_PROPERTIES list", NON_SENSITIVE_PROPERTIES.size());

    // Sanity checks
    assertTrue(
        sensitiveCount > 0, "Expected to find at least some sensitive configuration properties");
    assertTrue(
        nonSensitiveCount > 0,
        "Expected to find at least some non-sensitive configuration properties");
  }

  /**
   * Handle environment variables with a separate, more permissive policy. Environment variables are
   * inherently unpredictable across different environments.
   */
  private void handleEnvironmentVariables(Map<String, PropertyInfo> environmentVariables) {
    Set<String> sensitiveEnvVars = new HashSet<>();
    Set<String> allowedEnvVars = new HashSet<>();

    for (Map.Entry<String, PropertyInfo> entry : environmentVariables.entrySet()) {
      String key = entry.getKey();
      PropertyInfo info = entry.getValue();
      boolean isRedacted = "***REDACTED***".equals(info.getValue());

      if (isRedacted) {
        sensitiveEnvVars.add(key);
      } else {
        allowedEnvVars.add(key);
      }
    }

    log.info("🔒 Environment Variables Summary:");
    log.info("  - {} total environment variables", environmentVariables.size());
    log.info(
        "  - {} sensitive (redacted): {}",
        sensitiveEnvVars.size(),
        sensitiveEnvVars.size() > 10
            ? sensitiveEnvVars.stream().limit(10).toArray() + "..."
            : sensitiveEnvVars);
    log.info(
        "  - {} allowed (visible): {}",
        allowedEnvVars.size(),
        allowedEnvVars.size() > 10
            ? allowedEnvVars.stream().limit(10).toArray() + "..."
            : allowedEnvVars);

    // Environment variables are handled permissively - we just log them for awareness
    // The PropertiesCollector's existing isAllowedProperty() method handles the security
  }

  /**
   * Test to validate that our template-to-regex conversion works correctly. This ensures the
   * wildcard matching is functioning as expected.
   */
  @Test
  public void testTemplateToRegexConversion() {
    // Test array index wildcards
    String template1 = "authentication.authenticators[*].type";
    String regex1 = templateToRegex(template1);
    assertEquals(regex1, "authentication\\.authenticators\\[\\d+\\]\\.type");

    // Verify the regex matches actual property names
    assertTrue("authentication.authenticators[0].type".matches(regex1));
    assertTrue("authentication.authenticators[15].type".matches(regex1));
    assertFalse("authentication.authenticators[abc].type".matches(regex1));

    // Test segment wildcards
    String template2 = "cache.client.entityClient.entityAspectTTLSeconds.*.*";
    String regex2 = templateToRegex(template2);
    assertEquals(regex2, "cache\\.client\\.entityClient\\.entityAspectTTLSeconds\\.[^.]*\\.[^.]*");

    // Verify the regex matches actual cache properties
    assertTrue(
        "cache.client.entityClient.entityAspectTTLSeconds.corpuser.corpUserKey".matches(regex2));
    assertTrue(
        "cache.client.entityClient.entityAspectTTLSeconds.dataset.usageFeatures".matches(regex2));
    assertFalse(
        "cache.client.entityClient.entityAspectTTLSeconds.corpuser"
            .matches(regex2)); // Too few segments

    log.info("✅ Template-to-regex conversion working correctly");
  }
}
