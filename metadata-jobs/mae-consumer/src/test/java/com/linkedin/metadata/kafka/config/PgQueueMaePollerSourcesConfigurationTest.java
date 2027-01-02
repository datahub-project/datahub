package com.linkedin.metadata.kafka.config;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.EventUtils;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.config.MaeConsumerConfiguration;
import com.linkedin.metadata.config.MetadataChangeLogConfig;
import com.linkedin.metadata.config.kafka.ConsumerConfiguration;
import com.linkedin.metadata.config.kafka.KafkaConfiguration;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import com.linkedin.metadata.kafka.DataHubUsageEventsProcessor;
import com.linkedin.metadata.kafka.context.inbound.InboundContextResolver;
import com.linkedin.metadata.kafka.hook.MetadataChangeLogHook;
import com.linkedin.metadata.kafka.listener.mcl.MCLKafkaListener;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.pgqueue.PgQueueBatchPolicy;
import com.linkedin.metadata.pgqueue.PgQueuePollContext;
import com.linkedin.metadata.pgqueue.PgQueuePollerRegistration;
import com.linkedin.metadata.pgqueue.PgQueuePollerSource;
import com.linkedin.metadata.queue.MetadataQueueStore;
import com.linkedin.metadata.queue.PgQueuePayloadCompression;
import com.linkedin.metadata.queue.QueueMessageHandle;
import com.linkedin.metadata.queue.QueueReceivedMessage;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.mxe.Topics;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Deserializer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class PgQueueMaePollerSourcesConfigurationTest {

  private ConfigurationProvider configurationProvider;
  private PostgresSqlSetupProperties postgresSqlSetupProperties;
  private PgQueueMaePollerSourcesConfiguration configuration;

  @BeforeMethod
  public void setUp() {
    configurationProvider = mock(ConfigurationProvider.class);
    MaeConsumerConfiguration.PgQueuePoll poll = new MaeConsumerConfiguration.PgQueuePoll();
    poll.setUsageEventsMaxBatch(200);
    poll.setUsageEventsEmptyPollSleepMillis(5000L);
    poll.setMetadataChangeLogMaxBatch(50);
    poll.setMetadataChangeLogEmptyPollSleepMillis(5000L);
    MaeConsumerConfiguration maeConsumer = new MaeConsumerConfiguration();
    maeConsumer.setPgQueue(poll);
    when(configurationProvider.getMaeConsumer()).thenReturn(maeConsumer);
    postgresSqlSetupProperties = samplePostgresPollConfig();
    configuration =
        new PgQueueMaePollerSourcesConfiguration(configurationProvider, postgresSqlSetupProperties);
  }

  @AfterMethod(alwaysRun = true)
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void pgQueueUsageSource_registersSinglePoller() {
    DataHubUsageEventsProcessor processor = mock(DataHubUsageEventsProcessor.class);

    PgQueuePollerSource source =
        configuration.pgQueueUsageSource(processor, "usage-group", Topics.DATAHUB_USAGE_EVENT);

    List<PgQueuePollerRegistration> registrations =
        source.registrations().collect(Collectors.toList());

    assertEquals(registrations.size(), 1);
    PgQueuePollerRegistration reg = registrations.get(0);
    assertEquals(reg.consumerGroupId(), "usage-group");
    assertEquals(reg.topicNames(), List.of(Topics.DATAHUB_USAGE_EVENT));
    assertEquals(reg.maxBatch(), 200);
    assertNotNull(reg.handler());
  }

  @Test
  public void pgQueueMclHookSources_nonBatchMode() {
    MetadataChangeLogHook hook = mock(MetadataChangeLogHook.class);
    when(hook.isEnabled()).thenReturn(true);
    when(hook.getConsumerGroupSuffix()).thenReturn("hooks");
    when(hook.executionOrder()).thenReturn(1);

    stubMclKafkaConfig();
    OperationContext operationContext = mock(OperationContext.class);

    PgQueuePollerSource source =
        configuration.pgQueueMclHookSources(
            List.of(hook),
            new ObjectMapper(),
            operationContext,
            new InboundContextResolver(Collections.emptyList()),
            "mae-group",
            Topics.METADATA_CHANGE_LOG_VERSIONED,
            Topics.METADATA_CHANGE_LOG_TIMESERIES);

    List<PgQueuePollerRegistration> registrations =
        source.registrations().collect(Collectors.toList());

    assertEquals(registrations.size(), 1);
    PgQueuePollerRegistration reg = registrations.get(0);
    assertEquals(reg.consumerGroupId(), "mae-group-hooks");
    assertEquals(
        reg.topicNames(),
        List.of(Topics.METADATA_CHANGE_LOG_VERSIONED, Topics.METADATA_CHANGE_LOG_TIMESERIES));
    assertEquals(reg.batchPolicy(), null);
    assertEquals(reg.flushHandler(), null);
    assertNotNull(reg.handler());
  }

  @Test
  public void pgQueueMclHookSources_batchModeUsesAccumulationPolicy() {
    MetadataChangeLogHook hook = mock(MetadataChangeLogHook.class);
    when(hook.isEnabled()).thenReturn(true);
    when(hook.getConsumerGroupSuffix()).thenReturn("");
    when(hook.executionOrder()).thenReturn(0);

    MetadataChangeLogConfig.BatchConfig batch =
        MetadataChangeLogConfig.BatchConfig.builder()
            .enabled(true)
            .maxMessages(25)
            .size(2048)
            .maxAgeMs(250L)
            .build();
    stubMclConfiguration(true, batch);

    PgQueuePollerSource source =
        configuration.pgQueueMclHookSources(
            List.of(hook),
            new ObjectMapper(),
            mock(OperationContext.class),
            new InboundContextResolver(Collections.emptyList()),
            "generic-mae",
            "mcl-versioned",
            "mcl-timeseries");

    PgQueuePollerRegistration reg = source.registrations().collect(Collectors.toList()).get(0);
    assertEquals(reg.consumerGroupId(), "generic-mae");
    PgQueueBatchPolicy policy = reg.batchPolicy();
    assertNotNull(policy);
    assertEquals(policy.maxMessages(), 25);
    assertEquals(policy.maxBytes(), 2048L);
    assertEquals(policy.maxAgeMs(), 250L);
    assertNotNull(reg.flushHandler());
  }

  @Test
  public void pgQueueMclHookSources_batchFlushHandlerInvokesHooks() throws Exception {
    MetadataChangeLogHook hook = enabledHook();

    BatchFlush flushed = flushOneThroughBatchHandler(hook, mock(MetadataChangeLog.class));

    verify(hook).invokeBatch(any(OperationContext.class), any());
    verify(flushed.store())
        .commitForGroup(eq("mae-batch"), eq(List.of(flushed.msg().handle())), eq(true));
  }

  @Test
  public void pgQueueMclHookSources_batchFlushHandlerKeepsSnapshotEventsFromHooksThatDoNotOptIn()
      throws Exception {
    MetadataChangeLogHook hook = enabledHook();
    Urn snapshotUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");
    MetadataChangeLog mcl =
        new MetadataChangeLog()
            .setEntityType("dataset")
            .setEntityUrn(snapshotUrn)
            .setAspectName("datasetProperties")
            .setChangeType(ChangeType.UPSERT)
            .setSystemMetadata(VersionSnapshotMarker.mark(new SystemMetadata(), snapshotUrn));

    BatchFlush flushed = flushOneThroughBatchHandler(hook, mcl);

    verify(hook, never()).invokeBatch(any(OperationContext.class), any());
    verify(flushed.store())
        .commitForGroup(eq("mae-batch"), eq(List.of(flushed.msg().handle())), eq(true));
  }

  private static MetadataChangeLogHook enabledHook() {
    MetadataChangeLogHook hook = mock(MetadataChangeLogHook.class);
    when(hook.isEnabled()).thenReturn(true);
    when(hook.getConsumerGroupSuffix()).thenReturn("");
    when(hook.executionOrder()).thenReturn(0);
    return hook;
  }

  private record BatchFlush(MetadataQueueStore store, QueueReceivedMessage msg) {}

  /** Registers {@code hook} in batch mode and flushes one message that decodes to {@code mcl}. */
  private BatchFlush flushOneThroughBatchHandler(MetadataChangeLogHook hook, MetadataChangeLog mcl)
      throws Exception {
    MetadataChangeLogConfig.BatchConfig batch =
        MetadataChangeLogConfig.BatchConfig.builder()
            .enabled(true)
            .maxMessages(500)
            .size(1048576)
            .maxAgeMs(1000L)
            .build();
    stubMclConfiguration(true, batch);

    MetadataQueueStore store = mock(MetadataQueueStore.class);
    @SuppressWarnings("unchecked")
    Deserializer<GenericRecord> deserializer = mock(Deserializer.class);
    GenericRecord record = mock(GenericRecord.class);
    when(deserializer.deserialize(anyString(), any(byte[].class))).thenReturn(record);

    PgQueuePollerRegistration reg =
        configuration
            .pgQueueMclHookSources(
                List.of(hook),
                new ObjectMapper(),
                TestOperationContexts.systemContextNoValidate(),
                new InboundContextResolver(Collections.emptyList()),
                "mae-batch",
                Topics.METADATA_CHANGE_LOG_VERSIONED,
                Topics.METADATA_CHANGE_LOG_TIMESERIES)
            .registrations()
            .findFirst()
            .orElseThrow();

    QueueReceivedMessage msg = sampleMessage();
    PgQueuePollContext ctx =
        new PgQueuePollContext(store, "mae-batch", Duration.ofSeconds(30), deserializer);
    try (var eventUtils = mockStatic(EventUtils.class)) {
      eventUtils.when(() -> EventUtils.avroToPegasusMCL(any())).thenReturn(mcl);
      reg.flushHandler().flush(Topics.METADATA_CHANGE_LOG_VERSIONED, List.of(msg), ctx);
    }
    return new BatchFlush(store, msg);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void pgQueueMclHookSources_batchFlushSkipsRetiredNamesAndCommits(
      UnknownDataHandlingModes.Mode mode) throws Exception {
    mode.use();
    MetadataChangeLogHook hook = mock(MetadataChangeLogHook.class);
    when(hook.isEnabled()).thenReturn(true);
    when(hook.getConsumerGroupSuffix()).thenReturn("");
    when(hook.executionOrder()).thenReturn(0);
    stubMclConfiguration(
        true,
        MetadataChangeLogConfig.BatchConfig.builder()
            .enabled(true)
            .maxMessages(500)
            .size(1048576)
            .maxAgeMs(1000L)
            .build());

    MetadataQueueStore store = mock(MetadataQueueStore.class);
    @SuppressWarnings("unchecked")
    Deserializer<GenericRecord> deserializer = mock(Deserializer.class);
    when(deserializer.deserialize(anyString(), any(byte[].class)))
        .thenReturn(mock(GenericRecord.class));
    MetricUtils metricUtils = mock(MetricUtils.class);
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    OperationContext systemContext =
        spy(
            TestOperationContexts.Builder.builder()
                .entityRegistrySupplier(() -> registry)
                .buildSystemContext());
    when(systemContext.getMetricUtils()).thenReturn(Optional.of(metricUtils));

    PgQueuePollerRegistration reg =
        configuration
            .pgQueueMclHookSources(
                List.of(hook),
                new ObjectMapper(),
                systemContext,
                new InboundContextResolver(Collections.emptyList()),
                "mae-batch",
                Topics.METADATA_CHANGE_LOG_VERSIONED,
                Topics.METADATA_CHANGE_LOG_TIMESERIES)
            .registrations()
            .findFirst()
            .orElseThrow();

    MetadataChangeLog retired = new MetadataChangeLog();
    retired.setEntityType(RetiredNamesForTests.RETIRED_ASPECT_ENTITY_TYPE);
    retired.setAspectName(RetiredNamesForTests.RETIRED_ASPECT);
    retired.setChangeType(ChangeType.UPSERT);
    retired.setEntityUrn(Urn.createFromString(RetiredNamesForTests.DATASET_URN));
    retired.setSystemMetadata(new SystemMetadata());
    QueueReceivedMessage msg = sampleMessage();
    PgQueuePollContext ctx =
        new PgQueuePollContext(store, "mae-batch", Duration.ofSeconds(30), deserializer);

    try (var eventUtils = mockStatic(EventUtils.class)) {
      eventUtils.when(() -> EventUtils.avroToPegasusMCL(any())).thenReturn(retired);
      reg.flushHandler().flush(Topics.METADATA_CHANGE_LOG_VERSIONED, List.of(msg), ctx);
    }

    verify(hook, never()).invokeBatch(any(OperationContext.class), any());
    verify(store).commitForGroup(eq("mae-batch"), eq(List.of(msg.handle())), eq(true));
    verify(metricUtils).increment(MCLKafkaListener.class, UnknownDataGuard.SKIPPED_METRIC, 1);
  }

  @Test
  public void isMclBatchEnabled_falseWhenConfigMissing() {
    ConfigurationProvider provider = mock(ConfigurationProvider.class);
    when(provider.getMetadataChangeLog()).thenReturn(null);

    assertFalse(PgQueueMaePollerSourcesConfiguration.isMclBatchEnabled(provider));
  }

  @Test
  public void pgQueueUsageSource_handlerInvokesProcessorAndCommits() throws Exception {
    DataHubUsageEventsProcessor processor = mock(DataHubUsageEventsProcessor.class);
    MetadataQueueStore store = mock(MetadataQueueStore.class);
    PgQueuePollerRegistration reg =
        configuration
            .pgQueueUsageSource(processor, "usage-group", Topics.DATAHUB_USAGE_EVENT)
            .registrations()
            .findFirst()
            .orElseThrow();

    QueueReceivedMessage msg = sampleMessage();
    PgQueuePollContext ctx =
        new PgQueuePollContext(store, "usage-group", Duration.ofSeconds(30), null);
    reg.handler().handleBatch(Topics.DATAHUB_USAGE_EVENT, List.of(msg), ctx);

    verify(processor).consume(eq(Topics.DATAHUB_USAGE_EVENT), eq(List.of(msg)));
    verify(store).commitForGroup(eq("usage-group"), eq(List.of(msg.handle())), eq(true));
  }

  @Test
  public void pgQueueMclHookSources_handlerDecodesAndAccepts() throws Exception {
    MetadataChangeLogHook hook = mock(MetadataChangeLogHook.class);
    when(hook.isEnabled()).thenReturn(true);
    when(hook.getConsumerGroupSuffix()).thenReturn("");
    when(hook.executionOrder()).thenReturn(0);

    stubMclConfiguration(false, null);
    MetadataQueueStore store = mock(MetadataQueueStore.class);
    @SuppressWarnings("unchecked")
    Deserializer<GenericRecord> deserializer = mock(Deserializer.class);
    GenericRecord record = mock(GenericRecord.class);
    when(deserializer.deserialize(anyString(), any(byte[].class))).thenReturn(record);

    PgQueuePollerRegistration reg =
        configuration
            .pgQueueMclHookSources(
                List.of(hook),
                new ObjectMapper(),
                mock(OperationContext.class),
                new InboundContextResolver(Collections.emptyList()),
                "mae-group",
                Topics.METADATA_CHANGE_LOG_VERSIONED,
                Topics.METADATA_CHANGE_LOG_TIMESERIES)
            .registrations()
            .findFirst()
            .orElseThrow();

    QueueReceivedMessage msg = sampleMessage();
    PgQueuePollContext ctx =
        new PgQueuePollContext(store, "mae-group", Duration.ofSeconds(30), deserializer);
    reg.handler().handleBatch(Topics.METADATA_CHANGE_LOG_VERSIONED, List.of(msg), ctx);

    verify(store).commitForGroup(eq("mae-group"), eq(List.of(msg.handle())), eq(true));
  }

  @Test
  public void isMclBatchEnabled_trueWhenBatchEnabled() {
    MetadataChangeLogConfig.BatchConfig batch =
        MetadataChangeLogConfig.BatchConfig.builder().enabled(true).build();
    ConfigurationProvider provider = stubMclConfigurationProvider(true, batch);

    assertTrue(PgQueueMaePollerSourcesConfiguration.isMclBatchEnabled(provider));
  }

  private void stubMclKafkaConfig() {
    stubMclConfiguration(false, null);
  }

  private void stubMclConfiguration(
      boolean batchEnabled, MetadataChangeLogConfig.BatchConfig batch) {
    MetadataChangeLogConfig mcl = mock(MetadataChangeLogConfig.class);
    MetadataChangeLogConfig.ConsumerBatchConfig consumerBatch =
        mock(MetadataChangeLogConfig.ConsumerBatchConfig.class);
    MetadataChangeLogConfig.BatchConfig batchConfig =
        batch != null ? batch : mock(MetadataChangeLogConfig.BatchConfig.class);
    when(mcl.getConsumer()).thenReturn(consumerBatch);
    when(consumerBatch.getBatch()).thenReturn(batchConfig);
    if (batch == null) {
      when(batchConfig.isEnabled()).thenReturn(batchEnabled);
    }

    KafkaConfiguration kafka = mock(KafkaConfiguration.class);
    ConsumerConfiguration consumer = mock(ConsumerConfiguration.class);
    ConsumerConfiguration.ConsumerOptions mclConsumer =
        mock(ConsumerConfiguration.ConsumerOptions.class);
    when(kafka.getConsumer()).thenReturn(consumer);
    when(consumer.getMcl()).thenReturn(mclConsumer);
    when(mclConsumer.isFineGrainedLoggingEnabled()).thenReturn(false);
    when(mclConsumer.getAspectsToDrop()).thenReturn("");

    when(configurationProvider.getMetadataChangeLog()).thenReturn(mcl);
    when(configurationProvider.getKafka()).thenReturn(kafka);
  }

  private static ConfigurationProvider stubMclConfigurationProvider(
      boolean batchEnabled, MetadataChangeLogConfig.BatchConfig batch) {
    ConfigurationProvider provider = mock(ConfigurationProvider.class);
    MetadataChangeLogConfig mcl = mock(MetadataChangeLogConfig.class);
    MetadataChangeLogConfig.ConsumerBatchConfig consumerBatch =
        mock(MetadataChangeLogConfig.ConsumerBatchConfig.class);
    MetadataChangeLogConfig.BatchConfig batchConfig =
        batch != null ? batch : mock(MetadataChangeLogConfig.BatchConfig.class);
    when(mcl.getConsumer()).thenReturn(consumerBatch);
    when(consumerBatch.getBatch()).thenReturn(batchConfig);
    if (batch == null) {
      when(batchConfig.isEnabled()).thenReturn(batchEnabled);
    }

    KafkaConfiguration kafka = mock(KafkaConfiguration.class);
    ConsumerConfiguration consumer = mock(ConsumerConfiguration.class);
    ConsumerConfiguration.ConsumerOptions mclConsumer =
        mock(ConsumerConfiguration.ConsumerOptions.class);
    when(kafka.getConsumer()).thenReturn(consumer);
    when(consumer.getMcl()).thenReturn(mclConsumer);
    when(mclConsumer.isFineGrainedLoggingEnabled()).thenReturn(false);
    when(mclConsumer.getAspectsToDrop()).thenReturn("");

    when(provider.getMetadataChangeLog()).thenReturn(mcl);
    when(provider.getKafka()).thenReturn(kafka);
    return provider;
  }

  private static PostgresSqlSetupProperties samplePostgresPollConfig() {
    PostgresSqlSetupProperties properties = new PostgresSqlSetupProperties();
    PostgresSqlSetupProperties.PgQueue.ConsumerPoll consumerPoll =
        new PostgresSqlSetupProperties.PgQueue.ConsumerPoll();
    consumerPoll.setEmptyPollSleepMinMillis(1000L);
    consumerPoll.setMissingTopicSleepMillis(500L);
    consumerPoll.setErrorRecoverySleepMillis(1000L);
    properties.getPgQueue().setConsumerPoll(consumerPoll);
    return properties;
  }

  private static QueueReceivedMessage sampleMessage() {
    QueueMessageHandle handle = new QueueMessageHandle(1L, Instant.EPOCH, 0, 0, 1L);
    return new QueueReceivedMessage(
        handle,
        0,
        new byte[] {1, 2, 3},
        Optional.empty(),
        PgQueuePayloadCompression.NONE,
        List.of(),
        "key",
        "owner");
  }
}
