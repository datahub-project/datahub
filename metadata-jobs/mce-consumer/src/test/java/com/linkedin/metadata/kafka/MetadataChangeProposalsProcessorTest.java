package com.linkedin.metadata.kafka;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.client.EntityClientConfig;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.EventUtils;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.client.SystemJavaEntityClient;
import com.linkedin.metadata.config.cache.client.EntityClientCacheConfig;
import com.linkedin.metadata.dao.throttle.ThrottleSensor;
import com.linkedin.metadata.entity.DeleteEntityService;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.kafka.context.inbound.InboundContextResolver;
import com.linkedin.metadata.kafka.pause.ConsumerPauseSupport;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.LineageSearchService;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.client.CachingEntitySearchService;
import com.linkedin.metadata.service.RollbackService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.mxe.Topics;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class MetadataChangeProposalsProcessorTest {

  private SystemEntityClient entityClient;

  private MetadataChangeProposalsProcessor processor;

  private OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();

  @Mock private EntityService<?> mockEntityService;

  @Mock private DeleteEntityService mockDeleteEntityService;

  @Mock private EntitySearchService mockEntitySearchService;

  @Mock private CachingEntitySearchService mockCachingEntitySearchService;

  @Mock private SearchService mockSearchService;

  @Mock private LineageSearchService mockLineageSearchService;

  @Mock private TimeseriesAspectService mockTimeseriesAspectService;

  @Mock private RollbackService mockRollbackService;

  @Mock private EventProducer mockKafkaProducer;

  @Mock private ThrottleSensor mockKafkaThrottle;

  @Mock private ConsumerPauseSupport mockConsumerPauseSupport;

  @Mock private ConfigurationProvider mockProvider;

  @Mock private ConsumerRecord<String, GenericRecord> mockConsumerRecord;

  @Mock private GenericRecord mockRecord;

  @Mock private Span mockSpan;

  private MetricUtils metricUtils;

  private AutoCloseable mocks;

  private MockedStatic<Span> spanMock;
  private MockedStatic<EventUtils> eventUtilsMock;

  @BeforeMethod
  public void setup() {
    mocks = MockitoAnnotations.openMocks(this);

    metricUtils = MetricUtils.builder().registry(new SimpleMeterRegistry()).build();
    opContext =
        opContext.toBuilder()
            .systemTelemetryContext(
                SystemTelemetryContext.builder()
                    .metricUtils(metricUtils)
                    .tracer(mock(Tracer.class, Mockito.RETURNS_DEEP_STUBS))
                    .build())
            .build(opContext.getSystemActorContext().getAuthentication(), false);

    entityClient =
        new SystemJavaEntityClient(
            mockEntityService,
            mockDeleteEntityService,
            mockEntitySearchService,
            mockCachingEntitySearchService,
            mockSearchService,
            mockLineageSearchService,
            mockTimeseriesAspectService,
            mockRollbackService,
            mockKafkaProducer,
            new EntityClientCacheConfig(),
            EntityClientConfig.builder().build(),
            null);

    // Setup the processor
    MetadataChangeProposalConsumer mcpConsumer =
        new MetadataChangeProposalConsumer(
            opContext,
            entityClient,
            mockKafkaProducer,
            new InboundContextResolver(Collections.emptyList()));
    processor =
        new MetadataChangeProposalsProcessor(
            mockKafkaThrottle, mockProvider, mockConsumerPauseSupport, mcpConsumer);

    // Set the mceConsumerGroupId field via reflection
    try {
      java.lang.reflect.Field field =
          MetadataChangeProposalsProcessor.class.getDeclaredField("mceConsumerGroupId");
      field.setAccessible(true);
      field.set(processor, "MetadataChangeProposal-Consumer");
    } catch (Exception e) {
      throw new RuntimeException("Failed to set mceConsumerGroupId field", e);
    }

    // Setup mocks for static methods
    spanMock = mockStatic(Span.class);
    spanMock.when(Span::current).thenReturn(mockSpan);

    eventUtilsMock = mockStatic(EventUtils.class);

    // Setup consumer record mock
    when(mockConsumerRecord.value()).thenReturn(mockRecord);
    when(mockConsumerRecord.key()).thenReturn("test-key"); // doesn't matter for test
    when(mockConsumerRecord.topic()).thenReturn(Topics.METADATA_CHANGE_PROPOSAL);
    when(mockConsumerRecord.partition()).thenReturn(0);
    when(mockConsumerRecord.offset()).thenReturn(0L);
    when(mockConsumerRecord.timestamp()).thenReturn(System.currentTimeMillis());
    when(mockConsumerRecord.serializedValueSize()).thenReturn(100);
  }

  @AfterMethod
  public void tearDown() throws Exception {
    // Close static mocks first
    if (spanMock != null) {
      spanMock.close();
      spanMock = null; // Set to null after closing
    }

    if (eventUtilsMock != null) {
      eventUtilsMock.close();
      eventUtilsMock = null; // Set to null after closing
    }

    // Then close other mocks
    if (mocks != null) {
      mocks.close();
      mocks = null; // Set to null after closing
    }

    MDC.clear();
  }

  @Test
  public void testDeserializationFailure() throws Exception {
    // Mock conversion from Avro to throw IOException
    IOException deserializationException = new IOException("Failed to deserialize Avro record");
    eventUtilsMock
        .when(() -> EventUtils.avroToPegasusMCP(mockRecord))
        .thenThrow(deserializationException);

    // Execute test
    processor.consume(mockConsumerRecord);

    // Verify that kafkaProducer was not called (since we can't forward properly)
    verify(mockKafkaProducer, never()).produceFailedMetadataChangeProposal(any(), any(), any());
  }

  @Test
  public void testValidationFailureWithUrnValidationException() throws Exception {
    // Create a MCP that will fail with a specific validation exception
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    // Invalid URN to trigger validation
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test,invalid)");
    mcp.setEntityUrn(entityUrn);
    mcp.setEntityType("dataset");
    mcp.setAspectName("status");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));

    // Mock conversion from Avro to Pegasus MCP
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    // Execute test: the urn fails when the proposal is built, before anything is written
    processor.consume(mockConsumerRecord);
    verify(mockEntityService, never()).ingestProposal(any(), any(AspectsBatch.class), anyBoolean());

    ArgumentCaptor<Throwable> exceptionCaptor = ArgumentCaptor.forClass(Throwable.class);
    verify(mockKafkaProducer)
        .produceFailedMetadataChangeProposal(
            eq(opContext), eq(List.of(mcp)), exceptionCaptor.capture());

    // Verify kafkaProducer was called to produce the failed MCP
    verify(mockKafkaProducer, times(1))
        .produceFailedMetadataChangeProposal(eq(opContext), eq(List.of(mcp)), any(Throwable.class));

    // Verify error handling
    Throwable validationException = exceptionCaptor.getValue();
    assertTrue(validationException instanceof IllegalArgumentException);
    assertTrue(validationException.getMessage().contains(entityUrn.toString()));
    verify(mockSpan).recordException(validationException);
    verify(mockSpan).setStatus(StatusCode.ERROR, validationException.getMessage());
  }

  @Test
  public void testValidationFailureWithEntityValidationException() throws Exception {
    // Create a MCP that will fail with a specific validation exception
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    mcp.setEntityUrn(entityUrn);
    mcp.setEntityType("FOOBAR"); // Invalid entity type
    mcp.setAspectName("status");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));

    // Mock conversion from Avro to Pegasus MCP
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    // Execute test
    processor.consume(mockConsumerRecord);

    ArgumentCaptor<Throwable> exceptionCaptor = ArgumentCaptor.forClass(Throwable.class);
    verify(mockKafkaProducer)
        .produceFailedMetadataChangeProposal(
            eq(opContext), eq(List.of(mcp)), exceptionCaptor.capture());

    // Verify kafkaProducer was called to produce the failed MCP
    verify(mockKafkaProducer, times(1))
        .produceFailedMetadataChangeProposal(eq(opContext), eq(List.of(mcp)), any(Throwable.class));

    // Verify error handling
    Throwable validationException = exceptionCaptor.getValue();
    verify(mockSpan).recordException(validationException);
    verify(mockSpan)
        .setStatus(
            StatusCode.ERROR, "URN entity type does not match MCP entity type. dataset != FOOBAR");
  }

  @Test
  public void testValidationFailureWithAspectValidationException() throws Exception {
    // Create a MCP that will fail with a specific validation exception
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    mcp.setEntityUrn(entityUrn);
    mcp.setEntityType("dataset");
    mcp.setAspectName("INVALID"); // Invalid aspect
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));

    // Mock conversion from Avro to Pegasus MCP
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    // Execute test
    processor.consume(mockConsumerRecord);

    ArgumentCaptor<Throwable> exceptionCaptor = ArgumentCaptor.forClass(Throwable.class);
    verify(mockKafkaProducer)
        .produceFailedMetadataChangeProposal(
            eq(opContext), eq(List.of(mcp)), exceptionCaptor.capture());

    // Verify kafkaProducer was called to produce the failed MCP
    verify(mockKafkaProducer, times(1))
        .produceFailedMetadataChangeProposal(eq(opContext), eq(List.of(mcp)), any(Throwable.class));

    // Verify error handling
    Throwable validationException = exceptionCaptor.getValue();
    verify(mockSpan).recordException(validationException);
    verify(mockSpan).setStatus(StatusCode.ERROR, "Unknown aspect INVALID for entity dataset");
  }

  @Test
  public void testFailureLogIdentifiesTheProposalWithoutTheRecord() throws Exception {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    mcp.setEntityUrn(entityUrn);
    mcp.setEntityType("dataset");
    mcp.setAspectName("INVALID");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
    when(mockRecord.toString()).thenReturn("aspect-content");
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    Logger logger = (Logger) LoggerFactory.getLogger(MetadataChangeProposalConsumer.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      processor.consume(mockConsumerRecord);
    } finally {
      logger.detachAppender(appender);
    }

    String errors =
        appender.list.stream()
            .filter(event -> event.getLevel() == Level.ERROR)
            .map(ILoggingEvent::getFormattedMessage)
            .collect(Collectors.joining("\n"));
    assertTrue(errors.contains(entityUrn.toString()), errors);
    assertFalse(errors.contains("aspect-content"), errors);
  }

  @Test
  public void testMalformedUrnIsLoggedAndSentToFailureTopic() throws Exception {
    MetadataChangeProposal mcp = createSimpleMCP();
    MetadataChangeProposal malformed = new MetadataChangeProposal(mcp.data().copy());
    malformed.data().put("entityUrn", "not-a-urn");
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(malformed);

    Logger logger = (Logger) LoggerFactory.getLogger(MetadataChangeProposalConsumer.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      processor.consume(mockConsumerRecord);
    } finally {
      logger.detachAppender(appender);
    }

    assertTrue(
        appender.list.stream()
            .filter(event -> event.getLevel() == Level.ERROR)
            .anyMatch(event -> event.getFormattedMessage().contains("urn=not-a-urn")));
    verify(mockKafkaProducer)
        .produceFailedMetadataChangeProposal(
            eq(opContext), eq(List.of(malformed)), any(Throwable.class));
  }

  @Test
  public void testSuccess() {
    // Create a successful MCP
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    mcp.setEntityUrn(entityUrn);
    mcp.setEntityType("dataset");
    mcp.setAspectName("status");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));

    // Mock conversion from Avro to Pegasus MCP
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    // Execute test
    processor.consume(mockConsumerRecord);

    verify(mockEntityService).ingestProposal(eq(opContext), any(AspectsBatch.class), eq(false));
  }

  @Test
  public void testSnapshotMarkersFromTheTopicAreStripped() throws Exception {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test~1,PROD)");
    mcp.setEntityUrn(entityUrn);
    mcp.setEntityType("dataset");
    mcp.setAspectName("status");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
    SystemMetadata systemMetadata = VersionSnapshotMarker.mark(new SystemMetadata(), entityUrn);
    systemMetadata.getProperties().put(VersionSnapshotMarker.HEAD_KEY, "urn:li:dataset:head");
    mcp.setSystemMetadata(systemMetadata);

    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    processor.consume(mockConsumerRecord);

    assertFalse(VersionSnapshotMarker.hasMarker(mcp.getSystemMetadata()));
    assertFalse(
        mcp.getSystemMetadata().getProperties().containsKey(VersionSnapshotMarker.HEAD_KEY));
    verify(mockEntityService).ingestProposal(eq(opContext), any(), eq(false));
  }

  @Test
  public void testMicrometerKafkaQueueTimeMetric() throws Exception {
    MeterRegistry meterRegistry = metricUtils.getRegistry();

    // Set timestamp to simulate queue time
    long messageTimestamp = System.currentTimeMillis() - 3000; // 3 seconds ago
    when(mockConsumerRecord.timestamp()).thenReturn(messageTimestamp);
    when(mockConsumerRecord.topic()).thenReturn("MetadataChangeProposal_v1");

    // Create MCP
    MetadataChangeProposal mcp = createSimpleMCP();
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    // Execute
    processor.consume(mockConsumerRecord);

    // Verify timer was recorded
    Timer timer =
        meterRegistry.timer(
            MetricUtils.MESSAGING_QUEUE_TIME,
            MetricUtils.MESSAGING_SYSTEM,
            MetricUtils.MESSAGING_SYSTEM_KAFKA,
            MetricUtils.MESSAGING_TOPIC,
            "MetadataChangeProposal_v1",
            MetricUtils.MESSAGING_CONSUMER_GROUP,
            "MetadataChangeProposal-Consumer");

    assertNotNull(timer);
    assertEquals(timer.count(), 1);
    assertTrue(timer.totalTime(TimeUnit.MILLISECONDS) >= 2500); // At least 2.5 seconds
    assertTrue(timer.totalTime(TimeUnit.MILLISECONDS) <= 3500); // At most 3.5 seconds

    // Verify successful processing
    verify(mockEntityService).ingestProposal(eq(opContext), any(), eq(false));
  }

  @Test
  public void testMicrometerKafkaQueueTimeWithDifferentTopics() throws Exception {
    MeterRegistry meterRegistry = metricUtils.getRegistry();

    // Create MCP
    MetadataChangeProposal mcp = createSimpleMCP();
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    // Test with first topic
    long now = System.currentTimeMillis();
    when(mockConsumerRecord.timestamp()).thenReturn(now - 2000);
    when(mockConsumerRecord.topic()).thenReturn("MetadataChangeProposal_v1");
    processor.consume(mockConsumerRecord);

    // Create second consumer record mock
    ConsumerRecord<String, GenericRecord> mockConsumerRecord2 = mock(ConsumerRecord.class);
    GenericRecord mockRecord2 = mock(GenericRecord.class);
    when(mockConsumerRecord2.value()).thenReturn(mockRecord2);
    when(mockConsumerRecord2.key()).thenReturn("test-key-2");
    when(mockConsumerRecord2.topic()).thenReturn("MetadataChangeProposal_Timeseries");
    when(mockConsumerRecord2.partition()).thenReturn(0);
    when(mockConsumerRecord2.offset()).thenReturn(1L);
    when(mockConsumerRecord2.timestamp()).thenReturn(now - 5000);
    when(mockConsumerRecord2.serializedValueSize()).thenReturn(100);

    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord2)).thenReturn(mcp);

    // Test with second topic
    processor.consume(mockConsumerRecord2);

    // Verify separate timers for different topics
    Timer timer1 =
        meterRegistry.timer(
            MetricUtils.MESSAGING_QUEUE_TIME,
            MetricUtils.MESSAGING_SYSTEM,
            MetricUtils.MESSAGING_SYSTEM_KAFKA,
            MetricUtils.MESSAGING_TOPIC,
            "MetadataChangeProposal_v1",
            MetricUtils.MESSAGING_CONSUMER_GROUP,
            "MetadataChangeProposal-Consumer");

    Timer timer2 =
        meterRegistry.timer(
            MetricUtils.MESSAGING_QUEUE_TIME,
            MetricUtils.MESSAGING_SYSTEM,
            MetricUtils.MESSAGING_SYSTEM_KAFKA,
            MetricUtils.MESSAGING_TOPIC,
            "MetadataChangeProposal_Timeseries",
            MetricUtils.MESSAGING_CONSUMER_GROUP,
            "MetadataChangeProposal-Consumer");

    assertEquals(timer1.count(), 1);
    assertEquals(timer2.count(), 1);

    // Verify different queue times
    assertTrue(timer1.totalTime(TimeUnit.MILLISECONDS) >= 1500);
    assertTrue(timer1.totalTime(TimeUnit.MILLISECONDS) <= 2500);

    assertTrue(timer2.totalTime(TimeUnit.MILLISECONDS) >= 4500);
    assertTrue(timer2.totalTime(TimeUnit.MILLISECONDS) <= 5500);
  }

  @Test
  public void testMicrometerMetricsWithProcessingFailure() throws Exception {
    MeterRegistry meterRegistry = metricUtils.getRegistry();

    // Create MCP that will fail
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)"));
    mcp.setEntityType("INVALID_TYPE"); // This will cause failure
    mcp.setAspectName("status");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));

    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    // Set timestamp
    long messageTimestamp = System.currentTimeMillis() - 4000; // 4 seconds ago
    when(mockConsumerRecord.timestamp()).thenReturn(messageTimestamp);
    when(mockConsumerRecord.topic()).thenReturn("MetadataChangeProposal_v1");

    // Execute
    processor.consume(mockConsumerRecord);

    // Verify timer was still recorded despite failure
    Timer timer =
        meterRegistry.timer(
            MetricUtils.MESSAGING_QUEUE_TIME,
            MetricUtils.MESSAGING_SYSTEM,
            MetricUtils.MESSAGING_SYSTEM_KAFKA,
            MetricUtils.MESSAGING_TOPIC,
            "MetadataChangeProposal_v1",
            MetricUtils.MESSAGING_CONSUMER_GROUP,
            "MetadataChangeProposal-Consumer");

    assertEquals(timer.count(), 1);
    assertTrue(timer.totalTime(TimeUnit.MILLISECONDS) >= 3500);
    assertTrue(timer.totalTime(TimeUnit.MILLISECONDS) <= 4500);

    // Verify failure handling was triggered
    verify(mockKafkaProducer)
        .produceFailedMetadataChangeProposal(eq(opContext), eq(List.of(mcp)), any(Throwable.class));
  }

  @Test
  public void testMicrometerMetricsAbsentWhenRegistryNotPresent() throws Exception {
    // Create MCP
    MetadataChangeProposal mcp = createSimpleMCP();
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    when(mockConsumerRecord.timestamp()).thenReturn(System.currentTimeMillis() - 1000);

    // Execute - should not throw exception
    processor.consume(mockConsumerRecord);

    // Verify processing completed successfully despite no registry
    verify(mockEntityService).ingestProposal(eq(opContext), any(), eq(false));
  }

  @Test
  public void testMicrometerKafkaQueueTimeAccuracy() throws Exception {
    MeterRegistry meterRegistry = metricUtils.getRegistry();

    // Create MCP
    MetadataChangeProposal mcp = createSimpleMCP();

    // Test multiple queue times
    long[] queueTimes = {100, 500, 1000, 2000, 5000}; // milliseconds

    for (int i = 0; i < queueTimes.length; i++) {
      // Create new consumer record for each test
      ConsumerRecord<String, GenericRecord> testRecord = mock(ConsumerRecord.class);
      GenericRecord testGenericRecord = mock(GenericRecord.class);
      when(testRecord.value()).thenReturn(testGenericRecord);
      when(testRecord.key()).thenReturn("test-key-" + i);
      when(testRecord.topic()).thenReturn("MetadataChangeProposal_v1");
      when(testRecord.partition()).thenReturn(0);
      when(testRecord.offset()).thenReturn((long) i);
      when(testRecord.timestamp()).thenReturn(System.currentTimeMillis() - queueTimes[i]);
      when(testRecord.serializedValueSize()).thenReturn(100);

      eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(testGenericRecord)).thenReturn(mcp);

      processor.consume(testRecord);
    }

    // Verify timer statistics
    Timer timer =
        meterRegistry.timer(
            MetricUtils.MESSAGING_QUEUE_TIME,
            MetricUtils.MESSAGING_SYSTEM,
            MetricUtils.MESSAGING_SYSTEM_KAFKA,
            MetricUtils.MESSAGING_TOPIC,
            "MetadataChangeProposal_v1",
            MetricUtils.MESSAGING_CONSUMER_GROUP,
            "MetadataChangeProposal-Consumer");

    assertEquals(timer.count(), queueTimes.length);

    // Verify mean is reasonable (should be around (100+500+1000+2000+5000)/5 = 1720ms)
    double mean = timer.mean(TimeUnit.MILLISECONDS);
    assertTrue(mean >= 1500);
    assertTrue(mean <= 2000);

    // Verify max recorded time
    assertTrue(timer.max(TimeUnit.MILLISECONDS) >= 4500);
    assertTrue(timer.max(TimeUnit.MILLISECONDS) <= 5500);
  }

  @Test
  public void testMetricsNotRecordedWhenMetricUtilsAbsent() throws Exception {
    // Create a new operation context without metric utils
    OperationContext opContextNoMetrics =
        TestOperationContexts.systemContextNoSearchAuthorization().toBuilder()
            .systemTelemetryContext(
                opContext.getSystemTelemetryContext().toBuilder().metricUtils(null).build())
            .build(opContext.getSystemActorContext().getAuthentication(), false);

    // Create a new processor with this context
    MetadataChangeProposalConsumer mcpConsumerNoMetrics =
        new MetadataChangeProposalConsumer(
            opContextNoMetrics,
            entityClient,
            mockKafkaProducer,
            new InboundContextResolver(Collections.emptyList()));
    MetadataChangeProposalsProcessor processorNoMetrics =
        new MetadataChangeProposalsProcessor(
            mockKafkaThrottle, mockProvider, mockConsumerPauseSupport, mcpConsumerNoMetrics);

    // Create MCP
    MetadataChangeProposal mcp = createSimpleMCP();
    eventUtilsMock.when(() -> EventUtils.avroToPegasusMCP(mockRecord)).thenReturn(mcp);

    when(mockConsumerRecord.timestamp()).thenReturn(System.currentTimeMillis() - 1000);

    // Execute - should not throw exception
    processorNoMetrics.consume(mockConsumerRecord);

    // Verify processing completed successfully
    verify(mockEntityService).ingestProposal(eq(opContextNoMetrics), any(), eq(false));
  }

  // Helper method
  private MetadataChangeProposal createSimpleMCP() {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,testDataset,PROD)"));
    mcp.setEntityType("dataset");
    mcp.setAspectName("status");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
    return mcp;
  }
}
