package com.linkedin.metadata.kafka.listener.mcl;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EventUtils;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.kafka.InboundMetadataEnvelope;
import com.linkedin.metadata.kafka.context.inbound.DefaultInboundBatchAffinityResolver;
import com.linkedin.metadata.kafka.context.inbound.InboundContextResolver;
import com.linkedin.metadata.kafka.hook.MetadataChangeLogHook;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.net.URISyntaxException;
import java.util.*;
import javax.annotation.Nonnull;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class MCLBatchKafkaListenerTest {

  private static final String TEST_ENTITY_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,test.dataset,PROD)";
  private static final String TEST_ASPECT_NAME = "datasetProperties";
  private static final String TEST_ENTITY_TYPE = "dataset";
  private static final String TEST_TOPIC = "MetadataChangeLog_v1";
  private static final String TEST_CONSUMER_GROUP = "mcl-batch-consumer-group";

  @Mock private MetricUtils metricUtils;

  private MCLBatchKafkaListener listener;
  private MetadataChangeLogHook mockHook1;
  private MetadataChangeLogHook mockHook2;
  private OperationContext systemOperationContext;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setUp() {
    MockitoAnnotations.openMocks(this);

    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    when(metricUtils.getRegistry()).thenReturn(meterRegistry);

    systemOperationContext =
        TestOperationContexts.Builder.builder()
            .systemTelemetryContextSupplier(
                () ->
                    SystemTelemetryContext.builder()
                        .tracer(SystemTelemetryContext.TEST.getTracer())
                        .metricUtils(metricUtils)
                        .build())
            .buildSystemContext();

    listener = new MCLBatchKafkaListener();

    mockHook1 = spy(new TestBatchHook("hook1"));
    mockHook2 = spy(new TestBatchHook("hook2"));

    Map<String, Set<String>> aspectsToDrop = new HashMap<>();
    aspectsToDrop.put("dataset", new HashSet<>(Arrays.asList("deprecation")));
    aspectsToDrop.put("*", new HashSet<>(Arrays.asList("status")));

    listener.init(
        systemOperationContext,
        TEST_CONSUMER_GROUP,
        Arrays.asList(mockHook1, mockHook2),
        false,
        aspectsToDrop,
        new InboundContextResolver(Collections.emptyList()),
        new DefaultInboundBatchAffinityResolver());
  }

  @Test
  public void testConsumeBatchInvokesHooksWithAllEvents() throws Exception {
    MetadataChangeLog mcl1 = createTestMCL("datasetProperties", ChangeType.UPSERT);
    MetadataChangeLog mcl2 = createTestMCL("ownership", ChangeType.UPSERT);

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(createMockConsumerRecord(0), createMockConsumerRecord(1));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils.when(() -> EventUtils.avroToPegasusMCL(any())).thenReturn(mcl1).thenReturn(mcl2);

      listener.consumeBatch(records);

      verify(mockHook1)
          .invokeBatch(any(OperationContext.class), argThat(events -> events.size() == 2));
      verify(mockHook2)
          .invokeBatch(any(OperationContext.class), argThat(events -> events.size() == 2));
    }
  }

  @Test
  public void testConsumeBatchHidesSnapshotEventsFromHooksThatDoNotOptIn() throws Exception {
    Urn snapshotUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test.dataset~1,PROD)");
    MetadataChangeLog live = createTestMCL("datasetProperties", ChangeType.UPSERT);
    MetadataChangeLog snapshot = createTestMCL("datasetProperties", ChangeType.UPSERT);
    snapshot.setEntityUrn(snapshotUrn);
    snapshot.setSystemMetadata(VersionSnapshotMarker.mark(new SystemMetadata(), snapshotUrn));

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(createMockConsumerRecord(0), createMockConsumerRecord(1));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenReturn(live)
          .thenReturn(snapshot);

      listener.consumeBatch(records);

      verify(mockHook1)
          .invokeBatch(
              any(OperationContext.class),
              argThat(events -> events.contains(live) && !events.contains(snapshot)));
      verify(mockHook2)
          .invokeBatch(
              any(OperationContext.class),
              argThat(events -> events.contains(live) && !events.contains(snapshot)));
    }
  }

  @Test
  public void testSingleEventPathSkipsSnapshotEventsForHooksThatDoNotOptIn() throws Exception {
    Urn snapshotUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test.dataset~1,PROD)");
    MetadataChangeLog snapshot = createTestMCL("datasetProperties", ChangeType.UPSERT);
    snapshot.setEntityUrn(snapshotUrn);
    snapshot.setSystemMetadata(VersionSnapshotMarker.mark(new SystemMetadata(), snapshotUrn));
    when(mockHook2.appliesToVersionSnapshots()).thenReturn(true);

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils.when(() -> EventUtils.avroToPegasusMCL(any())).thenReturn(snapshot);

      listener.consumeEnvelope(
          InboundMetadataEnvelope.fromKafka(createMockConsumerRecord(0), TEST_CONSUMER_GROUP));
    }

    verify(mockHook1, never()).invoke(any(OperationContext.class), any());
    verify(mockHook2).invoke(any(OperationContext.class), eq(snapshot));
  }

  @Test
  public void testConsumeBatchFiltersDroppedAspects() throws Exception {
    MetadataChangeLog kept = createTestMCL("datasetProperties", ChangeType.UPSERT);
    MetadataChangeLog dropped = createTestMCL("deprecation", ChangeType.UPSERT);

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(createMockConsumerRecord(0), createMockConsumerRecord(1));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenReturn(kept)
          .thenReturn(dropped);

      listener.consumeBatch(records);

      verify(mockHook1)
          .invokeBatch(
              any(OperationContext.class),
              argThat(
                  events -> {
                    List<MetadataChangeLog> list = new ArrayList<>(events);
                    return list.size() == 1
                        && "datasetProperties".equals(list.get(0).getAspectName());
                  }));
    }
  }

  @Test
  public void testConsumeBatchFiltersEntityTypesUnknownToRegistry() throws Exception {
    MetadataChangeLog keptFirst = createTestMCL("datasetProperties", ChangeType.UPSERT);
    MetadataChangeLog unknownEntity = createTestMCL("datasetProperties", ChangeType.UPSERT);
    unknownEntity.setEntityType("entityFromNewerBuild");
    MetadataChangeLog keptLast = createTestMCL("ownership", ChangeType.UPSERT);

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(
            createMockConsumerRecord(0), createMockConsumerRecord(1), createMockConsumerRecord(2));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenReturn(keptFirst)
          .thenReturn(unknownEntity)
          .thenReturn(keptLast);

      listener.consumeBatch(records);

      verify(mockHook1)
          .invokeBatch(
              any(OperationContext.class),
              argThat(
                  events ->
                      events.size() == 2
                          && events.contains(keptFirst)
                          && events.contains(keptLast)
                          && !events.contains(unknownEntity)));
    }
  }

  @Test
  public void testConsumeBatchSkipsAnUnknownEventWithAMalformedUrnAndKeepsTheRest()
      throws Exception {
    // An unknown entity type whose urn can't be parsed is skipped on its own; logging the skip must
    // not read the urn, which would throw out of the batch and lose the events polled with it.
    MetadataChangeLog keptFirst = createTestMCL("datasetProperties", ChangeType.UPSERT);
    // Raw data, as Kafka delivers it: the urn setter would cache a parsed urn.
    MetadataChangeLog malformed = new MetadataChangeLog();
    malformed.data().put("entityUrn", "urn:li:entityFromNewerBuild:(unbalanced");
    malformed.setEntityType("entityFromNewerBuild");
    malformed.setAspectName("datasetProperties");
    malformed.setChangeType(ChangeType.UPSERT);
    malformed.setSystemMetadata(SystemMetadataUtils.createDefaultSystemMetadata());
    MetadataChangeLog keptLast = createTestMCL("ownership", ChangeType.UPSERT);

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(
            createMockConsumerRecord(0), createMockConsumerRecord(1), createMockConsumerRecord(2));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenReturn(keptFirst)
          .thenReturn(malformed)
          .thenReturn(keptLast);

      listener.consumeBatch(records);

      verify(mockHook1)
          .invokeBatch(
              any(OperationContext.class),
              argThat(
                  events ->
                      events.size() == 2
                          && events.contains(keptFirst)
                          && events.contains(keptLast)));
    }
  }

  @Test
  public void testConsumeBatchFiltersWildcardDroppedAspects() throws Exception {
    MetadataChangeLog kept = createTestMCL("datasetProperties", ChangeType.UPSERT);
    MetadataChangeLog dropped = createTestMCL("status", ChangeType.UPSERT);
    dropped.setEntityType("chart");

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(createMockConsumerRecord(0), createMockConsumerRecord(1));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenReturn(kept)
          .thenReturn(dropped);

      listener.consumeBatch(records);

      verify(mockHook1)
          .invokeBatch(any(OperationContext.class), argThat(events -> events.size() == 1));
    }
  }

  @Test
  public void testConsumeBatchHandlesDeserializationError() throws Exception {
    MetadataChangeLog validMcl = createTestMCL("datasetProperties", ChangeType.UPSERT);

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(createMockConsumerRecord(0), createMockConsumerRecord(1));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenThrow(new IOException("bad record"))
          .thenReturn(validMcl);

      listener.consumeBatch(records);

      verify(mockHook1)
          .invokeBatch(any(OperationContext.class), argThat(events -> events.size() == 1));
    }
  }

  @Test
  public void testConsumeBatchAllDeserializationErrorsSkipsHooks() throws Exception {
    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(createMockConsumerRecord(0), createMockConsumerRecord(1));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenThrow(new IOException("bad record"));

      listener.consumeBatch(records);

      verify(mockHook1, never()).invokeBatch(any(OperationContext.class), any());
      verify(mockHook2, never()).invokeBatch(any(OperationContext.class), any());
    }
  }

  @Test
  public void testConsumeBatchEmptyListSkipsHooks() throws Exception {
    listener.consumeBatch(Collections.emptyList());

    verify(mockHook1, never()).invokeBatch(any(OperationContext.class), any());
    verify(mockHook2, never()).invokeBatch(any(OperationContext.class), any());
  }

  @Test
  public void testConsumeBatchHookFailureContinuesToNextHook() throws Exception {
    MetadataChangeLog mcl = createTestMCL("datasetProperties", ChangeType.UPSERT);

    List<ConsumerRecord<String, GenericRecord>> records = List.of(createMockConsumerRecord(0));

    doThrow(new RuntimeException("hook1 failed"))
        .when(mockHook1)
        .invokeBatch(any(OperationContext.class), any());

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils.when(() -> EventUtils.avroToPegasusMCL(any())).thenReturn(mcl);

      listener.consumeBatch(records);

      verify(mockHook1).invokeBatch(any(OperationContext.class), any());
      verify(mockHook2).invokeBatch(any(OperationContext.class), any());
    }
  }

  @Test
  public void testConsumeBatchSnapshotCheckFailureSkipsOnlyThatHook() throws Exception {
    MetadataChangeLog mcl = createTestMCL("datasetProperties", ChangeType.UPSERT);
    List<ConsumerRecord<String, GenericRecord>> records = List.of(createMockConsumerRecord(0));
    doThrow(new RuntimeException("hook1 check failed")).when(mockHook1).appliesToVersionSnapshots();

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils.when(() -> EventUtils.avroToPegasusMCL(any())).thenReturn(mcl);

      listener.consumeBatch(records);

      verify(mockHook1, never()).invokeBatch(any(OperationContext.class), any());
      verify(mockHook2).invokeBatch(any(OperationContext.class), any());
    }
  }

  @Test
  public void testConsumeBatchAllEventsDroppedSkipsHooks() throws Exception {
    MetadataChangeLog dropped1 = createTestMCL("deprecation", ChangeType.UPSERT);
    MetadataChangeLog dropped2 = createTestMCL("status", ChangeType.UPSERT);

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(createMockConsumerRecord(0), createMockConsumerRecord(1));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenReturn(dropped1)
          .thenReturn(dropped2);

      listener.consumeBatch(records);

      verify(mockHook1, never()).invokeBatch(any(OperationContext.class), any());
      verify(mockHook2, never()).invokeBatch(any(OperationContext.class), any());
    }
  }

  private MetadataChangeLog createTestMCL(String aspectName, ChangeType changeType)
      throws URISyntaxException {
    MetadataChangeLog mcl = new MetadataChangeLog();
    mcl.setEntityUrn(Urn.createFromString(TEST_ENTITY_URN));
    mcl.setAspectName(aspectName);
    mcl.setEntityType(TEST_ENTITY_TYPE);
    mcl.setChangeType(changeType);
    mcl.setSystemMetadata(SystemMetadataUtils.createDefaultSystemMetadata());
    return mcl;
  }

  private ConsumerRecord<String, GenericRecord> createMockConsumerRecord(int offset) {
    @SuppressWarnings("unchecked")
    ConsumerRecord<String, GenericRecord> record = mock(ConsumerRecord.class);
    when(record.topic()).thenReturn(TEST_TOPIC);
    when(record.partition()).thenReturn(0);
    when(record.offset()).thenReturn((long) offset);
    when(record.timestamp()).thenReturn(System.currentTimeMillis() - 1000);
    when(record.key()).thenReturn("key-" + offset);
    when(record.serializedValueSize()).thenReturn(512);
    when(record.value()).thenReturn(mock(GenericRecord.class));
    return record;
  }

  static class TestBatchHook implements MetadataChangeLogHook {
    private final String name;

    TestBatchHook(String name) {
      this.name = name;
    }

    @Nonnull
    @Override
    public String getConsumerGroupSuffix() {
      return "";
    }

    @Override
    public boolean isEnabled() {
      return true;
    }

    @Override
    public void invoke(
        @Nonnull io.datahubproject.metadata.context.OperationContext operationContext,
        @Nonnull MetadataChangeLog event) {}
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testConsumeBatchSkipsRetiredNamesBeforeTheHooks(UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();
    listener.init(
        retiredNamesContext(),
        TEST_CONSUMER_GROUP,
        Arrays.asList(mockHook1, mockHook2),
        false,
        Map.of(),
        new InboundContextResolver(Collections.emptyList()),
        new DefaultInboundBatchAffinityResolver());
    MetadataChangeLog kept = createTestMCL("datasetProperties", ChangeType.UPSERT);
    MetadataChangeLog retiredAspect =
        createTestMCL(RetiredNamesForTests.RETIRED_ASPECT, ChangeType.UPSERT);
    MetadataChangeLog retiredEntity = createTestMCL("status", ChangeType.DELETE);
    retiredEntity.setEntityUrn(Urn.createFromString(RetiredNamesForTests.RETIRED_ENTITY_URN));
    retiredEntity.setEntityType(RetiredNamesForTests.RETIRED_ENTITY_TYPE);

    List<ConsumerRecord<String, GenericRecord>> records =
        List.of(
            createMockConsumerRecord(0), createMockConsumerRecord(1), createMockConsumerRecord(2));

    try (MockedStatic<EventUtils> eventUtils = mockStatic(EventUtils.class)) {
      eventUtils
          .when(() -> EventUtils.avroToPegasusMCL(any()))
          .thenReturn(kept)
          .thenReturn(retiredAspect)
          .thenReturn(retiredEntity);

      listener.consumeBatch(records);
    }

    verify(mockHook1)
        .invokeBatch(
            any(OperationContext.class),
            argThat(events -> events.size() == 1 && events.contains(kept)));
    verify(mockHook2)
        .invokeBatch(
            any(OperationContext.class),
            argThat(events -> events.size() == 1 && events.contains(kept)));
    verify(metricUtils, times(2))
        .increment(MCLKafkaListener.class, UnknownDataGuard.SKIPPED_METRIC, 1);
  }

  /** A system context whose registry holds the test tombstone, reporting to {@code metricUtils}. */
  private OperationContext retiredNamesContext() {
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    return TestOperationContexts.Builder.builder()
        .entityRegistrySupplier(() -> registry)
        .systemTelemetryContextSupplier(
            () ->
                SystemTelemetryContext.builder()
                    .tracer(SystemTelemetryContext.TEST.getTracer())
                    .metricUtils(metricUtils)
                    .build())
        .buildSystemContext();
  }
}
