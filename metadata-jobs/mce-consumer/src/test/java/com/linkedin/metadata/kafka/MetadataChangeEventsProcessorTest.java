package com.linkedin.metadata.kafka;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.common.urn.DataJobUrn;
import com.linkedin.datajob.DataJobInfo;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.EventUtils;
import com.linkedin.metadata.aspect.DataJobAspect;
import com.linkedin.metadata.aspect.DataJobAspectArray;
import com.linkedin.metadata.entity.validation.RetiredNameException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import com.linkedin.metadata.snapshot.DataJobSnapshot;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeEvent;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Optional;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class MetadataChangeEventsProcessorTest {

  @Mock private SystemEntityClient entityClient;
  @Mock private Producer kafkaProducer;
  @Mock private EventProducer kafkaEventProducer;
  @Mock private MetricUtils metricUtils;

  private OperationContext systemOperationContext;
  private MetadataChangeEventsProcessor processor;

  @BeforeMethod
  public void setUp() {
    MockitoAnnotations.openMocks(this);

    when(metricUtils.getRegistry()).thenReturn(new SimpleMeterRegistry());

    useRegistry(TestOperationContexts.defaultEntityRegistry());
  }

  private void useRegistry(EntityRegistry entityRegistry) {
    systemOperationContext =
        TestOperationContexts.Builder.builder()
            .entityRegistrySupplier(() -> entityRegistry)
            .systemTelemetryContextSupplier(
                () ->
                    SystemTelemetryContext.builder()
                        .tracer(SystemTelemetryContext.TEST.getTracer())
                        .metricUtils(metricUtils)
                        .build())
            .buildSystemContext();

    processor =
        new MetadataChangeEventsProcessor(
            systemOperationContext, entityClient, kafkaProducer, kafkaEventProducer);
    ReflectionTestUtils.setField(processor, "fmceTopicName", "FailedMetadataChangeEvent_v4");
    ReflectionTestUtils.setField(processor, "mceConsumerGroupId", "mce-consumer-job-client");
  }

  @Test
  public void testConsumeKafkaSuccessful() throws Exception {
    GenericRecord mockGenericRecord = mock(GenericRecord.class);
    MetadataChangeEvent mockMce = mock(MetadataChangeEvent.class);
    when(mockMce.hasProposedSnapshot()).thenReturn(false);

    ConsumerRecord<String, GenericRecord> consumerRecord = mock(ConsumerRecord.class);
    when(consumerRecord.value()).thenReturn(mockGenericRecord);
    when(consumerRecord.key()).thenReturn("test-key");
    when(consumerRecord.topic()).thenReturn("MetadataChangeEvent_v4");
    when(consumerRecord.partition()).thenReturn(0);
    when(consumerRecord.offset()).thenReturn(42L);
    when(consumerRecord.timestamp()).thenReturn(System.currentTimeMillis());
    when(consumerRecord.serializedValueSize()).thenReturn(1024);

    try (MockedStatic<EventUtils> mockedEventUtils = Mockito.mockStatic(EventUtils.class)) {
      mockedEventUtils
          .when(() -> EventUtils.avroToPegasusMCE(mockGenericRecord))
          .thenReturn(mockMce);

      processor.consume(consumerRecord);

      mockedEventUtils.verify(() -> EventUtils.avroToPegasusMCE(mockGenericRecord));
    }
  }

  @Test
  public void testRetiredNameIsSkippedNotSentToFailureTopic() throws Exception {
    doThrow(new RetiredNameException("dataJob", null))
        .when(entityClient)
        .updateWithSystemMetadata(any(), any(), any());

    consumeSnapshot();

    verify(kafkaProducer, never()).send(any());
    verifyCountedAsRetired();
  }

  @DataProvider
  public Object[][] retiredNamesOfTheSnapshot() {
    return new Object[][] {
      {new Retired(List.of(RetiredEntity.fromName("dataJob")), null)},
      {new Retired(null, List.of(new RetiredAspect("dataJob", "dataJobInfo", null, null)))},
      // The data job's urn key holds its data flow's urn.
      {new Retired(List.of(RetiredEntity.fromName("dataFlow")), null)},
    };
  }

  /**
   * Through the Rest.li client, GMS's rejection of a retired name isn't a RetiredNameException, so
   * the snapshot is checked before it is written.
   */
  @Test(dataProvider = "retiredNamesOfTheSnapshot")
  public void testSnapshotNamingRetiredNameIsSkippedBeforeTheWrite(Retired retired)
      throws Exception {
    useRegistryRetiring(RetiredNames.of(retired, TombstoneOrigin.CORE));

    consumeSnapshot(DataJobAspect.create(dataJobInfo()));

    verify(entityClient, never()).updateWithSystemMetadata(any(), any(), any());
    verify(kafkaProducer, never()).send(any());
    verifyCountedAsRetired();
  }

  @Test
  public void testSnapshotNamingNoRetiredNameIsWritten() throws Exception {
    useRegistryRetiring(RetiredNamesForTests.TOMBSTONE);

    consumeSnapshot(DataJobAspect.create(dataJobInfo()));

    verify(entityClient).updateWithSystemMetadata(any(), any(), any());
    verify(kafkaProducer, never()).send(any());
    verify(metricUtils, never())
        .increment(MetadataChangeEventsProcessor.class, UnknownDataGuard.SKIPPED_METRIC, 1);
  }

  @Test
  public void testOtherFailureIsSentToFailureTopic() throws Exception {
    doThrow(new IllegalStateException("write failed"))
        .when(entityClient)
        .updateWithSystemMetadata(any(), any(), any());

    consumeSnapshot();

    verify(kafkaProducer).send(any());
    verify(metricUtils, never())
        .increment(MetadataChangeEventsProcessor.class, UnknownDataGuard.SKIPPED_METRIC, 1);
  }

  private void useRegistryRetiring(RetiredNames retiredNames) {
    EntityRegistry entityRegistry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(retiredNames).when(entityRegistry).getRetiredNames();
    // A retired entity type is no longer registered.
    retiredNames
        .getEntities()
        .forEach(
            entity ->
                doReturn(Optional.empty()).when(entityRegistry).findEntitySpec(entity.getName()));
    useRegistry(entityRegistry);
  }

  private static DataJobInfo dataJobInfo() {
    return new DataJobInfo().setName("job").setType(DataJobInfo.Type.create("COMMAND"));
  }

  private void verifyCountedAsRetired() {
    verify(metricUtils)
        .increment(MetadataChangeEventsProcessor.class, UnknownDataGuard.SKIPPED_METRIC, 1);
    verify(metricUtils)
        .incrementMicrometer(
            UnknownDataGuard.SKIPPED_METRIC,
            1,
            UnknownDataGuard.SITE_TAG,
            MetadataChangeEventsProcessor.class.getSimpleName(),
            UnknownDataGuard.REASON_TAG,
            UnknownDataGuard.REASON_RETIRED);
  }

  private void consumeSnapshot(DataJobAspect... aspects) throws Exception {
    GenericRecord record = mock(GenericRecord.class);
    MetadataChangeEvent mce =
        new MetadataChangeEvent()
            .setProposedSnapshot(
                Snapshot.create(
                    new DataJobSnapshot()
                        .setUrn(
                            DataJobUrn.createFromString(
                                "urn:li:dataJob:(urn:li:dataFlow:(airflow,flow,PROD),job)"))
                        .setAspects(new DataJobAspectArray(List.of(aspects)))));
    ConsumerRecord<String, GenericRecord> consumerRecord = mock(ConsumerRecord.class);
    when(consumerRecord.value()).thenReturn(record);
    when(consumerRecord.topic()).thenReturn("MetadataChangeEvent_v4");
    when(consumerRecord.timestamp()).thenReturn(System.currentTimeMillis());

    try (MockedStatic<EventUtils> mockedEventUtils = Mockito.mockStatic(EventUtils.class)) {
      mockedEventUtils.when(() -> EventUtils.avroToPegasusMCE(record)).thenReturn(mce);
      processor.consume(consumerRecord);
    }
  }
}
