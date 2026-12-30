package com.linkedin.gms.factory.telemetry;

import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.telemetry.MixpanelEventSender;
import com.datahub.telemetry.TrackingService;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.config.PlatformAnalyticsConfiguration;
import com.linkedin.metadata.config.telemetry.TelemetryConfiguration;
import com.linkedin.metadata.dao.producer.KafkaHealthChecker;
import com.linkedin.metadata.dao.producer.KafkaUsageEventPublisher;
import com.linkedin.metadata.dao.producer.context.outbound.OutboundContextResolver;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.event.UsageEventPublisher;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.metadata.version.GitVersion;
import com.mixpanel.mixpanelapi.MessageBuilder;
import com.mixpanel.mixpanelapi.MixpanelAPI;
import io.datahubproject.metadata.services.SecretService;
import org.apache.kafka.clients.producer.Producer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.testng.annotations.Test;

@TestPropertySource(
    properties = {
      "telemetry.enabledServer=false",
      "kafka.topics.dataHubUsage=DataHubUsageEvent_v1",
      "kafka.bootstrapServers=localhost:9092",
      "kafka.schemaRegistry.type=INTERNAL",
      "kafka.schemaRegistry.url=http://localhost:8081",
      "kafka.producer.retryCount=3",
      "kafka.producer.deliveryTimeout=30000",
      "kafka.producer.requestTimeout=3000",
      "kafka.producer.backoffTimeout=500",
      "kafka.producer.compressionType=snappy",
      "kafka.producer.maxRequestSize=5242880",
      "kafka.serde.usageEvent.key.serializer=org.apache.kafka.common.serialization.StringSerializer",
      "kafka.serde.usageEvent.key.deserializer=org.apache.kafka.common.serialization.StringDeserializer",
      "kafka.serde.usageEvent.value.serializer=org.apache.kafka.common.serialization.StringSerializer",
      "kafka.serde.usageEvent.value.deserializer=org.apache.kafka.common.serialization.StringDeserializer"
    })
@ContextConfiguration(classes = {TrackingServiceFactoryTest.TestConfig.class})
public class TrackingServiceFactoryTest extends AbstractTestNGSpringContextTests {

  @Test
  public void testTrackingServiceWithTelemetryDisabled() throws Exception {
    // Get the TrackingService bean
    TrackingService trackingService =
        applicationContext.getBean("trackingService", TrackingService.class);

    // Verify that the TrackingService is created
    assertNotNull(
        trackingService, "TrackingService should be created even when telemetry is disabled");

    // Use reflection to access the Mixpanel components
    java.lang.reflect.Field mixpanelAPIField =
        trackingService.getClass().getDeclaredField("mixpanelSender");
    mixpanelAPIField.setAccessible(true);
    Object mixpanelAPI = mixpanelAPIField.get(trackingService);

    java.lang.reflect.Field mixpanelMessageBuilderField =
        trackingService.getClass().getDeclaredField("messageBuilder");
    mixpanelMessageBuilderField.setAccessible(true);
    Object mixpanelMessageBuilder = mixpanelMessageBuilderField.get(trackingService);

    // Verify that Mixpanel components are null when telemetry is disabled
    assertNull(mixpanelAPI, "MixpanelEventSender should be null when telemetry is disabled");
    assertNull(
        mixpanelMessageBuilder, "MixpanelMessageBuilder should be null when telemetry is disabled");

    // Use reflection to access the Kafka producer
    java.lang.reflect.Field usagePublisherField =
        trackingService.getClass().getDeclaredField("usageEventPublisher");
    usagePublisherField.setAccessible(true);
    Object usagePublisher = usagePublisherField.get(trackingService);

    assertNotNull(
        usagePublisher, "Usage publisher should be available even when telemetry is disabled");
  }

  @Test
  public void testTrackingServiceWithTelemetryEnabled() throws Exception {
    // Create a new application context with telemetry enabled
    org.springframework.context.annotation.AnnotationConfigApplicationContext enabledContext =
        new org.springframework.context.annotation.AnnotationConfigApplicationContext();
    enabledContext.register(TelemetryEnabledTestConfig.class);
    enabledContext.refresh();

    // Get the TrackingService bean
    TrackingService trackingService =
        enabledContext.getBean("trackingService", TrackingService.class);

    // Verify that the TrackingService is created
    assertNotNull(trackingService, "TrackingService should be created when telemetry is enabled");

    // Use reflection to access the Mixpanel components
    java.lang.reflect.Field mixpanelAPIField =
        trackingService.getClass().getDeclaredField("mixpanelSender");
    mixpanelAPIField.setAccessible(true);
    Object mixpanelAPI = mixpanelAPIField.get(trackingService);

    java.lang.reflect.Field mixpanelMessageBuilderField =
        trackingService.getClass().getDeclaredField("messageBuilder");
    mixpanelMessageBuilderField.setAccessible(true);
    Object mixpanelMessageBuilder = mixpanelMessageBuilderField.get(trackingService);

    // Verify that Mixpanel components are initialized when telemetry is enabled
    assertNotNull(
        mixpanelAPI, "MixpanelEventSender should be initialized when telemetry is enabled");
    assertNotNull(
        mixpanelMessageBuilder,
        "MixpanelMessageBuilder should be initialized when telemetry is enabled");

    // Use reflection to access the Kafka producer
    java.lang.reflect.Field usagePublisherField =
        trackingService.getClass().getDeclaredField("usageEventPublisher");
    usagePublisherField.setAccessible(true);
    Object usagePublisher = usagePublisherField.get(trackingService);

    assertNotNull(usagePublisher, "Usage publisher should be available when telemetry is enabled");

    // Close the context
    enabledContext.close();
  }

  @Configuration
  @ComponentScan(basePackages = "com.linkedin.gms.factory.telemetry")
  static class TestConfig {

    @Bean
    @Primary
    public ConfigurationProvider configurationProvider() {
      ConfigurationProvider mockProvider = mock(ConfigurationProvider.class);
      when(mockProvider.getTelemetry()).thenReturn(telemetryConfiguration());
      when(mockProvider.getKafka()).thenReturn(kafkaConfiguration());
      PlatformAnalyticsConfiguration platformAnalytics = new PlatformAnalyticsConfiguration();
      platformAnalytics.setEnabled(true);
      when(mockProvider.getPlatformAnalytics()).thenReturn(platformAnalytics);
      return mockProvider;
    }

    @Bean
    @Primary
    public TelemetryConfiguration telemetryConfiguration() {
      TelemetryConfiguration config = new TelemetryConfiguration();
      config.setEnabledServer(false);
      return config;
    }

    @Bean
    @Primary
    public com.linkedin.metadata.config.kafka.KafkaConfiguration kafkaConfiguration() {
      com.linkedin.metadata.config.kafka.KafkaConfiguration config =
          new com.linkedin.metadata.config.kafka.KafkaConfiguration();
      com.linkedin.metadata.config.kafka.TopicsConfiguration topicsConfig =
          new com.linkedin.metadata.config.kafka.TopicsConfiguration(null, null);
      topicsConfig.setDataHubUsage("DataHubUsageEvent_v1");
      config.setTopicsConfiguration(topicsConfig);
      return config;
    }

    @Bean
    @Qualifier("mixpanelApi")
    public MixpanelAPI mixpanelAPI() {
      return mock(MixpanelAPI.class);
    }

    @Bean
    @Qualifier("mixpanelEventSender")
    public MixpanelEventSender mixpanelEventSender() {
      return mock(MixpanelEventSender.class);
    }

    @Bean
    @Qualifier("mixpanelMessageBuilder")
    public MessageBuilder mixpanelMessageBuilder() {
      return mock(MessageBuilder.class);
    }

    @Bean
    @Qualifier("dataHubSecretService")
    public SecretService secretService() {
      return mock(SecretService.class);
    }

    @Bean
    @Qualifier("entityService")
    public EntityService<?> entityService() {
      return mock(EntityService.class);
    }

    @Bean
    @Qualifier("gitVersion")
    public GitVersion gitVersion() {
      return mock(GitVersion.class);
    }

    @Bean
    @Qualifier("dataHubUsageProducer")
    public Producer<String, String> dataHubUsageProducer() {
      return mock(Producer.class);
    }

    @Bean
    @Qualifier("dataHubUsageEventProducer")
    public UsageEventPublisher dataHubUsageEventProducer(
        @Qualifier("dataHubUsageProducer") Producer<String, String> producer) {
      return new KafkaUsageEventPublisher(
          producer,
          mock(KafkaHealthChecker.class),
          mock(MetricUtils.class),
          mock(OutboundContextResolver.class));
    }
  }

  @Configuration
  @ComponentScan(basePackages = "com.linkedin.gms.factory.telemetry")
  static class TelemetryEnabledTestConfig {

    @Bean
    @Primary
    public TelemetryConfiguration telemetryConfiguration() {
      TelemetryConfiguration config = new TelemetryConfiguration();
      config.setEnabledServer(true);
      return config;
    }

    @Bean
    @Primary
    public ConfigurationProvider configurationProvider() {
      ConfigurationProvider mockProvider = mock(ConfigurationProvider.class);
      when(mockProvider.getTelemetry()).thenReturn(telemetryConfiguration());
      when(mockProvider.getKafka()).thenReturn(kafkaConfiguration());
      PlatformAnalyticsConfiguration platformAnalytics = new PlatformAnalyticsConfiguration();
      platformAnalytics.setEnabled(true);
      when(mockProvider.getPlatformAnalytics()).thenReturn(platformAnalytics);
      return mockProvider;
    }

    @Bean
    @Primary
    public com.linkedin.metadata.config.kafka.KafkaConfiguration kafkaConfiguration() {
      com.linkedin.metadata.config.kafka.KafkaConfiguration config =
          new com.linkedin.metadata.config.kafka.KafkaConfiguration();
      com.linkedin.metadata.config.kafka.TopicsConfiguration topicsConfig =
          new com.linkedin.metadata.config.kafka.TopicsConfiguration(null, null);
      topicsConfig.setDataHubUsage("DataHubUsageEvent_v1");
      config.setTopicsConfiguration(topicsConfig);
      return config;
    }

    @Bean
    @Qualifier("mixpanelApi")
    public MixpanelAPI mixpanelAPI() {
      return mock(MixpanelAPI.class);
    }

    @Bean
    @Qualifier("mixpanelEventSender")
    public MixpanelEventSender mixpanelEventSender() {
      return mock(MixpanelEventSender.class);
    }

    @Bean
    @Qualifier("mixpanelMessageBuilder")
    public MessageBuilder mixpanelMessageBuilder() {
      return mock(MessageBuilder.class);
    }

    @Bean
    @Qualifier("dataHubSecretService")
    public SecretService secretService() {
      return mock(SecretService.class);
    }

    @Bean
    @Qualifier("entityService")
    public EntityService<?> entityService() {
      return mock(EntityService.class);
    }

    @Bean
    @Qualifier("gitVersion")
    public GitVersion gitVersion() {
      return mock(GitVersion.class);
    }

    @Bean
    @Qualifier("dataHubUsageProducer")
    public Producer<String, String> dataHubUsageProducer() {
      return mock(Producer.class);
    }

    @Bean
    @Qualifier("dataHubUsageEventProducer")
    public UsageEventPublisher dataHubUsageEventProducer(
        @Qualifier("dataHubUsageProducer") Producer<String, String> producer) {
      return new KafkaUsageEventPublisher(
          producer,
          mock(KafkaHealthChecker.class),
          mock(MetricUtils.class),
          mock(OutboundContextResolver.class));
    }
  }
}
