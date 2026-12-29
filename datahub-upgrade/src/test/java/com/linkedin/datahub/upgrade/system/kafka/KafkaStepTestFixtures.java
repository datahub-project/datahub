package com.linkedin.datahub.upgrade.system.kafka;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.metadata.config.kafka.KafkaConfiguration;
import com.linkedin.metadata.config.kafka.SetupConfiguration;
import java.util.List;
import org.apache.kafka.common.KafkaFuture;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;

final class KafkaStepTestFixtures {
  private KafkaStepTestFixtures() {}

  /** Topic pre-creation and the Confluent schema registry are on; there is no producer config. */
  static KafkaConfiguration kafkaConfiguration() {
    SetupConfiguration setupConfig = new SetupConfiguration();
    setupConfig.setPreCreateTopics(true);
    setupConfig.setUseConfluentSchemaRegistry(true);

    KafkaConfiguration kafkaConfiguration = new KafkaConfiguration();
    kafkaConfiguration.setBootstrapServers("localhost:9092");
    kafkaConfiguration.setSetup(setupConfig);
    return kafkaConfiguration;
  }

  /**
   * Tests that build a real AdminClient have no broker to reach, so the short timeouts stop its
   * network thread from retrying (see {@link KafkaTestTimeouts}).
   */
  static KafkaProperties kafkaProperties() {
    KafkaProperties kafkaProperties = new KafkaProperties();
    kafkaProperties.setBootstrapServers(List.of("localhost:9092"));
    KafkaTestTimeouts.applyShort(kafkaProperties);
    return kafkaProperties;
  }

  @SuppressWarnings("unchecked")
  static <T> KafkaFuture<T> futureOf(T value) throws Exception {
    KafkaFuture<T> future = mock(KafkaFuture.class);
    when(future.get()).thenReturn(value);
    return future;
  }
}
