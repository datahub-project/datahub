package com.linkedin.datahub.upgrade.system.kafka;

import static com.linkedin.datahub.upgrade.UpgradeStepAssertions.runStep;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.metadata.config.kafka.KafkaConfiguration;
import com.linkedin.metadata.config.kafka.ProducerConfiguration;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import java.time.Duration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.common.KafkaFuture;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ConfluentSchemaRegistryCleanupPolicyStepTest {

  private ConfluentSchemaRegistryCleanupPolicyStep step;
  private OperationContext mockOpContext;
  private KafkaConfiguration kafkaConfiguration;
  private KafkaProperties kafkaProperties;

  @BeforeMethod
  public void setUp() {
    mockOpContext = mock(OperationContext.class);

    kafkaConfiguration = KafkaStepTestFixtures.kafkaConfiguration();
    kafkaConfiguration.setProducer(new ProducerConfiguration());

    kafkaProperties = KafkaStepTestFixtures.kafkaProperties();

    step =
        new ConfluentSchemaRegistryCleanupPolicyStep(
            mockOpContext, kafkaConfiguration, kafkaProperties);
  }

  private ConfluentSchemaRegistryCleanupPolicyStep stepUsing(AdminClient adminClient) {
    ConfluentSchemaRegistryCleanupPolicyStep spyStep = spy(step);
    doReturn(adminClient).when(spyStep).createAdminClient();
    return spyStep;
  }

  private static void stubAlterConfigs(AdminClient adminClient, KafkaFuture<Void> outcome) {
    AlterConfigsResult alterConfigsResult = mock(AlterConfigsResult.class);
    when(alterConfigsResult.all()).thenReturn(outcome);
    when(adminClient.incrementalAlterConfigs(any())).thenReturn(alterConfigsResult);
  }

  @Test
  public void testId() {
    assertEquals(step.id(), "ConfluentSchemaRegistryCleanupPolicyStep");
  }

  @Test
  public void testSkipWhenSchemaRegistryDisabled() {
    // Set schema registry to disabled
    kafkaConfiguration.getSetup().setUseConfluentSchemaRegistry(false);

    runStep(step, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testSkipWhenSetupConfigIsNull() {
    // Set setup configuration as null
    kafkaConfiguration.setSetup(null);

    runStep(step, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testSkipWhenPreCreateTopicsDisabled() {
    // Set preCreateTopics to false
    kafkaConfiguration.getSetup().setPreCreateTopics(false);

    runStep(step, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testSuccessfulCleanupPolicyConfiguration() throws Exception {
    // Mock AdminClient and its dependencies
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock successful alter configs result
    stubAlterConfigs(mockAdminClient, KafkaStepTestFixtures.futureOf(null));

    ConfluentSchemaRegistryCleanupPolicyStep spyStep = stepUsing(mockAdminClient);

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);

    // Verify that incrementalAlterConfigs was called
    verify(mockAdminClient, times(1)).incrementalAlterConfigs(any());
  }

  @Test
  public void testAlterConfigsFailure() throws Exception {
    // Mock AdminClient to throw exception when altering configs
    AdminClient mockAdminClient = mock(AdminClient.class);
    when(mockAdminClient.incrementalAlterConfigs(any()))
        .thenThrow(new RuntimeException("Failed to alter configs"));

    ConfluentSchemaRegistryCleanupPolicyStep spyStep = stepUsing(mockAdminClient);

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testAdminClientException() throws Exception {
    // Mock AdminClient to throw exception when calling incrementalAlterConfigs
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock alter configs result that throws exception
    KafkaFuture<Void> alterConfigsFuture = mock(KafkaFuture.class);
    when(alterConfigsFuture.get()).thenThrow(new RuntimeException("AdminClient operation failed"));
    stubAlterConfigs(mockAdminClient, alterConfigsFuture);

    ConfluentSchemaRegistryCleanupPolicyStep spyStep = stepUsing(mockAdminClient);

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testCreateAdminClientMethod() {
    // Verify createAdminClient() builds a client; close it immediately since there is no broker
    // in tests -- otherwise its background network thread retries the broker for the rest of the
    // JVM's life, spewing NetworkClient WARNs and burning CPU across the whole test run.
    AdminClient adminClient = null;
    try {
      adminClient = step.createAdminClient();
      assertNotNull(adminClient);
    } finally {
      if (adminClient != null) {
        adminClient.close(Duration.ZERO);
      }
    }
  }
}
