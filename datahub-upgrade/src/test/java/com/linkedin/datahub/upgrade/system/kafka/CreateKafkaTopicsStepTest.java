package com.linkedin.datahub.upgrade.system.kafka;

import static com.linkedin.datahub.upgrade.UpgradeStepAssertions.runStep;
import static com.linkedin.datahub.upgrade.system.kafka.KafkaStepTestFixtures.futureOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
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
import com.linkedin.metadata.config.kafka.TopicsConfiguration;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreatePartitionsResult;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class CreateKafkaTopicsStepTest {

  private CreateKafkaTopicsStep step;
  private OperationContext mockOpContext;
  private KafkaConfiguration kafkaConfiguration;
  private KafkaProperties kafkaProperties;

  @BeforeMethod
  public void setUp() {
    mockOpContext = mock(OperationContext.class);

    kafkaConfiguration = KafkaStepTestFixtures.kafkaConfiguration();
    kafkaConfiguration.setProducer(new ProducerConfiguration());
    kafkaConfiguration.getSetup().setAutoIncreasePartitions(true);

    kafkaProperties = KafkaStepTestFixtures.kafkaProperties();

    step = new CreateKafkaTopicsStep(mockOpContext, kafkaConfiguration, kafkaProperties);
  }

  private CreateKafkaTopicsStep stepUsing(AdminClient adminClient) {
    CreateKafkaTopicsStep spyStep = spy(step);
    doReturn(adminClient).when(spyStep).createAdminClient();
    return spyStep;
  }

  private static TopicsConfiguration.TopicConfiguration topic(
      String name, int partitions, boolean enabled) {
    TopicsConfiguration.TopicConfiguration topicConfig =
        new TopicsConfiguration.TopicConfiguration();
    topicConfig.setName(name);
    topicConfig.setPartitions(partitions);
    topicConfig.setReplicationFactor(1);
    topicConfig.setEnabled(enabled);
    return topicConfig;
  }

  private void configureUpgradeHistoryTopic() {
    TopicsConfiguration.TopicConfiguration topicConfig = topic("DataHubUpgradeHistory_v1", 1, true);
    topicConfig.setConfigProperties(Map.of("retention.ms", "-1"));
    kafkaConfiguration.setTopics(Map.of("datahubUpgradeHistory", topicConfig));
  }

  private static void stubExistingTopics(AdminClient adminClient, String... names)
      throws Exception {
    KafkaFuture<Set<String>> topicNames = futureOf(new HashSet<>(Arrays.asList(names)));
    ListTopicsResult listTopicsResult = mock(ListTopicsResult.class);
    when(listTopicsResult.names()).thenReturn(topicNames);
    when(adminClient.listTopics()).thenReturn(listTopicsResult);
  }

  private static void stubCreateTopicsSucceeds(AdminClient adminClient) throws Exception {
    KafkaFuture<Void> created = futureOf(null);
    CreateTopicsResult createTopicsResult = mock(CreateTopicsResult.class);
    when(createTopicsResult.all()).thenReturn(created);
    when(adminClient.createTopics(any())).thenReturn(createTopicsResult);
  }

  private static void stubPartitionCount(AdminClient adminClient, String topic, int partitions)
      throws Exception {
    TopicDescription description = mock(TopicDescription.class);
    when(description.partitions())
        .thenReturn(Collections.nCopies(partitions, mock(TopicPartitionInfo.class)));
    KafkaFuture<Map<String, TopicDescription>> descriptions = futureOf(Map.of(topic, description));
    DescribeTopicsResult describeTopicsResult = mock(DescribeTopicsResult.class);
    when(describeTopicsResult.allTopicNames()).thenReturn(descriptions);
    when(adminClient.describeTopics(anyList())).thenReturn(describeTopicsResult);
  }

  private static Map<ConfigResource, Config> brokerRetention(String retentionMs) {
    return Map.of(
        new ConfigResource(ConfigResource.Type.TOPIC, "DataHubUpgradeHistory_v1"),
        new Config(List.of(new ConfigEntry("retention.ms", retentionMs))));
  }

  private static void stubBrokerConfigs(
      AdminClient adminClient, Map<ConfigResource, Config> brokerConfigs) throws Exception {
    KafkaFuture<Map<ConfigResource, Config>> configs = futureOf(brokerConfigs);
    DescribeConfigsResult describeConfigsResult = mock(DescribeConfigsResult.class);
    when(describeConfigsResult.all()).thenReturn(configs);
    when(adminClient.describeConfigs(any(Collection.class))).thenReturn(describeConfigsResult);
  }

  private static void stubAlterConfigsSucceeds(AdminClient adminClient) throws Exception {
    KafkaFuture<Void> altered = futureOf(null);
    AlterConfigsResult alterConfigsResult = mock(AlterConfigsResult.class);
    when(alterConfigsResult.all()).thenReturn(altered);
    when(adminClient.incrementalAlterConfigs(any(Map.class))).thenReturn(alterConfigsResult);
  }

  @Test
  public void testId() {
    assertEquals(step.id(), "CreateKafkaTopicsStep");
  }

  @Test
  public void testSkipTopicCreationWhenDisabled() {
    // Set preCreateTopics to false
    kafkaConfiguration.getSetup().setPreCreateTopics(false);

    runStep(step, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testSkipTopicCreationWhenSetupConfigIsNull() {
    // Set setup configuration as null
    kafkaConfiguration.setSetup(null);

    runStep(step, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testSkipTopicCreationWhenTopicsConfigIsNull() {
    // Set topics configuration as null
    kafkaConfiguration.setTopics(null);

    // When topics is null, getTopics() still returns a TopicsConfiguration with empty topics map
    // which causes the step to fail because no topics are configured
    runStep(step, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testFailWhenNoTopicsConfigured() {
    // Set empty topics map directly on KafkaConfiguration
    kafkaConfiguration.setTopics(Collections.emptyMap());

    runStep(step, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testSuccessfulTopicCreation() throws Exception {
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (empty set - no existing topics)
    stubExistingTopics(mockAdminClient);

    // Mock topic creation result
    stubCreateTopicsSucceeds(mockAdminClient);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration with test topics
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 3, true)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);

    // Verify that createTopics was called
    verify(mockAdminClient, times(1)).createTopics(any());
  }

  @Test
  public void testSkipExistingTopicsWithSamePartitionCount() throws Exception {
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (topic already exists)
    stubExistingTopics(mockAdminClient, "test-topic");

    // Mock topic description with 3 partitions (same as config)
    stubPartitionCount(mockAdminClient, "test-topic", 3);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration with test topics (3 partitions)
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 3, true)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);

    // Verify that createTopics was NOT called since topic already exists with correct partition
    // count
    verify(mockAdminClient, times(0)).createTopics(any());
    // Verify that createPartitions was NOT called since partition count matches
    verify(mockAdminClient, times(0)).createPartitions(any());
  }

  @Test
  public void testIncreasePartitionsForExistingTopic() throws Exception {
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (topic already exists)
    stubExistingTopics(mockAdminClient, "test-topic");

    // Mock topic description with 3 partitions (less than config's 5)
    stubPartitionCount(mockAdminClient, "test-topic", 3);

    // Mock partition increase result
    CreatePartitionsResult mockCreatePartitionsResult = mock(CreatePartitionsResult.class);
    KafkaFuture<Void> createPartitionsFuture = futureOf(null);
    when(mockCreatePartitionsResult.all()).thenReturn(createPartitionsFuture);
    when(mockAdminClient.createPartitions(any())).thenReturn(mockCreatePartitionsResult);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration with test topics (5 partitions desired)
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 5, true)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);

    // Verify that createTopics was NOT called since topic already exists
    verify(mockAdminClient, times(0)).createTopics(any());
    // Verify that createPartitions WAS called to increase partition count
    verify(mockAdminClient, times(1)).createPartitions(any());
  }

  @Test
  public void testWarnWhenTopicHasMorePartitionsThanConfig() throws Exception {
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (topic already exists)
    stubExistingTopics(mockAdminClient, "test-topic");

    // Mock topic description with 5 partitions (more than config's 3)
    stubPartitionCount(mockAdminClient, "test-topic", 5);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration with test topics (3 partitions desired, but topic has 5)
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 3, true)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);

    // Verify that createTopics was NOT called
    verify(mockAdminClient, times(0)).createTopics(any());
    // Verify that createPartitions was NOT called (can't reduce partitions)
    verify(mockAdminClient, times(0)).createPartitions(any());
  }

  @Test
  public void testSkipTopicWhenCreateFlagIsFalse() throws Exception {
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (empty set)
    stubExistingTopics(mockAdminClient);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration with create flag set to false
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 3, false)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);

    // Verify that createTopics was NOT called since create flag is false
    verify(mockAdminClient, times(0)).createTopics(any());
  }

  @Test
  public void testTopicCreationWithConfigProperties() throws Exception {
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (empty set)
    stubExistingTopics(mockAdminClient);

    // Mock topic creation result
    stubCreateTopicsSucceeds(mockAdminClient);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration with config properties
    TopicsConfiguration.TopicConfiguration topicConfig = topic("test-topic", 3, true);
    topicConfig.setConfigProperties(Map.of("retention.ms", "86400000", "cleanup.policy", "delete"));
    kafkaConfiguration.setTopics(Map.of("testTopic", topicConfig));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);

    // Verify that createTopics was called
    verify(mockAdminClient, times(1)).createTopics(any());
  }

  @Test
  public void testTopicCreationFailure() throws Exception {
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (empty set)
    stubExistingTopics(mockAdminClient);

    // Mock topic creation to throw exception
    when(mockAdminClient.createTopics(any()))
        .thenThrow(new RuntimeException("Topic creation failed"));

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 3, true)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testListTopicsFailure() throws Exception {
    // Mock AdminClient to throw exception when listing topics
    AdminClient mockAdminClient = mock(AdminClient.class);
    when(mockAdminClient.listTopics()).thenThrow(new RuntimeException("Failed to list topics"));

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 3, true)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testFailWhenPartitionCountCheckFails() throws Exception {
    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (topic already exists)
    stubExistingTopics(mockAdminClient, "test-topic");

    // Mock describeTopics to throw an exception
    KafkaFuture<Map<String, TopicDescription>> describeTopicsFuture = mock(KafkaFuture.class);
    when(describeTopicsFuture.get()).thenThrow(new RuntimeException("Failed to describe topic"));
    DescribeTopicsResult mockDescribeTopicsResult = mock(DescribeTopicsResult.class);
    when(mockDescribeTopicsResult.allTopicNames()).thenReturn(describeTopicsFuture);
    when(mockAdminClient.describeTopics(anyList())).thenReturn(mockDescribeTopicsResult);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration with test topics
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 5, true)));

    // Should fail when partition count check fails
    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);

    // Verify that createTopics was NOT called
    verify(mockAdminClient, times(0)).createTopics(any());
    // Verify that createPartitions was NOT called
    verify(mockAdminClient, times(0)).createPartitions(any());
  }

  @Test
  public void testSkipPartitionIncreaseWhenAutoIncreaseDisabled() throws Exception {
    // Disable auto-increase partitions
    kafkaConfiguration.getSetup().setAutoIncreasePartitions(false);

    AdminClient mockAdminClient = mock(AdminClient.class);

    // Mock existing topics (topic already exists)
    stubExistingTopics(mockAdminClient, "test-topic");

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    // Set up topics configuration with test topics (5 partitions desired, but topic has 3)
    kafkaConfiguration.setTopics(Map.of("testTopic", topic("test-topic", 5, true)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);

    // Verify that createTopics was NOT called since topic already exists
    verify(mockAdminClient, times(0)).createTopics(any());
    // Verify that createPartitions was NOT called since auto-increase is disabled
    verify(mockAdminClient, times(0)).createPartitions(any());
    // Verify that describeTopics was NOT called since auto-increase is disabled
    verify(mockAdminClient, times(0)).describeTopics(anyList());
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

  @Test
  public void testReconcileExistingTopicConfigsWhenEnabled() throws Exception {
    kafkaConfiguration.getSetup().setReconcileExistingTopicConfigs(true);

    AdminClient mockAdminClient = mock(AdminClient.class);

    stubExistingTopics(mockAdminClient, "DataHubUpgradeHistory_v1");

    // Describe returns matching partition count so partition reconciliation is a no-op
    stubPartitionCount(mockAdminClient, "DataHubUpgradeHistory_v1", 1);

    // describeConfigs returns no current retention.ms so the diff sees an "added" entry
    stubBrokerConfigs(mockAdminClient, new HashMap<>());

    stubAlterConfigsSucceeds(mockAdminClient);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    configureUpgradeHistoryTopic();

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
    verify(mockAdminClient, times(0)).createTopics(any());
    verify(mockAdminClient, times(0)).createPartitions(any());
    verify(mockAdminClient, times(1)).describeConfigs(any(Collection.class));
    verify(mockAdminClient, times(1)).incrementalAlterConfigs(any(Map.class));
  }

  @Test
  public void testReconcileEmitsChangedDiffWhenBrokerValueDiffers() throws Exception {
    // Broker returns a different value than declared - exercises the
    // "~ key: old -> new" diff branch and the totalChanged accumulator.
    kafkaConfiguration.getSetup().setReconcileExistingTopicConfigs(true);

    AdminClient mockAdminClient = mock(AdminClient.class);

    stubExistingTopics(mockAdminClient, "DataHubUpgradeHistory_v1");

    stubPartitionCount(mockAdminClient, "DataHubUpgradeHistory_v1", 1);

    // Broker holds retention.ms=604800000 but yaml declares -1
    stubBrokerConfigs(mockAdminClient, brokerRetention("604800000"));

    stubAlterConfigsSucceeds(mockAdminClient);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    configureUpgradeHistoryTopic();

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
    verify(mockAdminClient, times(1)).describeConfigs(any(Collection.class));
    verify(mockAdminClient, times(1)).incrementalAlterConfigs(any(Map.class));
  }

  @Test
  public void testReconcileNoOpWhenBrokerAlreadyAligned() throws Exception {
    // When broker already holds the declared value, describeConfigs is consulted
    // but incrementalAlterConfigs must NOT be invoked.
    kafkaConfiguration.getSetup().setReconcileExistingTopicConfigs(true);

    AdminClient mockAdminClient = mock(AdminClient.class);

    stubExistingTopics(mockAdminClient, "DataHubUpgradeHistory_v1");

    stubPartitionCount(mockAdminClient, "DataHubUpgradeHistory_v1", 1);

    // Broker already has retention.ms=-1 so the diff is empty
    stubBrokerConfigs(mockAdminClient, brokerRetention("-1"));

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    configureUpgradeHistoryTopic();

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
    verify(mockAdminClient, times(1)).describeConfigs(any(Collection.class));
    verify(mockAdminClient, times(0)).incrementalAlterConfigs(any(Map.class));
  }

  @Test
  public void testNoReconcileWhenFlagDisabled() throws Exception {
    // Flag defaults to false; existing topic with declared configProperties
    // must NOT trigger incrementalAlterConfigs.
    AdminClient mockAdminClient = mock(AdminClient.class);

    stubExistingTopics(mockAdminClient, "DataHubUpgradeHistory_v1");

    stubPartitionCount(mockAdminClient, "DataHubUpgradeHistory_v1", 1);

    CreateKafkaTopicsStep spyStep = stepUsing(mockAdminClient);

    configureUpgradeHistoryTopic();

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
    verify(mockAdminClient, times(0)).incrementalAlterConfigs(any(Map.class));
  }
}
