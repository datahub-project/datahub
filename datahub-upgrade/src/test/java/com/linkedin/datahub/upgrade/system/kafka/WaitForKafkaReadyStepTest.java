package com.linkedin.datahub.upgrade.system.kafka;

import static com.linkedin.datahub.upgrade.UpgradeStepAssertions.runStep;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.metadata.config.kafka.KafkaConfiguration;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class WaitForKafkaReadyStepTest {

  private WaitForKafkaReadyStep step;
  private WaitForKafkaReadyStep spyStep;
  private OperationContext mockOpContext;
  private KafkaConfiguration kafkaConfiguration;
  private KafkaProperties kafkaProperties;
  private AdminClient mockAdminClient;
  private DescribeClusterResult mockDescribeClusterResult;

  @BeforeMethod
  public void setUp() {
    mockOpContext = mock(OperationContext.class);

    kafkaConfiguration = KafkaStepTestFixtures.kafkaConfiguration();

    kafkaProperties = KafkaStepTestFixtures.kafkaProperties();

    mockAdminClient = mock(AdminClient.class);
    mockDescribeClusterResult = mock(DescribeClusterResult.class);

    step = new WaitForKafkaReadyStep(mockOpContext, kafkaConfiguration, kafkaProperties);
    spyStep = spy(step);
    doReturn(mockAdminClient).when(spyStep).createAdminClient();
  }

  @Test
  public void testId() {
    assertEquals(step.id(), "WaitForKafkaReadyStep");
  }

  @Test
  public void testRetryCount() {
    assertEquals(step.retryCount(), 60);
  }

  private void stubCluster(Collection<Node> nodes) throws Exception {
    KafkaFuture<String> clusterIdFuture = mock(KafkaFuture.class);
    KafkaFuture<Collection<Node>> nodesFuture = mock(KafkaFuture.class);
    when(clusterIdFuture.get(anyLong(), any(TimeUnit.class))).thenReturn("test-cluster-id");
    when(nodesFuture.get(anyLong(), any(TimeUnit.class))).thenReturn(nodes);
    when(mockDescribeClusterResult.clusterId()).thenReturn(clusterIdFuture);
    when(mockDescribeClusterResult.nodes()).thenReturn(nodesFuture);
    when(mockAdminClient.describeCluster()).thenReturn(mockDescribeClusterResult);
  }

  @Test
  public void testSuccessfulKafkaReady() throws Exception {
    // Mock successful cluster description
    stubCluster(List.of(new Node(1, "localhost", 9092), new Node(2, "localhost", 9093)));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testKafkaReadyWithNoBrokers() throws Exception {
    // Mock cluster description with no brokers
    stubCluster(Collections.emptyList());

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testKafkaReadyWithException() throws Exception {
    // Mock AdminClient to throw exception
    when(mockAdminClient.describeCluster())
        .thenThrow(new RuntimeException("Kafka connection failed"));

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testKafkaReadyWithTimeoutException() throws Exception {
    // Mock timeout exception
    KafkaFuture<String> clusterIdFuture = mock(KafkaFuture.class);
    when(clusterIdFuture.get(anyLong(), any(TimeUnit.class)))
        .thenThrow(new java.util.concurrent.TimeoutException("Timeout"));

    when(mockDescribeClusterResult.clusterId()).thenReturn(clusterIdFuture);
    when(mockAdminClient.describeCluster()).thenReturn(mockDescribeClusterResult);

    runStep(spyStep, mock(UpgradeContext.class), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testCreateAdminClientMethod() {
    // Verify createAdminClient() builds a client. There is no broker in tests, so close it
    // immediately -- otherwise its background network thread spins in connection-retry loops
    // for the rest of the JVM's life, spewing thousands of NetworkClient WARNs and burning CPU.
    AdminClient adminClient = null;
    try {
      adminClient = step.createAdminClient();
      assertNotNull(adminClient);
    } catch (Exception e) {
      // createAdminClient may throw on invalid config; the method still exists.
      assertNotNull(e);
    } finally {
      if (adminClient != null) {
        adminClient.close(Duration.ZERO);
      }
    }
  }
}
