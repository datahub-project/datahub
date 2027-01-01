package com.linkedin.datahub.upgrade.sqlsetup.postgres;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.metadata.config.postgres.PgQueueTopicOverride;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.ebean.Database;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import javax.sql.DataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class PgQueueSchemaStepIT {

  private GenericContainer<?> postgres;

  @BeforeClass
  public void startPostgres() {
    postgres =
        new GenericContainer<>("acryldata/datahub-postgres:17.5-extensions-v1")
            .withEnv("POSTGRES_USER", "datahub")
            .withEnv("POSTGRES_PASSWORD", "datahub")
            .withExposedPorts(5432)
            // The image starts PostgreSQL once to initialize it, and then again
            .waitingFor(Wait.forLogMessage(".*ready to accept connections.*", 2));
    postgres.start();
  }

  @AfterClass(alwaysRun = true)
  public void stopPostgres() {
    postgres.stop();
  }

  @Test
  public void firstSetupKeepsPartitionsForTheLongestTopicRetention() throws Exception {
    PgQueueTopicOverride topic = new PgQueueTopicOverride();
    topic.setTopicName("MetadataChangeLog_Timeseries_v1");
    topic.setPartitionCount(1);
    topic.setRetentionMaxAgeSeconds((int) Duration.ofDays(90).toSeconds());
    PostgresSqlSetupProperties properties = new PostgresSqlSetupProperties();
    properties.getPgQueue().setEnabled(true);
    properties.getPgQueue().setSchema("queue");
    properties.getPgQueue().setTablePrefix("metadata_queue");
    properties.getPgQueue().setInheritKafkaTopics(false);
    properties.getPgQueue().getRetention().setPartmanPartitionInterval("1 day");
    properties.getPgQueue().getRetention().setPartmanPremake(4);
    properties
        .getPgQueue()
        .getTopicDefaults()
        .setRetentionMaxAgeSeconds((int) Duration.ofDays(7).toSeconds());
    properties.getPgQueue().getMaintenance().setBatchDeleteLimit(5000);
    properties.getPgQueue().getTopics().put("metadataChangeLogTimeseries", topic);

    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenAnswer(inv -> connect());
    Database database = mock(Database.class);
    when(database.dataSource()).thenReturn(dataSource);
    UpgradeContext context = mock(UpgradeContext.class);
    when(context.report()).thenReturn(mock(UpgradeReport.class));

    PgQueueSchemaStep step = new PgQueueSchemaStep(database, properties);

    assertEquals(step.executable().apply(context).result(), DataHubUpgradeState.SUCCEEDED);
    // 90 days plus two partition intervals
    assertEquals(partitionRetentionDays(), 92);

    assertEquals(step.executable().apply(context).result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(partitionRetentionDays(), 92);
  }

  private Connection connect() throws Exception {
    return DriverManager.getConnection(
        "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/datahub",
        "datahub",
        "datahub");
  }

  private int partitionRetentionDays() throws Exception {
    try (Connection connection = connect();
        Statement statement = connection.createStatement();
        ResultSet rs =
            statement.executeQuery(
                "SELECT extract(epoch FROM retention::interval) / 86400 FROM part_config")) {
      assertTrue(rs.next());
      return rs.getInt(1);
    }
  }
}
