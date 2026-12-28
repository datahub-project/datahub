package com.linkedin.datahub.upgrade.sqlsetup;

import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgsFixture.mysqlArgs;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.metadata.config.postgres.DatabaseType;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import io.ebean.Database;
import java.util.List;
import java.util.stream.Collectors;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SqlSetupTest {

  private static final String BANDS_JSON =
      "[{\"range\":[0,3],\"weight\":70},{\"range\":[4,6],\"weight\":20},{\"range\":[7,9],\"weight\":10}]";

  @Mock private Database mockDatabase;

  private SqlSetup sqlSetup;

  @BeforeMethod
  public void setUp() {
    MockitoAnnotations.openMocks(this);
  }

  @Test
  public void testSqlSetupInit() {
    SqlSetupArgs setupArgs = mysqlArgs().databaseName("datahub").build();
    sqlSetup = new SqlSetup(mockDatabase, setupArgs);

    assertNotNull(sqlSetup);
    assertEquals("SqlSetup", sqlSetup.id());
    assertTrue(sqlSetup.steps().size() >= 1);
    assertTrue(sqlSetup.cleanupSteps().isEmpty());
  }

  @Test
  public void testSqlSetupWithNullDatabase() {
    SqlSetupArgs setupArgs = mysqlArgs().databaseName("datahub").build();
    sqlSetup = new SqlSetup(null, setupArgs);

    assertNotNull(sqlSetup);
    assertEquals("SqlSetup", sqlSetup.id());
    assertEquals(sqlSetup.steps().size(), 0);
    assertTrue(sqlSetup.cleanupSteps().isEmpty());
  }

  @Test
  public void testSqlSetupWithNullArgs() {
    sqlSetup = new SqlSetup(mockDatabase, null);

    assertNotNull(sqlSetup);
    assertEquals("SqlSetup", sqlSetup.id());
    assertEquals(sqlSetup.steps().size(), 0);
    assertTrue(sqlSetup.cleanupSteps().isEmpty());
  }

  @Test
  public void testSqlSetupWithBothNull() {
    sqlSetup = new SqlSetup(null, null);

    assertNotNull(sqlSetup);
    assertEquals("SqlSetup", sqlSetup.id());
    assertEquals(sqlSetup.steps().size(), 0);
    assertTrue(sqlSetup.cleanupSteps().isEmpty());
  }

  private void assertBuildsSteps(SqlSetupArgs setupArgs, Class<?>... expectedSteps) {
    sqlSetup = new SqlSetup(mockDatabase, setupArgs);

    List<UpgradeStep> steps = sqlSetup.steps();
    assertEquals(steps.size(), expectedSteps.length);
    for (int i = 0; i < expectedSteps.length; i++) {
      assertTrue(expectedSteps[i].isInstance(steps.get(i)), "step " + i);
    }
  }

  @Test
  public void testBuildStepsWithCreateTablesOnly() {
    SqlSetupArgs setupArgs = mysqlArgs().databaseName("datahub").build();

    assertBuildsSteps(setupArgs, CreateTablesStep.class);
  }

  @Test
  public void testBuildStepsWithCreateTablesAndUsers() {
    SqlSetupArgs setupArgs =
        mysqlArgs()
            .createUser(true)
            .createUserUsername("testuser")
            .createUserPassword("testpass")
            .databaseName("datahub")
            .build();

    assertBuildsSteps(setupArgs, CreateTablesStep.class, CreateUsersStep.class);
  }

  @Test
  public void testBuildStepsWithCreateTablesAndCdc() {
    SqlSetupArgs setupArgs = mysqlArgs().cdcEnabled(true).databaseName("datahub").build();

    assertBuildsSteps(setupArgs, CreateTablesStep.class, CreateCdcUserStep.class);
  }

  @Test
  public void testBuildStepsWithAllEnabled() {
    SqlSetupArgs setupArgs =
        mysqlArgs()
            .createUser(true)
            .cdcEnabled(true)
            .createUserUsername("testuser")
            .createUserPassword("testpass")
            .databaseName("datahub")
            .build();

    assertBuildsSteps(
        setupArgs, CreateTablesStep.class, CreateUsersStep.class, CreateCdcUserStep.class);
  }

  @Test
  public void testBuildStepsIncludesPgQueueWhenPostgresAndEnabled() {
    PostgresSqlSetupProperties pg = PostgresSqlSetupProperties.disabled();
    PostgresSqlSetupProperties.PgQueue pq = pg.getPgQueue();
    pq.setEnabled(true);
    pq.setSchema("queue");
    pq.setTablePrefix("metadata_queue");
    PostgresSqlSetupProperties.PgQueue.TopicDefaults td = pq.getTopicDefaults();
    td.setPartitionCount(2);
    td.setVisibilityTimeoutSeconds(600);
    td.setPriorityBands(BANDS_JSON);
    td.setRetentionMaxAgeSeconds(0);
    td.setMaxRowsPerTopic(0L);
    td.setMaxTotalPayloadBytesPerTopic(0L);
    pq.getMaintenance().setCronEnabled(false);
    pq.getMaintenance().setIntervalSeconds(3600);
    pq.getMaintenance().setBatchDeleteLimit(5000);

    SqlSetupArgs setupArgs =
        new SqlSetupArgs(
            true,
            true,
            true, // createSchema
            false,
            false,
            DatabaseType.POSTGRES,
            false,
            "datahub_cdc",
            "datahub_cdc",
            null,
            null,
            "localhost",
            5432,
            "datahub",
            "datahub",
            false,
            pg);

    sqlSetup = new SqlSetup(mockDatabase, setupArgs);
    List<String> stepIds =
        sqlSetup.steps().stream().map(UpgradeStep::id).collect(Collectors.toList());
    assertTrue(stepIds.stream().anyMatch(s -> s.equals("PgQueueSchemaStep")));
  }
}
