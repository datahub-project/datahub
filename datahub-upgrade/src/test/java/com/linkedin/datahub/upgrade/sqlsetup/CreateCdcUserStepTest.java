package com.linkedin.datahub.upgrade.sqlsetup;

import static com.linkedin.datahub.upgrade.UpgradeStepAssertions.runStep;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgsFixture.mysqlArgs;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgsFixture.postgresArgs;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupStepTestSupport.assertContainsKeyRejectsNullKey;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupStepTestSupport.assertContainsKeyRequiresValue;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupStepTestSupport.stubJdbc;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.ebean.Database;
import io.ebean.SqlUpdate;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class CreateCdcUserStepTest {

  @Mock private Database mockDatabase;
  @Mock private SqlUpdate mockSqlUpdate;
  @Mock private UpgradeContext mockUpgradeContext;
  @Mock private UpgradeReport mockUpgradeReport;
  @Mock private DataSource mockDataSource;
  @Mock private Connection mockConnection;
  @Mock private PreparedStatement mockPreparedStatement;
  @Mock private ResultSet mockResultSet;

  private CreateCdcUserStep createCdcUserStep;

  @BeforeMethod
  public void setUp() throws SQLException {
    MockitoAnnotations.openMocks(this);
    SqlSetupArgs defaultSetupArgs = mysqlArgs().cdcEnabled(true).build();
    createCdcUserStep = new CreateCdcUserStep(mockDatabase, defaultSetupArgs);
    when(mockUpgradeContext.report()).thenReturn(mockUpgradeReport);

    stubJdbc(
        mockDatabase,
        mockDataSource,
        mockConnection,
        mockPreparedStatement,
        mockResultSet,
        mockSqlUpdate);
  }

  @Test
  public void testId() {
    assertEquals(createCdcUserStep.id(), "CreateCdcUserStep");
  }

  @Test
  public void testRetryCount() {
    assertEquals(createCdcUserStep.retryCount(), 0);
  }

  @Test
  public void testExecutableSuccessWithCdcEnabled() throws SQLException {

    runStep(
        createCdcUserStep, mockUpgradeContext, "CreateCdcUserStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating CDC user...");
    verify(mockUpgradeReport).addLine("CDC user 'datahub_cdc' created successfully");
    verify(mockUpgradeReport).addLine(contains("Execution time:"));
  }

  @Test
  public void testExecutableWithCdcDisabled() throws SQLException {
    // Create a CreateCdcUserStep with CDC disabled
    SqlSetupArgs disabledCdcArgs = mysqlArgs().cdcEnabled(false).build();
    CreateCdcUserStep disabledCdcStep = new CreateCdcUserStep(mockDatabase, disabledCdcArgs);

    runStep(
        disabledCdcStep, mockUpgradeContext, "CreateCdcUserStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating CDC user...");
    verify(mockUpgradeReport).addLine("CDC user creation skipped or failed");
  }

  @Test
  public void testExecutableWithMysqlCdc() throws SQLException {
    // Create a CreateCdcUserStep with MySQL CDC user
    SqlSetupArgs mysqlCdcArgs =
        mysqlArgs().cdcEnabled(true).cdcUser("mysql_cdc").cdcPassword("mysql_cdc_pass").build();
    CreateCdcUserStep mysqlCdcStep = new CreateCdcUserStep(mockDatabase, mysqlCdcArgs);

    runStep(mysqlCdcStep, mockUpgradeContext, "CreateCdcUserStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating CDC user...");
    verify(mockUpgradeReport).addLine("CDC user 'mysql_cdc' created successfully");
    verify(mockUpgradeReport).addLine(contains("Execution time:"));
  }

  @Test
  public void testExecutableWithPostgresCdc() throws SQLException {
    // Create a CreateCdcUserStep with PostgreSQL CDC user
    SqlSetupArgs postgresCdcArgs =
        postgresArgs()
            .cdcEnabled(true)
            .cdcUser("postgres_cdc")
            .cdcPassword("postgres_cdc_pass")
            .build();
    CreateCdcUserStep postgresCdcStep = new CreateCdcUserStep(mockDatabase, postgresCdcArgs);

    runStep(
        postgresCdcStep, mockUpgradeContext, "CreateCdcUserStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating CDC user...");
    verify(mockUpgradeReport).addLine("CDC user 'postgres_cdc' created successfully");
    verify(mockUpgradeReport).addLine(contains("Execution time:"));
  }

  @Test
  public void testExecutableWithException() throws SQLException {

    // Mock PreparedStatement.executeUpdate() to throw SQLException
    when(mockPreparedStatement.executeUpdate())
        .thenThrow(new SQLException("CDC user creation failed"));

    runStep(createCdcUserStep, mockUpgradeContext, "CreateCdcUserStep", DataHubUpgradeState.FAILED);

    verify(mockUpgradeReport).addLine("Creating CDC user...");
    verify(mockUpgradeReport).addLine(contains("Error during execution:"));
  }

  @Test
  public void testContainsKey() {
    assertContainsKeyRequiresValue(createCdcUserStep::containsKey);
  }

  @Test(expectedExceptions = NullPointerException.class)
  public void testContainsKeyWithNullMap() {
    createCdcUserStep.containsKey(null, "key1");
  }

  @Test
  public void testContainsKeyWithNullKey() {
    assertContainsKeyRejectsNullKey(createCdcUserStep::containsKey);
  }

  @Test
  public void testCdcUserCreationWithCustomValues() throws SQLException {
    // Create a CreateCdcUserStep with custom CDC user
    SqlSetupArgs customCdcArgs =
        postgresArgs()
            .cdcEnabled(true)
            .cdcUser("custom_cdc_user")
            .cdcPassword("custom_cdc_password")
            .databaseName("custom_db")
            .postgresMetadataSchema("custom_db")
            .build();
    CreateCdcUserStep customCdcStep = new CreateCdcUserStep(mockDatabase, customCdcArgs);

    runStep(customCdcStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating CDC user...");
    verify(mockUpgradeReport).addLine("CDC user 'custom_cdc_user' created successfully");
    verify(mockUpgradeReport).addLine(contains("Execution time:"));
  }

  @Test
  public void testCdcUserCreationWithDefaultValues() throws SQLException {
    // Create a CreateCdcUserStep with default CDC user
    SqlSetupArgs defaultCdcArgs = mysqlArgs().cdcEnabled(true).build();
    CreateCdcUserStep defaultCdcStep = new CreateCdcUserStep(mockDatabase, defaultCdcArgs);

    runStep(defaultCdcStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating CDC user...");
    verify(mockUpgradeReport).addLine("CDC user 'datahub_cdc' created successfully");
    verify(mockUpgradeReport).addLine(contains("Execution time:"));
  }

  @Test
  public void testGetCreateCdcUserSqlPostgres() throws Exception {
    SqlSetupArgs postgresArgs =
        postgresArgs()
            .cdcEnabled(true)
            .cdcUser("postgres_cdc")
            .cdcPassword("postgres_cdc_pass")
            .build();
    CreateCdcUserStep postgresStep = new CreateCdcUserStep(mockDatabase, postgresArgs);

    // This test is now covered by DatabaseOperationsTest
    // Testing the step execution instead
    runStep(postgresStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testGetCreateCdcUserSqlMysql() throws Exception {
    SqlSetupArgs mysqlArgs =
        mysqlArgs().cdcEnabled(true).cdcUser("mysql_cdc").cdcPassword("mysql_cdc_pass").build();
    CreateCdcUserStep mysqlStep = new CreateCdcUserStep(mockDatabase, mysqlArgs);

    // This test is now covered by DatabaseOperationsTest
    // Testing the step execution instead
    runStep(mysqlStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testGetGrantCdcPrivilegesSqlPostgres() throws Exception {
    SqlSetupArgs postgresArgs =
        postgresArgs()
            .cdcEnabled(true)
            .cdcUser("postgres_cdc")
            .cdcPassword("postgres_cdc_pass")
            .build();
    CreateCdcUserStep postgresStep = new CreateCdcUserStep(mockDatabase, postgresArgs);

    // This test is now covered by DatabaseOperationsTest
    // Testing the step execution instead
    runStep(postgresStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testGetGrantCdcPrivilegesSqlMysql() throws Exception {
    SqlSetupArgs mysqlArgs =
        mysqlArgs().cdcEnabled(true).cdcUser("mysql_cdc").cdcPassword("mysql_cdc_pass").build();
    CreateCdcUserStep mysqlStep = new CreateCdcUserStep(mockDatabase, mysqlArgs);

    // This test is now covered by DatabaseOperationsTest
    // Testing the step execution instead
    runStep(mysqlStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testCreateCdcUserWithException() throws SQLException {

    // Mock PreparedStatement.executeUpdate() to throw SQLException
    when(mockPreparedStatement.executeUpdate())
        .thenThrow(new SQLException("CDC user creation failed"));

    try {
      SqlSetupArgs testArgs = mysqlArgs().cdcEnabled(true).build();
      createCdcUserStep.createCdcUser(testArgs);
      assertTrue(false, "Expected RuntimeException to be thrown");
    } catch (Exception e) {
      assertTrue(e instanceof RuntimeException);
      assertTrue(e.getMessage().contains("Failed to create CDC user"));
      assertTrue(e.getCause() instanceof SQLException);
    }
  }

  @Test
  public void testCreateCdcUserSuccess() throws SQLException {
    when(mockConnection.getAutoCommit()).thenReturn(false);

    SqlSetupArgs testArgs = mysqlArgs().cdcEnabled(true).build();
    SqlSetupResult result = createCdcUserStep.createCdcUser(testArgs);

    // MySQL: 1 create user + 5 grants
    assertCdcUserCreated(result, 6);
    InOrder order = inOrder(mockConnection);
    order.verify(mockConnection).getAutoCommit();
    order.verify(mockConnection).setAutoCommit(false);
    order.verify(mockConnection).commit();
    order.verify(mockConnection).setAutoCommit(false);
  }

  @Test
  public void testCreateCdcUserSuccessWithAutoCommitTrue() throws SQLException {
    when(mockConnection.getAutoCommit()).thenReturn(true);

    SqlSetupArgs testArgs = mysqlArgs().cdcEnabled(true).build();
    SqlSetupResult result = createCdcUserStep.createCdcUser(testArgs);

    assertNotNull(result);
    assertEquals(result.isCdcUserCreated(), true);
    InOrder order = inOrder(mockConnection);
    order.verify(mockConnection).getAutoCommit();
    order.verify(mockConnection).setAutoCommit(false);
    order.verify(mockConnection).commit();
    order.verify(mockConnection).setAutoCommit(true);
  }

  @Test
  public void testCreateCdcUserDisabled() throws SQLException {

    SqlSetupArgs testArgs = mysqlArgs().cdcEnabled(false).build();
    SqlSetupResult result = createCdcUserStep.createCdcUser(testArgs);

    assertNotNull(result);
    assertEquals(result.isCdcUserCreated(), false);
    assertTrue(result.getExecutionTimeMs() >= 0);
    verify(mockDatabase, never()).sqlUpdate(anyString());
  }

  @Test
  public void testCreateCdcUserWithPostgresComplexSql() throws SQLException {
    SqlSetupArgs testArgs = postgresArgs().cdcEnabled(true).build();
    CreateCdcUserStep postgresStep = new CreateCdcUserStep(mockDatabase, testArgs);
    SqlSetupResult result = postgresStep.createCdcUser(testArgs);

    // Postgres: 1 create user + 10 grants
    assertCdcUserCreated(result, 11);
    verify(mockConnection).prepareStatement(contains("CREATE USER \"datahub_cdc\""));
    verify(mockConnection).prepareStatement(contains("REPLICA IDENTITY FULL"));
    verify(mockConnection).prepareStatement(contains("CREATE PUBLICATION dbz_publication"));
  }

  @Test
  public void testCreateCdcUserWithMysqlSimpleSql() throws SQLException {

    SqlSetupArgs testArgs = mysqlArgs().cdcEnabled(true).build();
    SqlSetupResult result = createCdcUserStep.createCdcUser(testArgs);

    // MySQL: 1 create user + 5 grants
    assertCdcUserCreated(result, 6);
  }

  private void assertCdcUserCreated(SqlSetupResult result, int expectedStatements)
      throws SQLException {
    assertNotNull(result);
    assertEquals(result.isCdcUserCreated(), true);
    assertTrue(result.getExecutionTimeMs() >= 0);
    verify(mockDatabase).dataSource();
    verify(mockConnection, times(expectedStatements)).prepareStatement(anyString());
    verify(mockPreparedStatement, times(expectedStatements)).executeUpdate();
  }
}
