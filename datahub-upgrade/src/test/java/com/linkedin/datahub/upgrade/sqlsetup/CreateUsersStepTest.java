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
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class CreateUsersStepTest {

  @Mock private Database mockDatabase;
  @Mock private SqlUpdate mockSqlUpdate;
  @Mock private UpgradeContext mockUpgradeContext;
  @Mock private UpgradeReport mockUpgradeReport;
  @Mock private DataSource mockDataSource;
  @Mock private Connection mockConnection;
  @Mock private PreparedStatement mockPreparedStatement;
  @Mock private ResultSet mockResultSet;

  private CreateUsersStep createUsersStep;

  @BeforeMethod
  public void setUp() throws SQLException {
    MockitoAnnotations.openMocks(this);
    SqlSetupArgs defaultSetupArgs =
        mysqlArgs()
            .createUser(true)
            .createUserUsername("testuser")
            .createUserPassword("testpass")
            .build();
    createUsersStep = new CreateUsersStep(mockDatabase, defaultSetupArgs);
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
    assertEquals(createUsersStep.id(), "CreateUsersStep");
  }

  @Test
  public void testRetryCount() {
    assertEquals(createUsersStep.retryCount(), 0);
  }

  @Test
  public void testExecutableSuccess() throws SQLException {

    runStep(createUsersStep, mockUpgradeContext, "CreateUsersStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating database users...");
    verify(mockUpgradeReport).addLine(contains("Users created:"));
    verify(mockUpgradeReport).addLine(contains("Execution time:"));
  }

  @Test
  public void testExecutableWithCreateUsersDisabled() throws SQLException {
    // Create a CreateUsersStep with user creation disabled
    SqlSetupArgs disabledUserArgs = mysqlArgs().createUser(false).build();
    CreateUsersStep disabledUserStep = new CreateUsersStep(mockDatabase, disabledUserArgs);

    runStep(disabledUserStep, mockUpgradeContext, "CreateUsersStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating database users...");
    verify(mockUpgradeReport).addLine("Users created: 0");
  }

  @Test
  public void testExecutableWithIamAuth() throws SQLException {
    CreateUsersStep step =
        new CreateUsersStep(
            mockDatabase,
            mysqlArgs()
                .createUser(true)
                .iamAuthEnabled(true)
                .createUserUsername("testuser")
                .build());
    runStep(step, mockUpgradeContext, "CreateUsersStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating database users...");
    verify(mockUpgradeReport).addLine("Users created: 1");
    verify(mockConnection).prepareStatement(contains("IDENTIFIED WITH AWSAuthenticationPlugin"));
  }

  @Test
  public void testExecutableWithPostgresTraditional() throws SQLException {
    CreateUsersStep step =
        new CreateUsersStep(
            mockDatabase,
            postgresArgs()
                .createUser(true)
                .createUserUsername("testuser")
                .createUserPassword("testpass")
                .build());
    runStep(step, mockUpgradeContext, "CreateUsersStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating database users...");
    verify(mockUpgradeReport).addLine("Users created: 1");
    verify(mockConnection).prepareStatement(contains("WITH PASSWORD 'testpass'"));
    verify(mockConnection, never()).prepareStatement("FLUSH PRIVILEGES");
  }

  @Test
  public void testExecutableWithPostgresIam() throws SQLException {
    CreateUsersStep step =
        new CreateUsersStep(
            mockDatabase,
            postgresArgs()
                .createUser(true)
                .iamAuthEnabled(true)
                .createUserUsername("testuser")
                .build());
    runStep(step, mockUpgradeContext, "CreateUsersStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating database users...");
    verify(mockUpgradeReport).addLine("Users created: 1");
    verify(mockConnection).prepareStatement(contains("GRANT rds_iam TO \"testuser\""));
    verify(mockConnection, never()).prepareStatement("FLUSH PRIVILEGES");
  }

  @Test
  public void testExecutableWithException() throws SQLException {

    // Mock PreparedStatement.executeUpdate() to throw SQLException
    when(mockPreparedStatement.executeUpdate())
        .thenThrow(new SQLException("Database connection failed"));

    runStep(createUsersStep, mockUpgradeContext, "CreateUsersStep", DataHubUpgradeState.FAILED);

    verify(mockUpgradeReport).addLine("Creating database users...");
    verify(mockUpgradeReport).addLine(contains("Error during execution:"));
  }

  @Test
  public void testContainsKey() {
    assertContainsKeyRequiresValue(createUsersStep::containsKey);
  }

  @Test(expectedExceptions = NullPointerException.class)
  public void testContainsKeyWithNullMap() {
    createUsersStep.containsKey(null, "key1");
  }

  @Test
  public void testContainsKeyWithNullKey() {
    assertContainsKeyRejectsNullKey(createUsersStep::containsKey);
  }

  @Test
  public void testCreateIamUser() throws SQLException {

    SqlSetupResult result = new SqlSetupResult();
    SqlSetupArgs testArgs =
        mysqlArgs().createUser(true).iamAuthEnabled(true).createUserUsername("testuser").build();
    createUsersStep.createIamUser(testArgs, result);

    assertEquals(result.getUsersCreated(), 1);
    // Verify PreparedStatement approach - should call dataSource() and prepareStatement()
    // Three statements: CREATE USER, GRANT PRIVILEGES, FLUSH PRIVILEGES (for MySQL)
    verify(mockDatabase).dataSource();
    verify(mockConnection, times(3)).prepareStatement(anyString());
    verify(mockPreparedStatement, times(3)).executeUpdate();
  }

  @Test
  public void testCreateTraditionalUser() throws SQLException {

    SqlSetupResult result = new SqlSetupResult();
    SqlSetupArgs testArgs =
        mysqlArgs()
            .createUser(true)
            .createUserUsername("testuser")
            .createUserPassword("testpass")
            .build();
    createUsersStep.createTraditionalUser(testArgs, result);

    assertEquals(result.getUsersCreated(), 1);
    // Verify PreparedStatement approach - should call dataSource() and prepareStatement()
    // Three statements: CREATE USER, GRANT PRIVILEGES, FLUSH PRIVILEGES (for MySQL)
    verify(mockDatabase).dataSource();
    verify(mockConnection, times(3)).prepareStatement(anyString());
    verify(mockPreparedStatement, times(3)).executeUpdate();
  }

  @Test
  public void testGetCreateIamUserSqlPostgres() throws Exception {
    CreateUsersStep step =
        new CreateUsersStep(
            mockDatabase,
            postgresArgs()
                .createUser(true)
                .iamAuthEnabled(true)
                .createUserUsername("testuser")
                .build());
    runStep(step, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
    verify(mockConnection).prepareStatement(contains("GRANT rds_iam TO \"testuser\""));
    verify(mockConnection, never()).prepareStatement("FLUSH PRIVILEGES");
  }

  @Test
  public void testGetCreateIamUserSqlMysql() throws Exception {
    CreateUsersStep step =
        new CreateUsersStep(
            mockDatabase,
            mysqlArgs()
                .createUser(true)
                .iamAuthEnabled(true)
                .createUserUsername("testuser")
                .build());
    runStep(step, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
    verify(mockConnection).prepareStatement(contains("IDENTIFIED WITH AWSAuthenticationPlugin"));
  }

  @Test
  public void testGetCreateTraditionalUserSqlPostgres() throws Exception {
    CreateUsersStep step =
        new CreateUsersStep(
            mockDatabase,
            postgresArgs()
                .createUser(true)
                .createUserUsername("testuser")
                .createUserPassword("testpass")
                .build());
    runStep(step, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
    verify(mockConnection).prepareStatement(contains("WITH PASSWORD 'testpass'"));
    verify(mockConnection, never()).prepareStatement("FLUSH PRIVILEGES");
  }

  @Test
  public void testGetCreateTraditionalUserSqlMysql() throws Exception {

    // This test is now covered by DatabaseOperationsTest
    // Testing the step execution instead
    runStep(createUsersStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testGetGrantPrivilegesSqlPostgres() throws Exception {
    CreateUsersStep step =
        new CreateUsersStep(
            mockDatabase,
            postgresArgs()
                .createUser(true)
                .createUserUsername("testuser")
                .createUserPassword("testpass")
                .build());
    runStep(step, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
    verify(mockConnection)
        .prepareStatement(contains("GRANT ALL PRIVILEGES ON DATABASE \"testdb\" TO \"testuser\""));
    verify(mockConnection, never()).prepareStatement("FLUSH PRIVILEGES");
  }

  @Test
  public void testGetGrantPrivilegesSqlMysql() throws Exception {

    // This test is now covered by DatabaseOperationsTest
    // Testing the step execution instead
    runStep(createUsersStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testCreateUsersWithIamAuth() throws SQLException {
    SqlSetupArgs testArgs =
        mysqlArgs().createUser(true).iamAuthEnabled(true).createUserUsername("testuser").build();
    SqlSetupResult result = createUsersStep.createUsers(testArgs);

    assertNotNull(result);
    assertEquals(result.getUsersCreated(), 1);
    assertTrue(result.getExecutionTimeMs() >= 0);
    verify(mockConnection).prepareStatement(contains("IDENTIFIED WITH AWSAuthenticationPlugin"));
  }

  @Test
  public void testCreateUsersWithTraditionalAuth() throws SQLException {

    SqlSetupArgs testArgs =
        mysqlArgs()
            .createUser(true)
            .createUserUsername("testuser")
            .createUserPassword("testpass")
            .build();
    SqlSetupResult result = createUsersStep.createUsers(testArgs);

    assertNotNull(result);
    assertEquals(result.getUsersCreated(), 1);
    assertTrue(result.getExecutionTimeMs() >= 0);
  }

  @Test
  public void testCreateUsersDisabled() throws SQLException {

    SqlSetupArgs testArgs =
        mysqlArgs()
            .createUser(false)
            .createUserUsername("testuser")
            .createUserPassword("testpass")
            .build();
    SqlSetupResult result = createUsersStep.createUsers(testArgs);

    assertNotNull(result);
    assertEquals(result.getUsersCreated(), 0);
    assertTrue(result.getExecutionTimeMs() >= 0);
  }

  @Test
  public void testCreateIamUserWithException() throws SQLException {

    // Mock PreparedStatement.executeUpdate() to throw SQLException
    when(mockPreparedStatement.executeUpdate()).thenThrow(new SQLException("User creation failed"));

    SqlSetupResult result = new SqlSetupResult();
    try {
      SqlSetupArgs testArgs =
          mysqlArgs().createUser(true).iamAuthEnabled(true).createUserUsername("testuser").build();
      createUsersStep.createIamUser(testArgs, result);
      assertTrue(false, "Expected SQLException to be thrown");
    } catch (Exception e) {
      assertTrue(e instanceof SQLException);
    }
  }

  @Test
  public void testCreateTraditionalUserWithException() throws SQLException {

    // Mock PreparedStatement.executeUpdate() to throw SQLException
    when(mockPreparedStatement.executeUpdate()).thenThrow(new SQLException("User creation failed"));

    SqlSetupResult result = new SqlSetupResult();
    try {
      SqlSetupArgs testArgs =
          mysqlArgs()
              .createUser(true)
              .createUserUsername("testuser")
              .createUserPassword("testpass")
              .build();
      createUsersStep.createTraditionalUser(testArgs, result);
      assertTrue(false, "Expected SQLException to be thrown");
    } catch (Exception e) {
      assertTrue(e instanceof SQLException);
    }
  }
}
