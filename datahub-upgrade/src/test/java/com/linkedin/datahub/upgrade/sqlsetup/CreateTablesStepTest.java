package com.linkedin.datahub.upgrade.sqlsetup;

import static com.linkedin.datahub.upgrade.UpgradeStepAssertions.runStep;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgsFixture.mysqlArgs;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgsFixture.postgresArgs;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupStepTestSupport.assertContainsKeyRejectsNullKey;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupStepTestSupport.assertContainsKeyRequiresValue;
import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupStepTestSupport.stubJdbc;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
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
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import javax.sql.DataSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class CreateTablesStepTest {

  @Mock private Database mockDatabase;
  @Mock private UpgradeContext mockUpgradeContext;
  @Mock private UpgradeReport mockUpgradeReport;
  @Mock private DataSource mockDataSource;
  @Mock private Connection mockConnection;
  @Mock private PreparedStatement mockPreparedStatement;
  @Mock private ResultSet mockResultSet;
  @Mock private Statement mockStatement;
  @Mock private SqlUpdate mockSqlUpdate;

  private CreateTablesStep createTablesStep;

  @BeforeMethod
  public void setUp() throws SQLException {
    MockitoAnnotations.openMocks(this);
    reset(
        mockDatabase,
        mockDataSource,
        mockConnection,
        mockPreparedStatement,
        mockResultSet,
        mockStatement,
        mockSqlUpdate,
        mockUpgradeContext,
        mockUpgradeReport);
    SqlSetupArgs defaultSetupArgs = mysqlArgs().build();
    createTablesStep = new CreateTablesStep(mockDatabase, defaultSetupArgs);
    when(mockUpgradeContext.report()).thenReturn(mockUpgradeReport);

    stubJdbc(
        mockDatabase,
        mockDataSource,
        mockConnection,
        mockPreparedStatement,
        mockResultSet,
        mockSqlUpdate);
    when(mockConnection.getAutoCommit()).thenReturn(true);
    when(mockConnection.createStatement()).thenReturn(mockStatement);
    when(mockStatement.execute(anyString())).thenReturn(false);
  }

  /**
   * Stubs JDBC prepareStatement responses for Postgres SqlSetup: database existence, optional
   * schema existence, current_schema() verification, and postSetup invalid-index checks.
   *
   * @param databaseExists answers for successive pg_database lookups on this connection; the last
   *     one repeats, and no answers means the database never exists
   */
  private static void stubPostgresPreparedStatements(
      Connection connection, String metadataSchema, boolean schemaExists, Boolean... databaseExists)
      throws SQLException {
    Deque<Boolean> databaseAnswers = new ArrayDeque<>(List.of(databaseExists));
    when(connection.getAutoCommit()).thenReturn(true);
    when(connection.prepareStatement(anyString()))
        .thenAnswer(
            invocation -> {
              String sql = invocation.getArgument(0);
              PreparedStatement ps = mock(PreparedStatement.class);
              ResultSet rs = mock(ResultSet.class);
              when(ps.executeQuery()).thenReturn(rs);
              when(ps.executeUpdate()).thenReturn(1);
              if (sql.contains("current_schema()")) {
                when(rs.next()).thenReturn(true);
                when(rs.getString(1)).thenReturn(metadataSchema);
              } else if (sql.contains("pg_namespace")) {
                when(rs.next()).thenReturn(schemaExists);
              } else if (sql.contains("pg_database")) {
                boolean exists =
                    databaseAnswers.size() > 1
                        ? databaseAnswers.poll()
                        : Boolean.TRUE.equals(databaseAnswers.peek());
                when(rs.next()).thenReturn(exists);
              } else {
                // postSetup invalid-index probe, etc.
                when(rs.next()).thenReturn(false);
              }
              return ps;
            });
  }

  @Test
  public void testId() {
    assertEquals(createTablesStep.id(), "CreateTablesStep");
  }

  @Test
  public void testRetryCount() {
    assertEquals(createTablesStep.retryCount(), 0);
  }

  @Test
  public void testExecutableSuccessWithMysql() throws SQLException {
    when(mockDatabase.dataSource()).thenReturn(mockDataSource);

    runStep(
        createTablesStep, mockUpgradeContext, "CreateTablesStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating database tables...");
    verify(mockUpgradeReport).addLine(contains("Tables created:"));
    verify(mockUpgradeReport).addLine(contains("Execution time:"));
  }

  @Test
  public void testExecutableSuccessWithPostgres() throws SQLException {
    // Create a new CreateTablesStep with PostgreSQL configuration
    SqlSetupArgs postgresSetupArgs = postgresArgs().postgresMetadataSchema("public").build();
    CreateTablesStep postgresStep = new CreateTablesStep(mockDatabase, postgresSetupArgs);
    stubPostgresPreparedStatements(mockConnection, "public", true);

    runStep(postgresStep, mockUpgradeContext, "CreateTablesStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating database tables...");
    verify(mockUpgradeReport).addLine(contains("Tables created:"));
    verify(mockUpgradeReport).addLine(contains("Execution time:"));
  }

  @Test
  public void testExecutableWithCreateDatabaseDisabled() throws SQLException {
    CreateTablesStep step =
        new CreateTablesStep(mockDatabase, mysqlArgs().createDatabase(false).build());
    runStep(step, mockUpgradeContext, "CreateTablesStep", DataHubUpgradeState.SUCCEEDED);

    verify(mockUpgradeReport).addLine("Creating database tables...");
    verify(mockUpgradeReport).addLine(contains("Tables created:"));
    verify(mockConnection, never()).prepareStatement(contains("INFORMATION_SCHEMA.SCHEMATA"));
    verify(mockConnection, never()).prepareStatement(contains("CREATE DATABASE"));
    verify(mockDatabase, atLeastOnce()).sqlUpdate(contains("CREATE TABLE IF NOT EXISTS"));
  }

  @Test
  public void testExecutableWithException() throws SQLException {

    // Mock RuntimeException to be thrown
    doThrow(new RuntimeException("Database connection failed")).when(mockSqlUpdate).execute();

    runStep(createTablesStep, mockUpgradeContext, "CreateTablesStep", DataHubUpgradeState.FAILED);

    verify(mockUpgradeReport).addLine("Creating database tables...");
    verify(mockUpgradeReport).addLine(contains("Error during execution:"));
  }

  @Test
  public void testContainsKey() {
    assertContainsKeyRequiresValue(createTablesStep::containsKey);
  }

  @Test(expectedExceptions = NullPointerException.class)
  public void testContainsKeyWithNullMap() {
    createTablesStep.containsKey(null, "key1");
  }

  @Test
  public void testContainsKeyWithNullKey() {
    assertContainsKeyRejectsNullKey(createTablesStep::containsKey);
  }

  @Test
  public void testCreateDatabaseIfNotExistsMysql() throws SQLException {

    runStep(createTablesStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);

    // Verify that PreparedStatement calls were made for database creation
    verify(mockConnection)
        .prepareStatement(contains("SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA"));
    verify(mockPreparedStatement).setString(1, "testdb");
    verify(mockPreparedStatement, times(7))
        .executeQuery(); // schema + 3 legacy drops + 2 ensureAspectIndexes + 1 collation check
    verify(mockConnection).prepareStatement(contains("CREATE DATABASE"));
    verify(mockConnection).prepareStatement("USE `testdb`");
    verify(mockPreparedStatement, times(2))
        .executeUpdate(); // Once for CREATE DATABASE, once for USE
  }

  private void assertPostgresDatabaseCreations(CreateTablesStep step, int expectedCreations)
      throws SQLException {
    runStep(step, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);

    // The step also succeeds when a lookup throws, so the counts are what prove the path taken.
    verify(mockConnection, times(2)).prepareStatement(contains("SELECT 1 FROM pg_database"));
    verify(mockConnection, times(expectedCreations)).prepareStatement(contains("CREATE DATABASE"));
    verify(mockConnection, times(expectedCreations)).prepareStatement("CREATE DATABASE \"testdb\"");
    verify(mockStatement).execute(contains("CREATE TABLE IF NOT EXISTS"));
    verify(mockDatabase, never()).sqlUpdate(anyString());
  }

  @Test
  public void testCreateDatabaseIfNotExistsPostgres() throws SQLException {
    CreateTablesStep step = new CreateTablesStep(mockDatabase, postgresArgs().build());
    stubPostgresPreparedStatements(mockConnection, "testdb", true, false, false);

    assertPostgresDatabaseCreations(step, 1);
  }

  @Test
  public void testGetCreateTableSqlPostgres() throws Exception {
    CreateTablesStep step = new CreateTablesStep(mockDatabase, postgresArgs().build());
    stubPostgresPreparedStatements(mockConnection, "testdb", true, false, false);

    assertPostgresDatabaseCreations(step, 1);
  }

  @Test
  public void testGetCreateTableSqlMysql() throws Exception {
    // This test is now covered by DatabaseOperationsTest
    // Testing the step execution instead
    runStep(createTablesStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testSelectDatabase() throws SQLException {
    // This test is now covered by DatabaseOperationsTest
    // Testing the step execution instead
    runStep(createTablesStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testCreatePostgresDatabaseDirectly() throws SQLException {
    CreateTablesStep step = new CreateTablesStep(mockDatabase, postgresArgs().build());
    stubPostgresPreparedStatements(mockConnection, "testdb", true, false, false);

    assertPostgresDatabaseCreations(step, 1);
  }

  @Test
  public void testCreatePostgresDatabaseDirectlyDatabaseExists() throws SQLException {
    CreateTablesStep step = new CreateTablesStep(mockDatabase, postgresArgs().build());
    stubPostgresPreparedStatements(mockConnection, "testdb", true, false, true);

    assertPostgresDatabaseCreations(step, 0);
  }

  @Test
  public void testCreateDatabaseIfNotExistsPostgresDatabaseExists() throws SQLException {
    // Create a CreateTablesStep with PostgreSQL database
    SqlSetupArgs postgresArgs = postgresArgs().build();
    CreateTablesStep postgresStep = new CreateTablesStep(mockDatabase, postgresArgs);
    // Override pg_database existence to true (schema verify still returns testdb)
    when(mockConnection.prepareStatement(anyString()))
        .thenAnswer(
            invocation -> {
              String sql = invocation.getArgument(0);
              PreparedStatement ps = mock(PreparedStatement.class);
              ResultSet rs = mock(ResultSet.class);
              when(ps.executeQuery()).thenReturn(rs);
              when(ps.executeUpdate()).thenReturn(1);
              if (sql.contains("current_schema()")) {
                when(rs.next()).thenReturn(true);
                when(rs.getString(1)).thenReturn("testdb");
              } else if (sql.contains("pg_database")) {
                when(rs.next()).thenReturn(true);
              } else if (sql.contains("pg_namespace")) {
                when(rs.next()).thenReturn(true);
              } else {
                when(rs.next()).thenReturn(false);
              }
              return ps;
            });

    runStep(postgresStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
    verify(mockConnection).prepareStatement(contains("SELECT 1 FROM pg_database"));
  }

  @Test
  public void testCreateDatabaseIfNotExistsMysqlDatabaseExists() throws SQLException {

    // Mock that database exists (ResultSet.next() returns true)
    when(mockResultSet.next()).thenReturn(true);
    // Legacy index counts 0 (nothing to drop); timeIndex + idx_version_urn_aspect already present;
    // final 0 = key columns already utf8mb4_bin (no collation conversion needed)
    when(mockResultSet.getInt(1)).thenReturn(0, 0, 0, 1, 1, 0);

    runStep(createTablesStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
    verify(mockConnection)
        .prepareStatement(contains("SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA"));
    verify(mockPreparedStatement).setString(1, "testdb");
    verify(mockPreparedStatement, times(7))
        .executeQuery(); // schema + 3 legacy + 2 ensureAspectIndexes + 1 collation check
  }

  @Test
  public void testCreateDatabaseIfNotExistsPostgresDatabaseCheckFails() throws SQLException {
    // Create a CreateTablesStep with PostgreSQL database
    SqlSetupArgs postgresArgs = postgresArgs().build();
    CreateTablesStep postgresStep = new CreateTablesStep(mockDatabase, postgresArgs);
    when(mockConnection.prepareStatement(anyString()))
        .thenAnswer(
            invocation -> {
              String sql = invocation.getArgument(0);
              PreparedStatement ps = mock(PreparedStatement.class);
              if (sql.contains("pg_database")) {
                when(ps.executeQuery()).thenThrow(new SQLException("Check failed"));
                return ps;
              }
              ResultSet rs = mock(ResultSet.class);
              when(ps.executeQuery()).thenReturn(rs);
              when(ps.executeUpdate()).thenReturn(1);
              if (sql.contains("current_schema()")) {
                when(rs.next()).thenReturn(true);
                when(rs.getString(1)).thenReturn("testdb");
              } else if (sql.contains("pg_namespace")) {
                // CREATE SCHEMA ran on the table connection; later setSearchPath checks existence.
                when(rs.next()).thenReturn(true);
              } else {
                when(rs.next()).thenReturn(false);
              }
              return ps;
            });

    runStep(postgresStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
    verify(mockConnection).prepareStatement(contains("SELECT 1 FROM pg_database"));
  }

  @Test
  public void testCreateDatabaseIfNotExistsMysqlDatabaseCheckFails() throws SQLException {

    // First executeQuery (schema existence check) fails; fallback create path runs.
    // Subsequent executeQuery calls are from dropLegacyAspectTableIndexes and must succeed.
    when(mockPreparedStatement.executeQuery())
        .thenThrow(new SQLException("Check failed"))
        .thenReturn(mockResultSet)
        .thenReturn(mockResultSet)
        .thenReturn(mockResultSet)
        .thenReturn(mockResultSet)
        .thenReturn(mockResultSet)
        .thenReturn(mockResultSet);
    when(mockResultSet.next()).thenReturn(false);

    runStep(createTablesStep, mockUpgradeContext, DataHubUpgradeState.SUCCEEDED);
    verify(mockConnection)
        .prepareStatement(contains("SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA"));
    verify(mockPreparedStatement).setString(1, "testdb");
    verify(mockPreparedStatement, times(7)).executeQuery();
  }

  @Test
  public void testCreateTablesMysqlAcquiresFiveConnectionsWhenCreateDatabaseEnabled()
      throws SQLException {
    SqlSetupArgs args = mysqlArgs().build();
    CreateTablesStep step = new CreateTablesStep(mockDatabase, args);

    SqlSetupResult result = step.createTables(args);

    assertEquals(result.getTablesCreated(), 1);
    assertTrue(result.getExecutionTimeMs() >= 0);
    // createDatabase + selectDatabase + dropLegacyIndexes + ensureAspectIndexes + ensureCollation
    verify(mockDataSource, times(5)).getConnection();
  }

  @Test
  public void testCreateTablesMysqlAcquiresFourConnectionsWhenCreateDatabaseDisabled()
      throws SQLException {
    SqlSetupArgs args = mysqlArgs().createDatabase(false).build();
    CreateTablesStep step = new CreateTablesStep(mockDatabase, args);

    step.createTables(args);

    // selectDatabase + dropLegacyIndexes + ensureAspectIndexes + ensureCollation
    verify(mockDataSource, times(4)).getConnection();
  }

  @Test
  public void testCreateTablesPostgresRunsConcurrentDropAndEnsureIndexStatements()
      throws SQLException {
    SqlSetupArgs args = postgresArgs().build();

    Connection createDbConn = mock(Connection.class);
    Connection selectConn = mock(Connection.class);
    Connection schemaAndTableConn = mock(Connection.class);
    Connection dropLegacyConn = mock(Connection.class);
    Connection ensureIndexesConn = mock(Connection.class);
    Connection collationConn = mock(Connection.class);
    Statement schemaAndTableStmt = mock(Statement.class);
    Statement dropLegacyStmt = mock(Statement.class);
    Statement ensureIndexesStmt = mock(Statement.class);
    Statement collationStmt = mock(Statement.class);

    when(mockDataSource.getConnection())
        .thenReturn(createDbConn)
        .thenReturn(selectConn)
        .thenReturn(schemaAndTableConn)
        .thenReturn(dropLegacyConn)
        .thenReturn(ensureIndexesConn)
        .thenReturn(collationConn);

    stubPostgresPreparedStatements(createDbConn, "testdb", true);
    stubPostgresPreparedStatements(selectConn, "testdb", true);
    stubPostgresPreparedStatements(schemaAndTableConn, "testdb", true);
    stubPostgresPreparedStatements(dropLegacyConn, "testdb", true);
    stubPostgresPreparedStatements(ensureIndexesConn, "testdb", true);
    stubPostgresPreparedStatements(collationConn, "testdb", true);

    when(schemaAndTableConn.createStatement()).thenReturn(schemaAndTableStmt);
    when(dropLegacyConn.createStatement()).thenReturn(dropLegacyStmt);
    when(ensureIndexesConn.createStatement()).thenReturn(ensureIndexesStmt);
    when(collationConn.createStatement()).thenReturn(collationStmt);
    when(schemaAndTableStmt.execute(anyString())).thenReturn(false);
    when(dropLegacyStmt.execute(anyString())).thenReturn(false);
    when(ensureIndexesStmt.execute(anyString())).thenReturn(false);

    CreateTablesStep step = new CreateTablesStep(mockDatabase, args);
    step.createTables(args);

    // CREATE TABLE must share the schema/search_path connection (not Ebean sqlUpdate / other
    // pool connections).
    verify(mockDatabase, never()).sqlUpdate(anyString());
    verify(schemaAndTableStmt).execute("CREATE SCHEMA IF NOT EXISTS testdb");
    verify(schemaAndTableStmt).execute("SET search_path TO testdb, public");
    verify(schemaAndTableStmt).execute(contains("CREATE TABLE IF NOT EXISTS"));
    verify(dropLegacyStmt).execute("SET search_path TO testdb, public");
    verify(dropLegacyStmt).execute("DROP INDEX CONCURRENTLY IF EXISTS urnindex");
    verify(dropLegacyStmt).execute("DROP INDEX CONCURRENTLY IF EXISTS aspectindex");
    verify(dropLegacyStmt).execute("DROP INDEX CONCURRENTLY IF EXISTS versionindex");
    verify(dropLegacyStmt, never()).execute(contains("CREATE TABLE"));
    verify(ensureIndexesStmt).execute("SET search_path TO testdb, public");
    verify(ensureIndexesStmt)
        .execute(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS timeIndex ON metadata_aspect_v2 (createdon);");
    verify(ensureIndexesStmt)
        .execute(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_v0_urn_aspect ON metadata_aspect_v2 (urn, aspect) WHERE version = 0;");
    verify(ensureIndexesStmt)
        .execute(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_corpuser_aspect_v0 ON metadata_aspect_v2 (urn, aspect) WHERE urn LIKE 'urn:li:corpuser:%' AND version = 0;");
    verify(ensureIndexesStmt)
        .execute(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_corpgroup_aspect_v0 ON metadata_aspect_v2 (urn, aspect) WHERE urn LIKE 'urn:li:corpGroup:%' AND version = 0;");
    verify(ensureIndexesStmt, never()).execute(contains("CREATE TABLE"));
    verify(collationStmt).execute("SET search_path TO testdb, public");
  }

  @Test
  public void testCreateTablesPostgresSkipsCreateSchemaWhenDisabled() throws SQLException {
    SqlSetupArgs args = postgresArgs().createSchema(false).postgresMetadataSchema("dhub").build();
    stubPostgresPreparedStatements(mockConnection, "dhub", true);
    CreateTablesStep step = new CreateTablesStep(mockDatabase, args);

    step.createTables(args);

    verify(mockStatement, never()).execute(contains("CREATE SCHEMA"));
    verify(mockStatement, atLeastOnce()).execute("SET search_path TO dhub, public");
    verify(mockStatement).execute(contains("CREATE TABLE IF NOT EXISTS"));
  }

  @Test
  public void testCreateTablesPostgresFailsWhenPreProvisionedSchemaMissing() throws SQLException {
    SqlSetupArgs args =
        postgresArgs()
            .createDatabase(false)
            .createSchema(false)
            .postgresMetadataSchema("dhub")
            .build();
    stubPostgresPreparedStatements(mockConnection, "dhub", false);
    CreateTablesStep step = new CreateTablesStep(mockDatabase, args);

    try {
      step.createTables(args);
      throw new AssertionError("Expected SQLException for missing pre-provisioned schema");
    } catch (SQLException e) {
      assertTrue(e.getMessage().contains("does not exist"));
    }
    verify(mockStatement, never()).execute(contains("CREATE TABLE"));
  }

  @Test
  public void testCreateTablesPostgresWithSchemaVersionAcquiresSeventhConnectionAndRunsPostSetup()
      throws SQLException {
    SqlSetupArgs args = postgresArgs().createSchemaVersionIndex(true).build();
    stubPostgresPreparedStatements(mockConnection, "testdb", true);
    CreateTablesStep step = new CreateTablesStep(mockDatabase, args);

    step.createTables(args);

    // createDatabase + selectDatabase + ensureSchema/createTables + dropLegacyIndexes
    // + ensureAspectIndexes + ensureCollation + postSetup
    verify(mockDataSource, times(7)).getConnection();
    // ensureSchema+CREATE TABLE (3) + setSearchPath+3 drops (4) + setSearchPath+4 indexes (5)
    // + setSearchPath for collation (1) + setSearchPath+CREATE INDEX (2) = 15
    verify(mockStatement, times(15)).execute(anyString());
    verify(mockStatement)
        .execute(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS schemaVersionIndex ON metadata_aspect_v2 ((systemmetadata::jsonb ->> 'schemaVersion'));");
  }
}
