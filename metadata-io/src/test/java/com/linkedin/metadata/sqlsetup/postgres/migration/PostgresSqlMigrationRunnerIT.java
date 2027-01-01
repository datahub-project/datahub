package com.linkedin.metadata.sqlsetup.postgres.migration;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.PostgresTestUtils;
import com.linkedin.metadata.sqlsetup.postgres.PostgresSqlSetupSession;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class PostgresSqlMigrationRunnerIT {

  private PostgreSQLContainer<?> postgres;
  private PostgresTestUtils.IntegrationNamespace ns;

  @BeforeClass
  public void setUp() {
    postgres = PostgresTestUtils.startPostgres();
    ns = PostgresTestUtils.newIntegrationNamespace("sql_migration");
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    if (postgres != null) {
      // shared container; no stop
    }
  }

  @Test
  public void migrateAppliesVersionedAndRepeatable() throws Exception {
    SqlMigrationModule module =
        SqlMigrationModule.builder()
            .migrationNamespace("testfixture")
            .targetSchema(ns.getSchema())
            .classpathLocation("sqlsetup/testfixture/migrations")
            .ledgerTableName(ns.getTablePrefix() + "_schema_migration")
            .tokenReplacement("__PREFIX__", ns.getTablePrefix())
            .build();

    try (Connection connection = postgres.createConnection("")) {
      connection.setAutoCommit(true);
      SqlMigrationResult first = PostgresSqlMigrationRunner.migrate(connection, module);
      assertEquals(first.getApplied().size(), 3);
      assertTrue(first.getSkipped().isEmpty());

      SqlMigrationResult second = PostgresSqlMigrationRunner.migrate(connection, module);
      assertEquals(second.getApplied().size(), 0);
      assertEquals(second.getSkipped().size(), 3);

      PostgresSqlSetupSession.ensureSchemaAndSearchPath(connection, ns.getSchema());
      try (Statement st = connection.createStatement();
          ResultSet rs =
              st.executeQuery(
                  "SELECT COUNT(*) FROM "
                      + PostgresSqlUtils.quotePgIdentifier(
                          ns.getTablePrefix() + "_schema_migration"))) {
        assertTrue(rs.next());
        assertEquals(rs.getInt(1), 3);
      }
    }
  }

  @Test
  public void migrateFailsWhenVersionedChecksumChanges() throws Exception {
    PostgresTestUtils.IntegrationNamespace isolated =
        PostgresTestUtils.newIntegrationNamespace("sql_mig_chk");
    SqlMigrationModule module =
        SqlMigrationModule.builder()
            .migrationNamespace("testfixture_chk")
            .targetSchema(isolated.getSchema())
            .classpathLocation("sqlsetup/testfixture/migrations")
            .ledgerTableName(isolated.getTablePrefix() + "_schema_migration")
            .tokenReplacement("__PREFIX__", isolated.getTablePrefix())
            .build();

    try (Connection connection = postgres.createConnection("")) {
      connection.setAutoCommit(true);
      PostgresSqlMigrationRunner.migrate(connection, module);
      addRemovedRepeatable(connection, isolated, "R__removed");

      SqlMigrationModule tampered =
          SqlMigrationModule.builder()
              .migrationNamespace("testfixture_chk")
              .targetSchema(isolated.getSchema())
              .classpathLocation("sqlsetup/testfixture/migrations")
              .ledgerTableName(isolated.getTablePrefix() + "_schema_migration")
              .tokenReplacement("__PREFIX__", isolated.getTablePrefix() + "_x")
              .build();

      try {
        PostgresSqlMigrationRunner.migrate(connection, tampered);
        throw new AssertionError("expected checksum conflict");
      } catch (SqlMigrationException expected) {
        assertTrue(expected.getMessage().contains("different checksum"));
      }
      assertTrue(connection.getAutoCommit());
      assertEquals(
          rank(connection, isolated, "R__removed"), 4, "a failed migration changes nothing");
    }
  }

  @Test
  public void migrateKeepsRowsOfScriptsRemovedInDifferentReleases() throws Exception {
    PostgresTestUtils.IntegrationNamespace isolated =
        PostgresTestUtils.newIntegrationNamespace("sql_mig_removed");
    SqlMigrationModule module =
        SqlMigrationModule.builder()
            .migrationNamespace("testfixture_removed")
            .targetSchema(isolated.getSchema())
            .classpathLocation("sqlsetup/testfixture/migrations")
            .ledgerTableName(isolated.getTablePrefix() + "_schema_migration")
            .tokenReplacement("__PREFIX__", isolated.getTablePrefix())
            .build();

    try (Connection connection = postgres.createConnection("")) {
      PostgresSqlMigrationRunner.migrate(connection, module);
      for (String removed : List.of("R__removed_first", "R__removed_later")) {
        addRemovedRepeatable(connection, isolated, removed);
        PostgresSqlMigrationRunner.migrate(connection, module);
      }

      assertTrue(rank(connection, isolated, "R__removed_first") < 0);
      assertTrue(rank(connection, isolated, "R__removed_later") < 0);
      assertEquals(rank(connection, isolated, "R__repeatable"), 3);
    }
  }

  @Test
  public void migrateRejectsTheSchemaOfANewerRelease() throws Exception {
    PostgresTestUtils.IntegrationNamespace isolated =
        PostgresTestUtils.newIntegrationNamespace("sql_mig_newer");
    SqlMigrationModule module =
        SqlMigrationModule.builder()
            .migrationNamespace("testfixture_newer")
            .targetSchema(isolated.getSchema())
            .classpathLocation("sqlsetup/testfixture/migrations")
            .ledgerTableName(isolated.getTablePrefix() + "_schema_migration")
            .tokenReplacement("__PREFIX__", isolated.getTablePrefix())
            .build();

    try (Connection connection = postgres.createConnection("");
        Statement statement = connection.createStatement()) {
      PostgresSqlMigrationRunner.migrate(connection, module);
      statement.execute(
          "UPDATE " + ledger(isolated) + " SET version_rank = 4 WHERE version = 'R__repeatable'");
      statement.execute(
          "INSERT INTO "
              + ledger(isolated)
              + " (version_rank, version, description, type, script_name, checksum,"
              + " execution_time_ms, success) VALUES (3, 'V900', 'd', 'VERSIONED', 's', 'c', 1,"
              + " true)");

      SqlMigrationException e =
          expectThrows(
              SqlMigrationException.class,
              () -> PostgresSqlMigrationRunner.migrate(connection, module));

      assertTrue(e.getMessage().contains("[V900]"), e.getMessage());
      assertEquals(rank(connection, isolated, "R__repeatable"), 4, "nothing is changed");
    }
  }

  /** The ledger row of a script that an earlier release had after the ones of the fixture. */
  private static void addRemovedRepeatable(
      Connection connection, PostgresTestUtils.IntegrationNamespace namespace, String version)
      throws Exception {
    try (Statement statement = connection.createStatement()) {
      statement.execute(
          "INSERT INTO "
              + ledger(namespace)
              + " (version_rank, version, description, type, script_name, checksum,"
              + " execution_time_ms, success) VALUES (4, '"
              + version
              + "', 'd', 'REPEATABLE', 's', 'c', 1, true)");
    }
  }

  private static int rank(
      Connection connection, PostgresTestUtils.IntegrationNamespace namespace, String version)
      throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet rs =
            statement.executeQuery(
                "SELECT version_rank FROM "
                    + ledger(namespace)
                    + " WHERE version = '"
                    + version
                    + "'")) {
      assertTrue(rs.next());
      return rs.getInt(1);
    }
  }

  private static String ledger(PostgresTestUtils.IntegrationNamespace namespace) {
    return PostgresSqlUtils.quotePgIdentifier(namespace.getSchema())
        + "."
        + PostgresSqlUtils.quotePgIdentifier(namespace.getTablePrefix() + "_schema_migration");
  }
}
