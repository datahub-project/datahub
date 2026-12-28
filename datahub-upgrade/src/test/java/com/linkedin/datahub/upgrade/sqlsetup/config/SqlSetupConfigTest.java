package com.linkedin.datahub.upgrade.sqlsetup.config;

import static com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgsFixture.mysqlArgs;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.datahub.upgrade.sqlsetup.SqlSetup;
import com.linkedin.datahub.upgrade.sqlsetup.SqlSetupArgs;
import com.linkedin.metadata.config.postgres.DatabaseType;
import com.linkedin.metadata.config.postgres.PgQueueSetupOptions;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.ebean.Database;
import java.lang.reflect.Field;
import java.util.List;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SqlSetupConfigTest {

  private static final String BANDS_JSON =
      "[{\"range\":[0,3],\"weight\":70},{\"range\":[4,6],\"weight\":20},{\"range\":[7,9],\"weight\":10}]";

  @Mock private Database mockDatabase;

  private SqlSetupConfig sqlSetupConfig;

  @BeforeMethod
  public void setUp() {
    MockitoAnnotations.openMocks(this);
    sqlSetupConfig = new SqlSetupConfig();

    // Clear all system properties that might interfere between tests
    clearSystemProperties();
  }

  @AfterClass
  public static void tearDownClass() {
    // Clean up system properties after all tests in this class have run
    clearSystemProperties();
  }

  private static void clearSystemProperties() {
    // Clear all system properties used in tests
    System.clearProperty("CREATE_USER");
    System.clearProperty("CREATE_USER_USERNAME");
    System.clearProperty("CREATE_USER_PASSWORD");
    System.clearProperty("DB_TYPE");
    System.clearProperty("CREATE_TABLES");
    System.clearProperty("CREATE_DB");
    System.clearProperty("CREATE_SCHEMA");
    System.clearProperty("CDC_MCL_PROCESSING_ENABLED");
    System.clearProperty("CDC_USER");
    System.clearProperty("CDC_PASSWORD");
    System.clearProperty("ebean.createUserUsername");
    System.clearProperty("ebean.createUserPassword");
  }

  @Test
  public void testOperationContext() {
    OperationContext operationContext = sqlSetupConfig.operationContext();

    assertNotNull(operationContext);
    assertTrue(operationContext instanceof OperationContext);
  }

  @Test
  public void testCreateSetupArgsWithMysql() {
    // Set up environment variables for MySQL
    sqlSetupConfig.setEbeanUrl("jdbc:mysql://localhost:3306/testdb");
    System.setProperty("CREATE_USER", "true");
    System.setProperty("CREATE_USER_USERNAME", "mysqluser");
    System.setProperty("CREATE_USER_PASSWORD", "mysqlpass");

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertConnection(args, DatabaseType.MYSQL, "localhost", 3306, "testdb");
    assertEquals(args.getCreateUserUsername(), "mysqluser");
    assertEquals(args.getCreateUserPassword(), "mysqlpass");
    assertEquals(args.isIamAuthEnabled(), false);
    PostgresSqlSetupProperties pg = new PostgresSqlSetupProperties();
    assertFalse(pg.getPgQueue().isEnabled());
    assertNull(pg.buildPgQueueOptions());
  }

  @Test
  public void testCreateSetupArgsWithPostgres() {
    // Set up environment variables for PostgreSQL
    sqlSetupConfig.setEbeanUrl("jdbc:postgresql://postgreshost:5432/postgresdb");
    System.setProperty("CREATE_USER", "true");
    System.setProperty("CREATE_USER_USERNAME", "postgresuser");
    System.setProperty("CREATE_USER_PASSWORD", "postgrespass");

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertConnection(args, DatabaseType.POSTGRES, "postgreshost", 5432, "postgresdb");
    assertEquals(args.getCreateUserUsername(), "postgresuser");
    assertEquals(args.getCreateUserPassword(), "postgrespass");
    assertEquals(args.isIamAuthEnabled(), false);
    PostgresSqlSetupProperties pg = new PostgresSqlSetupProperties();
    assertFalse(pg.getPgQueue().isEnabled());
    assertNull(pg.buildPgQueueOptions());
  }

  @Test
  public void testCreateSetupArgsWithEnvironmentVariables() {
    // Set up environment variables
    System.setProperty("CREATE_TABLES", "true");
    System.setProperty("CREATE_DB", "false");
    System.setProperty("CREATE_SCHEMA", "false");
    System.setProperty("CREATE_USER", "true");
    System.setProperty("CREATE_USER_USERNAME", "testuser");
    // Note: No password set means IAM authentication will be used
    System.setProperty("CDC_MCL_PROCESSING_ENABLED", "true");
    System.setProperty("CDC_USER", "custom_cdc");
    System.setProperty("CDC_PASSWORD", "custom_cdc_pass");
    // Ensure ebean.url is set (required)
    sqlSetupConfig.setEbeanUrl("jdbc:mysql://localhost:3306/datahub");

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertNotNull(args);
    assertEquals(args.isCreateTables(), true);
    assertEquals(args.isCreateDatabase(), false);
    assertEquals(args.isCreateSchema(), false);
    assertEquals(args.isCreateUser(), true);
    assertEquals(args.isCdcEnabled(), true);
    assertEquals(args.getCdcUser(), "custom_cdc");
    assertEquals(args.getCdcPassword(), "custom_cdc_pass");
    assertEquals(args.isIamAuthEnabled(), true);
    assertEquals(args.getCreateUserUsername(), "testuser");
    assertEquals(args.getCreateUserPassword(), null); // No password for IAM auth
  }

  @Test
  public void testCreateSetupArgsWithDefaultValues() {
    // Clear environment variables to test defaults
    System.clearProperty("CREATE_TABLES");
    System.clearProperty("CREATE_DB");
    System.clearProperty("CREATE_SCHEMA");
    System.clearProperty("CREATE_USER");
    System.clearProperty("CDC_MCL_PROCESSING_ENABLED");
    System.clearProperty("CDC_USER");
    System.clearProperty("CDC_PASSWORD");

    // Ensure ebean.url is set (required)
    sqlSetupConfig.setEbeanUrl("jdbc:mysql://localhost:3306/datahub");

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertNotNull(args);
    assertEquals(args.isCreateTables(), true); // Default value
    assertEquals(args.isCreateDatabase(), true); // Default value
    assertEquals(args.isCreateSchema(), true); // Default value
    assertEquals(args.isCreateUser(), false); // Default value
    assertEquals(args.isCdcEnabled(), false); // Default value
    assertEquals(args.getCdcUser(), "datahub_cdc"); // Default value
    assertEquals(args.getCdcPassword(), "datahub_cdc"); // Default value
  }

  @Test
  public void testCreateInstance() {
    SqlSetupArgs setupArgs =
        new SqlSetupArgs(
            true, // createTables
            true, // createDatabase
            true, // createSchema
            false, // createUser
            false, // iamAuthEnabled
            DatabaseType.MYSQL, // dbType
            false, // cdcEnabled
            "datahub_cdc", // cdcUser
            "datahub_cdc", // cdcPassword
            null, // createUserUsername
            null, // createUserPassword
            "localhost", // host
            0, // port
            "datahub", // databaseName
            null, // postgresMetadataSchema
            false, // createSchemaVersionIndex
            null);

    SqlSetup sqlSetup = sqlSetupConfig.createInstance(mockDatabase, setupArgs);

    assertNotNull(sqlSetup);
    assertTrue(sqlSetup instanceof SqlSetup);
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testCreateNotImplInstance() {
    sqlSetupConfig.createNotImplInstance();
  }

  @Test
  public void testDetectDatabaseTypeFromExplicitDbType() {
    sqlSetupConfig.setEbeanUrl("jdbc:postgresql://localhost:5432/testdb");

    DatabaseType dbType = sqlSetupConfig.detectDatabaseType();
    assertEquals(dbType, DatabaseType.POSTGRES);
  }

  @Test
  public void testDetectDatabaseTypeFromPostgresUrl() {
    sqlSetupConfig.setEbeanUrl("jdbc:postgresql://localhost:5432/testdb");

    DatabaseType detectedType = sqlSetupConfig.detectDatabaseType();
    assertEquals(detectedType, DatabaseType.POSTGRES);
  }

  @Test
  public void testDetectDatabaseTypeFromMysqlUrl() {
    sqlSetupConfig.setEbeanUrl("jdbc:mysql://localhost:3306/testdb");

    DatabaseType mysqlType = sqlSetupConfig.detectDatabaseType();
    assertEquals(mysqlType, DatabaseType.MYSQL);
  }

  @Test
  public void testValidateAuthenticationConfigWithIamButNoRole() {
    // Test that IAM auth without password (no role parameter) is valid
    // IAM role parameter is no longer required
    SqlSetupArgs args =
        mysqlArgs()
            .createUser(true)
            .iamAuthEnabled(true)
            .createUserUsername("testuser")
            .createUserPassword(null)
            .port(0)
            .databaseName("datahub")
            .build();

    // Should not throw exception - IAM auth is valid without role
    sqlSetupConfig.validateAuthenticationConfig(args);
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testValidateAuthenticationConfigWithIamButNoUsername() {
    SqlSetupArgs args =
        mysqlArgs()
            .createUser(true)
            .iamAuthEnabled(true)
            .createUserUsername(null)
            .port(0)
            .databaseName("datahub")
            .build();

    sqlSetupConfig.validateAuthenticationConfig(args);
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testValidateAuthenticationConfigWithTraditionalButNoUsername() {
    SqlSetupArgs args =
        mysqlArgs()
            .createUser(true)
            .createUserUsername(null)
            .createUserPassword("testpass")
            .port(0)
            .databaseName("datahub")
            .build();

    try {
      sqlSetupConfig.validateAuthenticationConfig(args);
    } catch (IllegalStateException e) {
      assert e.getMessage().contains("CREATE_USER_USERNAME");
      throw e;
    }
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testValidateAuthenticationConfigWithTraditionalButNoPassword() {
    SqlSetupArgs args =
        mysqlArgs()
            .createUser(true)
            .createUserUsername("testuser")
            .createUserPassword(null)
            .port(0)
            .databaseName("datahub")
            .build();

    try {
      sqlSetupConfig.validateAuthenticationConfig(args);
    } catch (IllegalStateException e) {
      assert e.getMessage().contains("CREATE_USER_PASSWORD");
      throw e;
    }
  }

  @Test
  public void testValidateAuthenticationConfigWithValidIam() {
    SqlSetupArgs args =
        mysqlArgs()
            .createUser(true)
            .iamAuthEnabled(true)
            .createUserUsername("testuser")
            .port(0)
            .databaseName("datahub")
            .build();

    // Should not throw exception
    sqlSetupConfig.validateAuthenticationConfig(args);
  }

  @Test
  public void testValidateAuthenticationConfigWithValidTraditional() {
    SqlSetupArgs args =
        mysqlArgs()
            .createUser(true)
            .createUserUsername("testuser")
            .createUserPassword("testpass")
            .port(0)
            .databaseName("datahub")
            .build();

    // Should not throw exception
    sqlSetupConfig.validateAuthenticationConfig(args);
  }

  @Test
  public void testCreateUserEnvironmentVariables() throws Exception {
    // Test that CREATE_USER_USERNAME and CREATE_USER_PASSWORD are used when CREATE_USER is enabled
    System.setProperty("CREATE_USER", "true");
    System.setProperty("CREATE_USER_USERNAME", "newuser");
    System.setProperty("CREATE_USER_PASSWORD", "newpass");
    System.setProperty("ebean.createUserUsername", "ebeanuser");
    System.setProperty("ebean.createUserPassword", "ebeanpass");
    // Ensure ebean.url is set (required)
    sqlSetupConfig.setEbeanUrl("jdbc:mysql://localhost:3306/datahub");

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertEquals(args.isCreateUser(), true);
    assertEquals(args.getCreateUserUsername(), "newuser");
    assertEquals(args.getCreateUserPassword(), "newpass");
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testCreateUserEnvironmentVariablesFallback() throws Exception {
    // Test that validation fails when CREATE_USER is enabled but env vars are not set
    System.setProperty("CREATE_USER", "true");

    // Ensure ebean.url is set (required)
    sqlSetupConfig.setEbeanUrl("jdbc:mysql://localhost:3306/datahub");

    try {
      SqlSetupArgs args = sqlSetupConfig.createSetupArgs();
    } catch (IllegalStateException e) {
      assert e.getMessage().contains("CREATE_USER_USERNAME");
      throw e;
    }
  }

  @Test
  public void testCreateUserDisabledUsesEbeanCredentials() throws Exception {
    // Test that when CREATE_USER is disabled, createUserUsername/createUserPassword fields are null
    System.setProperty("CREATE_USER", "false");
    System.setProperty("CREATE_USER_USERNAME", "newuser");
    System.setProperty("CREATE_USER_PASSWORD", "newpass");
    System.setProperty("ebean.createUserUsername", "ebeanuser");
    System.setProperty("ebean.createUserPassword", "ebeanpass");
    // Ensure ebean.url is set (required)
    sqlSetupConfig.setEbeanUrl("jdbc:mysql://localhost:3306/datahub");

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertEquals(args.isCreateUser(), false);
    assertEquals(args.getCreateUserUsername(), null); // Not used when CREATE_USER=false
    assertEquals(args.getCreateUserPassword(), null); // Not used when CREATE_USER=false
  }

  @Test
  public void testDetectDatabaseTypeEdgeCases() throws Exception {
    // Test detection from URL with different cases
    sqlSetupConfig.setEbeanUrl("jdbc:PostgreSQL://localhost:5432/testdb");
    DatabaseType postgresResult = sqlSetupConfig.detectDatabaseType();
    assertEquals(postgresResult, DatabaseType.POSTGRES);

    sqlSetupConfig.setEbeanUrl("jdbc:MySQL://localhost:3306/testdb");
    DatabaseType mysqlResult = sqlSetupConfig.detectDatabaseType();
    assertEquals(mysqlResult, DatabaseType.MYSQL);

    // Test MariaDB detection
    sqlSetupConfig.setEbeanUrl("jdbc:mariadb://localhost:3306/testdb");
    DatabaseType mariadbResult = sqlSetupConfig.detectDatabaseType();
    assertEquals(mariadbResult, DatabaseType.MYSQL); // MariaDB maps to mysql
  }

  @Test
  public void testValidateAuthenticationConfigEdgeCases() throws Exception {
    // Test IAM auth with empty role
    SqlSetupArgs args1 =
        mysqlArgs()
            .createUser(true)
            .iamAuthEnabled(true)
            .createUserUsername("testuser")
            .port(0)
            .databaseName("datahub")
            .build();

    // Test IAM auth without password is valid (no exception expected)
    sqlSetupConfig.validateAuthenticationConfig(args1);

    // Test IAM auth with whitespace-only role
    SqlSetupArgs args2 =
        mysqlArgs()
            .createUser(true)
            .iamAuthEnabled(true)
            .createUserUsername("testuser")
            .port(0)
            .databaseName("datahub")
            .build();

    // Test IAM auth without password is valid (no exception expected)
    sqlSetupConfig.validateAuthenticationConfig(args2);

    // Test traditional auth with empty createUserUsername
    SqlSetupArgs args3 =
        mysqlArgs()
            .createUser(true)
            .createUserUsername("")
            .createUserPassword("testpass")
            .port(0)
            .databaseName("datahub")
            .build();

    try {
      sqlSetupConfig.validateAuthenticationConfig(args3);
      assertTrue(false, "Expected IllegalStateException for empty createUserUsername");
    } catch (Exception e) {
      assertTrue(e instanceof IllegalStateException);
    }

    // Test traditional auth with whitespace-only createUserPassword
    SqlSetupArgs args4 =
        mysqlArgs()
            .createUser(true)
            .createUserUsername("testuser")
            .createUserPassword("   ")
            .port(0)
            .databaseName("datahub")
            .build();

    try {
      sqlSetupConfig.validateAuthenticationConfig(args4);
      assertTrue(false, "Expected IllegalStateException for whitespace-only createUserPassword");
    } catch (Exception e) {
      assertTrue(e instanceof IllegalStateException);
    }
  }

  @Test
  public void testCreateSetupArgsWithComplexUrl() {
    String complexUrl =
        "jdbc:postgresql://user:pass@postgreshost:5432/complexdb?sslmode=require&application_name=datahub";
    sqlSetupConfig.setEbeanUrl(complexUrl);
    System.setProperty("CREATE_USER", "true");
    System.setProperty("CREATE_USER_USERNAME", "pguser");
    // Note: No password set means IAM authentication will be used

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertConnection(args, DatabaseType.POSTGRES, "postgreshost", 5432, "complexdb");
    assertEquals(args.getCreateUserUsername(), "pguser");
    assertEquals(args.getCreateUserPassword(), null); // No password - IAM auth enabled
    assertEquals(args.isIamAuthEnabled(), true);
  }

  @Test
  public void testCreateSetupArgsWithMinimalConfiguration() {
    // Set minimal required configuration
    sqlSetupConfig.setEbeanUrl("jdbc:mysql://localhost:3306/datahub");

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertConnection(args, DatabaseType.MYSQL, "localhost", 3306, "datahub");
    assertNull(args.getCreateUserUsername()); // Empty default
    assertNull(args.getCreateUserPassword()); // Empty default
    assertFalse(args.isIamAuthEnabled()); // Default
  }

  @Test
  public void testCreateSetupArgsWithPostgresDefaults() {
    sqlSetupConfig.setEbeanUrl("jdbc:postgresql://localhost:5432/testdb");

    // Set the ebeanUrl using package-private setter
    sqlSetupConfig.setEbeanUrl("jdbc:postgresql://localhost:5432/testdb");

    SqlSetupArgs args = sqlSetupConfig.createSetupArgs();

    assertConnection(args, DatabaseType.POSTGRES, "localhost", 5432, "testdb");
  }

  private static void setPrivateField(Object target, String fieldName, Object value)
      throws Exception {
    Field f = target.getClass().getDeclaredField(fieldName);
    f.setAccessible(true);
    f.set(target, value);
  }

  private static PostgresSqlSetupProperties enabledPgQueue(
      String metadataSchema,
      String queueSchema,
      String tablePrefix,
      int visibilityTimeoutSeconds,
      int retentionMaxAgeSeconds) {
    PostgresSqlSetupProperties pg = new PostgresSqlSetupProperties();
    pg.setSchema(metadataSchema);
    PostgresSqlSetupProperties.PgQueue queue = pg.getPgQueue();
    queue.setEnabled(true);
    queue.setSchema(queueSchema);
    queue.setTablePrefix(tablePrefix);
    queue.setPayloadCompression("SNAPPY");
    queue.getTopicDefaults().setPartitionCount(2);
    queue.getTopicDefaults().setVisibilityTimeoutSeconds(visibilityTimeoutSeconds);
    queue.getTopicDefaults().setPriorityBands(BANDS_JSON);
    queue.getTopicDefaults().setRetentionMaxAgeSeconds(retentionMaxAgeSeconds);
    queue.getTopicDefaults().setMaxRowsPerTopic(0L);
    queue.getTopicDefaults().setMaxTotalPayloadBytesPerTopic(0L);
    queue.getRetention().setPartmanPremake(4);
    queue.getMaintenance().setBatchDeleteLimit(5000);
    return pg;
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testPgQueueUsePartmanInvalidIntervalThrows() throws Exception {
    PostgresSqlSetupProperties pg = enabledPgQueue("q", "queue", "q", 60, 0);
    pg.getPgQueue().getRetention().setPartmanPartitionInterval("1 fortnight");
    pg.validateForUse(DatabaseType.POSTGRES);
  }

  @Test
  public void testResolvePartmanPartitionRetentionUsesMaxOfDefaultsAndTopics() {
    // Same as prior PgQueueSetupOptions test: 1 day default + 2x 1 week buffer => 15 days
    assertEquals(
        PostgresSqlSetupProperties.resolvePartmanPartitionRetentionIntervalText(86400, 0, "1 week"),
        "15 days");
    // Per-topic max exceeds cluster default: must follow the larger policy
    int week = 7 * 86400;
    assertEquals(
        PostgresSqlSetupProperties.resolvePartmanPartitionRetentionIntervalText(60, week, "1 day"),
        "9 days");
  }

  @Test
  public void testFormatPartmanRetentionIntervalText() {
    assertEquals(
        PostgresSqlSetupProperties.formatPartmanRetentionIntervalText(86400, 2 * 86400), "3 days");
  }

  @Test
  public void testApplySqlSetupSchemaFromJdbcUrlDefaultsToPublic() {
    PostgresSqlSetupProperties pg = new PostgresSqlSetupProperties();
    pg.applySqlSetupSchemaFromJdbcUrl("jdbc:postgresql://localhost:5432/postgresdb");
    assertEquals(pg.getSchema(), "public");
  }

  @Test
  public void testApplySqlSetupSchemaFromJdbcUrlIgnoresCurrentSchemaQueryParam() {
    PostgresSqlSetupProperties pg = new PostgresSqlSetupProperties();
    pg.applySqlSetupSchemaFromJdbcUrl(
        "jdbc:postgresql://localhost:5432/postgresdb?currentSchema=custom");
    assertEquals(pg.getSchema(), "public");
  }

  @Test
  public void testPgQueueEnabledOnPostgres() throws Exception {
    PostgresSqlSetupProperties pg =
        enabledPgQueue("public", "DataHub_PGQueue", "metadata_queue", 600, 604800);
    pg.getPgQueue().getRetention().setPartmanPartitionInterval("1 day");
    pg.getPgQueue().getMaintenance().setCronEnabled(false);
    pg.getPgQueue().getMaintenance().setIntervalSeconds(3600);
    pg.validateForUse(DatabaseType.POSTGRES);
    PgQueueSetupOptions q = pg.buildPgQueueOptions();
    assertNotNull(q);
    assertEquals(q.getSchema(), "datahub_pgqueue");
    assertEquals(q.getTopicDefaultPriorityBands(), BANDS_JSON);
  }

  @Test
  public void testPgQueueOptionsPopulated() {
    PgQueueSetupOptions q =
        new PgQueueSetupOptions(
            "datahub",
            "pgqueue",
            4,
            120,
            BANDS_JSON,
            3600,
            1000L,
            1_000_000L,
            "application/avro",
            "1 day",
            7,
            true,
            7200,
            2000,
            false,
            1,
            List.of());
    assertEquals(q.getTopicDefaultPartitionCount(), 4);
    assertEquals(q.getMaintenanceBatchDeleteLimit(), 2000);
  }

  @Test
  public void testPgCronAdminJdbcConfiguredWithCronEnabled() {
    PostgresSqlSetupProperties pg = enabledPgQueue("q", "queue", "metadata_queue", 600, 604800);
    pg.getPgQueue().getRetention().setPartmanPartitionInterval("1 day");
    pg.getPgQueue().getMaintenance().setCronEnabled(true);
    pg.getPgQueue().getMaintenance().setIntervalSeconds(3600);
    pg.getPgCron().getAdmin().setJdbcUrl("jdbc:postgresql://localhost:5432/postgres");
    pg.getPgCron().getAdmin().setUsername("u");
    pg.getPgCron().getAdmin().setPassword("p");
    pg.validateForUse(DatabaseType.POSTGRES);
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testPgQueueCronEnabledWithoutAdminJdbcUrlThrows() {
    PostgresSqlSetupProperties pg = enabledPgQueue("q", "queue", "metadata_queue", 600, 604800);
    pg.getPgQueue().getRetention().setPartmanPartitionInterval("1 day");
    pg.getPgQueue().getMaintenance().setCronEnabled(true);
    pg.getPgQueue().getMaintenance().setIntervalSeconds(3600);
    pg.validateForUse(DatabaseType.POSTGRES);
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testPgQueueInvalidSchemaThrows() {
    PostgresSqlSetupProperties pg = enabledPgQueue("public", "9invalid", "metadata_queue", 600, 0);
    pg.getPgQueue().getRetention().setPartmanPartitionInterval("1 day");
    pg.getPgQueue().getMaintenance().setCronEnabled(false);
    pg.getPgQueue().getMaintenance().setIntervalSeconds(3600);
    pg.validateForUse(DatabaseType.POSTGRES);
  }

  private static void assertConnection(
      SqlSetupArgs args, DatabaseType dbType, String host, int port, String databaseName) {
    assertNotNull(args);
    assertEquals(args.getDbType(), dbType);
    assertEquals(args.getHost(), host);
    assertEquals(args.getPort(), port);
    assertEquals(args.getDatabaseName(), databaseName);
  }
}
