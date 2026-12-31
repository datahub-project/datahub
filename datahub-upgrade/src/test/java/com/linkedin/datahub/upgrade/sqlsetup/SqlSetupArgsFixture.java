package com.linkedin.datahub.upgrade.sqlsetup;

import com.linkedin.metadata.config.postgres.DatabaseType;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import lombok.Builder;

/** Named {@link SqlSetupArgs} setup, so tests state only the values they change. */
public final class SqlSetupArgsFixture {

  private SqlSetupArgsFixture() {}

  public static SqlSetupArgsBuilder mysqlArgs() {
    return new SqlSetupArgsBuilder()
        .createTables(true)
        .createDatabase(true)
        .createSchema(true)
        .createUser(false)
        .iamAuthEnabled(false)
        .dbType(DatabaseType.MYSQL)
        .cdcEnabled(false)
        .cdcUser("datahub_cdc")
        .cdcPassword("datahub_cdc")
        .createUserUsername(null)
        .createUserPassword(null)
        .host("localhost")
        .port(3306)
        .databaseName("testdb")
        .postgresMetadataSchema(null)
        .createSchemaVersionIndex(false)
        .postgres(null);
  }

  public static SqlSetupArgsBuilder postgresArgs() {
    return mysqlArgs().dbType(DatabaseType.POSTGRES).port(5432).postgresMetadataSchema("testdb");
  }

  @Builder(builderMethodName = "")
  private static SqlSetupArgs create(
      boolean createTables,
      boolean createDatabase,
      boolean createSchema,
      boolean createUser,
      boolean iamAuthEnabled,
      DatabaseType dbType,
      boolean cdcEnabled,
      String cdcUser,
      String cdcPassword,
      String createUserUsername,
      String createUserPassword,
      String host,
      int port,
      String databaseName,
      String postgresMetadataSchema,
      boolean createSchemaVersionIndex,
      PostgresSqlSetupProperties postgres) {
    return new SqlSetupArgs(
        createTables,
        createDatabase,
        createSchema,
        createUser,
        iamAuthEnabled,
        dbType,
        cdcEnabled,
        cdcUser,
        cdcPassword,
        createUserUsername,
        createUserPassword,
        host,
        port,
        databaseName,
        postgresMetadataSchema,
        createSchemaVersionIndex,
        postgres);
  }
}
