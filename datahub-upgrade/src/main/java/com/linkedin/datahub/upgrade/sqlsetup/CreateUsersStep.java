package com.linkedin.datahub.upgrade.sqlsetup;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.gms.factory.common.SqlSetupIamUserContext;
import com.linkedin.gms.factory.common.SqlSetupIamUserHandler;
import com.linkedin.gms.factory.common.SqlSetupIamUserHandlers;
import com.linkedin.metadata.config.postgres.DatabaseType;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.ebean.Database;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.env.Environment;

@Slf4j
public class CreateUsersStep implements UpgradeStep {

  private final Database server;
  private final SqlSetupArgs setupArgs;
  private final DatabaseOperations dbOps;
  @Nullable private final String jdbcUrl;
  @Nullable private final Environment environment;
  private final List<SqlSetupIamUserHandler> iamUserHandlers;

  public CreateUsersStep(final Database server, final SqlSetupArgs setupArgs) {
    this.server = server;
    this.setupArgs = setupArgs;
    this.dbOps = DatabaseOperations.create(setupArgs.getDbType());
    this.jdbcUrl = null;
    this.environment = null;
    this.iamUserHandlers = SqlSetupIamUserHandlers.load(null);
  }

  private CreateUsersStep(
      final Database server,
      final SqlSetupArgs setupArgs,
      @Nullable final String jdbcUrl,
      @Nullable final Environment environment,
      final List<SqlSetupIamUserHandler> iamUserHandlers) {
    this.server = server;
    this.setupArgs = setupArgs;
    this.dbOps = DatabaseOperations.create(setupArgs.getDbType());
    this.jdbcUrl = jdbcUrl;
    this.environment = environment;
    this.iamUserHandlers = iamUserHandlers != null ? List.copyOf(iamUserHandlers) : List.of();
  }

  public static CreateUsersStep create(
      final Database server,
      final SqlSetupArgs setupArgs,
      @Nullable final String jdbcUrl,
      @Nullable final Environment environment,
      final List<SqlSetupIamUserHandler> iamUserHandlers) {
    return new CreateUsersStep(server, setupArgs, jdbcUrl, environment, iamUserHandlers);
  }

  @Override
  public String id() {
    return "CreateUsersStep";
  }

  @Override
  public int retryCount() {
    return 0;
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return (context) -> {
      try {
        context.report().addLine("Creating database users...");

        SqlSetupResult result = createUsers(setupArgs);

        context.report().addLine(String.format("Users created: %d", result.getUsersCreated()));
        context
            .report()
            .addLine(String.format("Execution time: %d ms", result.getExecutionTimeMs()));

        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);

      } catch (Exception e) {
        log.error("Error during CreateUsersStep execution", e);
        context.report().addLine(String.format("Error during execution: %s", e.getMessage()));
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
      }
    };
  }

  SqlSetupResult createUsers(SqlSetupArgs args) throws SQLException {
    SqlSetupResult result = new SqlSetupResult();
    long startTime = System.currentTimeMillis();

    // Only create users if explicitly requested (matching original CREATE_USER logic)
    if (!args.isCreateUser()) {
      log.info("User creation not requested, skipping");
      return result;
    }

    if (args.isIamAuthEnabled()) {
      createIamUser(args, result);
    } else {
      createTraditionalUser(args, result);
    }

    result.setExecutionTimeMs(System.currentTimeMillis() - startTime);
    return result;
  }

  void createIamUser(SqlSetupArgs args, SqlSetupResult result) throws SQLException {
    log.info("Creating IAM-authenticated user: {}", args.getCreateUserUsername());
    // Note: The IAM role parameter is null - MySQL uses 'RDS' constant, PostgreSQL uses rds_iam
    // role unless an extension SqlSetupIamUserHandler claims this target.

    SqlSetupIamUserContext iamContext =
        new SqlSetupIamUserContext(
            args.getDbType(),
            args.getCreateUserUsername(),
            args.getDatabaseName(),
            jdbcUrl,
            environment);
    Optional<SqlSetupIamUserHandler> customHandler =
        SqlSetupIamUserHandlers.findHandler(iamContext, iamUserHandlers);

    try (Connection connection = server.dataSource().getConnection()) {
      if (customHandler.isPresent()) {
        customHandler.get().ensureIamUser(connection, iamContext);
      } else {
        String createUserSql = dbOps.createIamUserSql(args.getCreateUserUsername(), null);
        try (PreparedStatement stmt = connection.prepareStatement(createUserSql)) {
          stmt.executeUpdate();
        }
      }

      String grantPrivilegesSql =
          dbOps.grantPrivilegesSql(args.getCreateUserUsername(), args.getDatabaseName());
      try (PreparedStatement grantStmt = connection.prepareStatement(grantPrivilegesSql)) {
        grantStmt.executeUpdate();
      }

      // Flush privileges for MySQL to ensure grants take effect immediately
      if (setupArgs.getDbType() == DatabaseType.MYSQL) {
        try (PreparedStatement flushStmt = connection.prepareStatement("FLUSH PRIVILEGES")) {
          flushStmt.executeUpdate();
        }
      }

      result.setUsersCreated(1);
      log.info("IAM user '{}' created successfully", args.getCreateUserUsername());
    }
  }

  void createTraditionalUser(SqlSetupArgs args, SqlSetupResult result) throws SQLException {
    log.info("Creating traditional user: {}", args.getCreateUserUsername());

    try (Connection connection = server.dataSource().getConnection()) {
      String createUserSql =
          dbOps.createTraditionalUserSql(
              args.getCreateUserUsername(), args.getCreateUserPassword());
      try (PreparedStatement stmt = connection.prepareStatement(createUserSql)) {
        stmt.executeUpdate();
      }

      String grantPrivilegesSql =
          dbOps.grantPrivilegesSql(args.getCreateUserUsername(), args.getDatabaseName());
      try (PreparedStatement grantStmt = connection.prepareStatement(grantPrivilegesSql)) {
        grantStmt.executeUpdate();
      }

      // Flush privileges for MySQL to ensure grants take effect immediately
      if (setupArgs.getDbType() == DatabaseType.MYSQL) {
        try (PreparedStatement flushStmt = connection.prepareStatement("FLUSH PRIVILEGES")) {
          flushStmt.executeUpdate();
        }
      }

      result.setUsersCreated(1);
      log.info("Traditional user '{}' created successfully", args.getCreateUserUsername());
    }
  }

  public boolean containsKey(
      java.util.Map<String, java.util.Optional<String>> parsedArgs, String key) {
    return parsedArgs.containsKey(key)
        && parsedArgs.get(key) != null
        && parsedArgs.get(key).isPresent();
  }
}
