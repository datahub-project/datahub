package com.linkedin.datahub.upgrade.sqlsetup;

import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeCleanupStep;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.sqlsetup.postgres.PgQueueSchemaStep;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizer;
import com.linkedin.gms.factory.common.JdbcConnectionCustomizers;
import com.linkedin.gms.factory.common.SqlSetupIamUserHandler;
import com.linkedin.gms.factory.common.SqlSetupIamUserHandlers;
import com.linkedin.metadata.config.postgres.DatabaseType;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import io.ebean.Database;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.core.env.Environment;

/**
 * Upgrade implementation for SQL database setup operations. Configures database tables, users, and
 * CDC functionality based on provided arguments.
 */
public class SqlSetup implements Upgrade {
  private final List<UpgradeStep> _steps;

  /**
   * Constructs a SqlSetup upgrade with the specified database server and configuration.
   *
   * @param server the database server instance, or null to create an empty upgrade
   * @param setupArgs the SQL setup configuration arguments, or null to create an empty upgrade
   */
  public SqlSetup(@Nullable final Database server, @Nullable final SqlSetupArgs setupArgs) {
    if (server != null && setupArgs != null) {
      _steps =
          buildSteps(
              server,
              setupArgs,
              null,
              null,
              JdbcConnectionCustomizers.load(null),
              SqlSetupIamUserHandlers.load(null),
              List.of());
    } else {
      _steps = List.of();
    }
  }

  private SqlSetup(
      @Nullable final Database server,
      @Nullable final SqlSetupArgs setupArgs,
      @Nullable final String jdbcUrl,
      @Nullable final Environment environment,
      final List<JdbcConnectionCustomizer> jdbcConnectionCustomizers,
      final List<SqlSetupIamUserHandler> iamUserHandlers,
      @Nonnull final List<SqlSetupStepContributor> stepContributors) {
    if (server != null && setupArgs != null) {
      _steps =
          buildSteps(
              server,
              setupArgs,
              jdbcUrl,
              environment,
              jdbcConnectionCustomizers,
              iamUserHandlers,
              stepContributors);
    } else {
      _steps = List.of();
    }
  }

  /**
   * @param stepContributors contributors of extra steps, in discovery order; see {@link
   *     SqlSetupStepContributor} for where their steps run
   */
  public static SqlSetup create(
      @Nullable final Database server,
      @Nullable final SqlSetupArgs setupArgs,
      @Nullable final String jdbcUrl,
      @Nullable final Environment environment,
      final List<JdbcConnectionCustomizer> jdbcConnectionCustomizers,
      final List<SqlSetupIamUserHandler> iamUserHandlers,
      @Nonnull final List<SqlSetupStepContributor> stepContributors) {
    return new SqlSetup(
        server,
        setupArgs,
        jdbcUrl,
        environment,
        jdbcConnectionCustomizers,
        iamUserHandlers,
        stepContributors);
  }

  /**
   * Returns the unique identifier for this upgrade.
   *
   * @return the upgrade ID "SqlSetup"
   */
  @Override
  public String id() {
    return "SqlSetup";
  }

  /**
   * Returns the list of upgrade steps to be executed.
   *
   * @return the list of upgrade steps
   */
  @Override
  public List<UpgradeStep> steps() {
    return _steps;
  }

  private List<UpgradeStep> buildSteps(
      final Database server,
      final SqlSetupArgs setupArgs,
      @Nullable final String jdbcUrl,
      @Nullable final Environment environment,
      final List<JdbcConnectionCustomizer> jdbcConnectionCustomizers,
      final List<SqlSetupIamUserHandler> iamUserHandlers,
      @Nonnull final List<SqlSetupStepContributor> stepContributors) {
    final List<UpgradeStep> steps = new ArrayList<>();

    steps.add(new CreateTablesStep(server, setupArgs));

    PostgresSqlSetupProperties postgresProperties = setupArgs.getPostgres();
    if (setupArgs.getDbType() == DatabaseType.POSTGRES
        && postgresProperties != null
        && postgresProperties.getPgQueue().isEnabled()) {
      steps.add(
          PgQueueSchemaStep.create(
              server, postgresProperties, environment, jdbcConnectionCustomizers));
    }

    // Stream.sorted is stable, so contributors with equal order() keep their discovery order.
    stepContributors.stream()
        .sorted(Comparator.comparingInt(SqlSetupStepContributor::order))
        .forEach(
            contributor ->
                steps.addAll(
                    Objects.requireNonNull(
                        contributor.steps(server, setupArgs),
                        () -> contributor.getClass().getName() + ".steps() returned null")));

    if (setupArgs.isCreateUser()) {
      steps.add(CreateUsersStep.create(server, setupArgs, jdbcUrl, environment, iamUserHandlers));
    }

    if (setupArgs.isCdcEnabled()) {
      steps.add(new CreateCdcUserStep(server, setupArgs));
    }

    return steps;
  }

  /**
   * Returns the list of cleanup steps for this upgrade. SqlSetup does not require any cleanup
   * operations.
   *
   * @return an empty list of cleanup steps
   */
  @Override
  public List<UpgradeCleanupStep> cleanupSteps() {
    return List.of();
  }
}
