package com.linkedin.gms.factory.common;

import java.sql.Connection;
import java.sql.SQLException;
import javax.annotation.Nonnull;

/**
 * Extension point for {@code datahub-upgrade} {@code SqlSetup} IAM user provisioning.
 *
 * <p>Lives in {@code metadata-service:factories} (rather than {@code datahub-upgrade}) so external
 * connector modules can implement both {@link JdbcConnectionCustomizer} and {@link
 * SqlSetupIamUserHandler} without depending on the {@code datahub-upgrade} Spring Boot application.
 * Discovered via Spring {@code ObjectProvider} and {@link java.util.ServiceLoader}; OSS registers
 * none by default.
 */
public interface SqlSetupIamUserHandler {

  /** Return {@code true} when this handler owns IAM user creation/verification for this target. */
  boolean supports(@Nonnull SqlSetupIamUserContext context);

  /**
   * Ensure the IAM-authenticated database user exists (create it or verify pre-provisioning).
   * {@code CreateUsersStep} applies database privileges ({@code GRANT ALL PRIVILEGES ON DATABASE})
   * immediately after this method returns.
   */
  void ensureIamUser(@Nonnull Connection connection, @Nonnull SqlSetupIamUserContext context)
      throws SQLException;
}
