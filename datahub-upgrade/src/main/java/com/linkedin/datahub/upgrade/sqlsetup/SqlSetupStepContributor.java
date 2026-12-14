package com.linkedin.datahub.upgrade.sqlsetup;

import com.linkedin.datahub.upgrade.UpgradeStep;
import io.ebean.Database;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Contributes extra steps to the SqlSetup upgrade.
 *
 * <p>Define an implementation as a bean in the SqlSetup context, for example from a configuration
 * class listed in {@code
 * META-INF/spring/com.linkedin.datahub.upgrade.extension.SqlSetupExtensions.imports}.
 *
 * <p>{@link #steps} is called while the {@code sqlSetup} bean is built, in any context that builds
 * that bean and contains this contributor. That is not only {@code -u SqlSetup}: the Cleanup
 * context imports {@code SqlSetupConfig} too. {@link #steps} must therefore only build steps and
 * have no side effects; the work belongs in the steps' executables.
 *
 * <p>Contributed steps run after {@link CreateTablesStep} and the pgQueue schema step, and before
 * {@link CreateUsersStep} and {@link CreateCdcUserStep}. Contributors are sorted by {@link
 * #order()} ascending; contributors with the same order keep the order in which the context
 * discovered them. {@link #order()} alone decides the position: {@code @Order} and {@code Ordered}
 * are ignored. Each contributor's steps run in the order it returns them.
 *
 * <p>A contributor that needs the Ebean DataSource settings injects the {@code
 * gmsEbeanDatabaseConfig} bean itself.
 */
public interface SqlSetupStepContributor {

  /** Position of this contributor's steps relative to other contributors; lower runs first. */
  int order();

  /**
   * Returns the steps to add. Return an empty list when the setup does not apply, for example for
   * an unsupported {@link SqlSetupArgs#getDbType()}.
   *
   * @param server the database SqlSetup runs against
   * @param args the SqlSetup arguments
   */
  @Nonnull
  List<UpgradeStep> steps(@Nonnull Database server, @Nonnull SqlSetupArgs args);
}
