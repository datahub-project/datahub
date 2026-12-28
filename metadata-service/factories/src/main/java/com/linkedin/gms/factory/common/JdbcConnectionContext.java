package com.linkedin.gms.factory.common;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.core.env.Environment;

/** Immutable input passed to {@link JdbcConnectionCustomizer} hooks. */
public record JdbcConnectionContext(
    @Nonnull JdbcConnectionCustomizer.PoolRole poolRole,
    @Nullable String originalUrl,
    @Nullable String defaultDriver,
    boolean shouldUseIam,
    @Nullable String cloudProvider,
    boolean urlInheritedFromPrimary,
    @Nullable Environment environment,
    @Nullable String awsRegion,
    @Nullable String awsAccessKeyId,
    @Nullable String awsSecretAccessKey,
    @Nullable String awsSessionToken,
    @Nullable String googleApplicationCredentials,
    @Nullable String gcpProject,
    @Nullable String instanceConnectionName) {

  /**
   * Context for a pool that authenticates like the primary Ebean pool: IAM toggles and cloud
   * provider from {@code ebean.useIamAuth}, {@code ebean.postgresUseIamAuth} and {@code
   * ebean.cloudProvider}, and cloud credentials from {@code AWS_REGION}, {@code AWS_ACCESS_KEY_ID},
   * {@code AWS_SECRET_ACCESS_KEY}, {@code AWS_SESSION_TOKEN}, {@code
   * GOOGLE_APPLICATION_CREDENTIALS}, {@code GCP_PROJECT} and {@code INSTANCE_CONNECTION_NAME}.
   * These are the settings the OSS pool factories bind, so a module opening its own pool does not
   * copy them.
   */
  @Nonnull
  public static JdbcConnectionContext fromEbeanSettings(
      @Nonnull JdbcConnectionCustomizer.PoolRole poolRole,
      @Nullable String url,
      @Nullable String defaultDriver,
      boolean urlInheritedFromPrimary,
      @Nonnull Environment environment) {
    boolean shouldUseIam =
        environment.getProperty("ebean.useIamAuth", Boolean.class, false)
            || environment.getProperty("ebean.postgresUseIamAuth", Boolean.class, false);
    return new JdbcConnectionContext(
        poolRole,
        url,
        defaultDriver,
        shouldUseIam,
        environment.getProperty("ebean.cloudProvider", "auto"),
        urlInheritedFromPrimary,
        environment,
        environment.getProperty("AWS_REGION"),
        environment.getProperty("AWS_ACCESS_KEY_ID"),
        environment.getProperty("AWS_SECRET_ACCESS_KEY"),
        environment.getProperty("AWS_SESSION_TOKEN"),
        environment.getProperty("GOOGLE_APPLICATION_CREDENTIALS"),
        environment.getProperty("GCP_PROJECT"),
        environment.getProperty("INSTANCE_CONNECTION_NAME"));
  }

  @Override
  public String toString() {
    return "JdbcConnectionContext["
        + "poolRole="
        + poolRole
        + ", originalUrl="
        + originalUrl
        + ", defaultDriver="
        + defaultDriver
        + ", shouldUseIam="
        + shouldUseIam
        + ", cloudProvider="
        + cloudProvider
        + ", urlInheritedFromPrimary="
        + urlInheritedFromPrimary
        + ", awsRegion="
        + awsRegion
        + ", awsAccessKeyId="
        + awsAccessKeyId
        + ", awsSecretAccessKey="
        + (awsSecretAccessKey != null ? "<redacted>" : "null")
        + ", awsSessionToken="
        + (awsSessionToken != null ? "<redacted>" : "null")
        + ", googleApplicationCredentials="
        + (googleApplicationCredentials != null ? "<redacted>" : "null")
        + ", gcpProject="
        + gcpProject
        + ", instanceConnectionName="
        + instanceConnectionName
        + ']';
  }
}
