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
