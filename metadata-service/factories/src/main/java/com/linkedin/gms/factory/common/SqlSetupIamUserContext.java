package com.linkedin.gms.factory.common;

import com.linkedin.metadata.config.postgres.DatabaseType;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.core.env.Environment;

/** Immutable input passed to {@link SqlSetupIamUserHandler}. */
public record SqlSetupIamUserContext(
    @Nonnull DatabaseType dbType,
    @Nonnull String username,
    @Nonnull String databaseName,
    @Nullable String jdbcUrl,
    @Nullable Environment environment) {}
