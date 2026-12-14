package com.linkedin.gms.factory.common;

import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.ReadPoolConfiguration;
import io.ebean.datasource.DataSourceConfig;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

/** Discovery and dispatch helper for {@link JdbcConnectionCustomizer} extensions. */
public final class JdbcConnectionCustomizers {

  private JdbcConnectionCustomizers() {}

  /**
   * Combine Spring-managed {@link JdbcConnectionCustomizer} beans (if present) with {@link
   * ServiceLoader} providers, deduplicated by implementation class.
   */
  @Nonnull
  public static List<JdbcConnectionCustomizer> load(
      @Nullable ObjectProvider<JdbcConnectionCustomizer> provider) {
    List<JdbcConnectionCustomizer> result = new ArrayList<>();
    Set<Class<?>> seen = new HashSet<>();
    if (provider != null) {
      provider
          .orderedStream()
          .forEach(
              customizer -> {
                if (seen.add(customizer.getClass())) {
                  result.add(customizer);
                }
              });
    }
    for (JdbcConnectionCustomizer customizer : ServiceLoader.load(JdbcConnectionCustomizer.class)) {
      if (seen.add(customizer.getClass())) {
        result.add(customizer);
      }
    }
    return List.copyOf(result);
  }

  /**
   * Ask customizers whether one claims the cloud provider for this connection context. Fails fast
   * if multiple customizers claim the same connection.
   */
  @Nonnull
  public static Optional<String> detectCloudProvider(
      @Nonnull JdbcConnectionContext context, @Nonnull List<JdbcConnectionCustomizer> customizers) {
    String claimed = null;
    String claimantName = null;
    for (JdbcConnectionCustomizer customizer : customizers) {
      Optional<String> candidate = customizer.detectCloudProvider(context);
      if (candidate != null && candidate.isPresent()) {
        if (claimed != null) {
          throw new IllegalStateException(
              "Multiple JdbcConnectionCustomizers claimed detectCloudProvider for pool "
                  + context.poolRole()
                  + ": "
                  + claimantName
                  + " and "
                  + customizer.getClass().getName());
        }
        claimed = candidate.get();
        claimantName = customizer.getClass().getName();
      }
    }
    return Optional.ofNullable(claimed);
  }

  /**
   * Invoke claim-first {@link JdbcConnectionCustomizer#configure(JdbcConnectionContext)} without
   * falling back to {@link CrossCloudIamUtils}. Fails fast if more than one customizer claims the
   * datasource.
   */
  @Nonnull
  public static Optional<CrossCloudIamUtils.CrossCloudConfig> configureOnly(
      @Nonnull JdbcConnectionContext context, @Nonnull List<JdbcConnectionCustomizer> customizers) {
    CrossCloudIamUtils.CrossCloudConfig claimed = null;
    String claimantName = null;
    for (JdbcConnectionCustomizer customizer : customizers) {
      Optional<CrossCloudIamUtils.CrossCloudConfig> candidate = customizer.configure(context);
      if (candidate != null && candidate.isPresent()) {
        if (claimed != null) {
          throw new IllegalStateException(
              "Multiple JdbcConnectionCustomizers claimed configure for pool "
                  + context.poolRole()
                  + ": "
                  + claimantName
                  + " and "
                  + customizer.getClass().getName());
        }
        claimed = candidate.get();
        claimantName = customizer.getClass().getName();
      }
    }
    return Optional.ofNullable(claimed);
  }

  /**
   * Resolve JDBC connection configuration: run claim-first customizers before {@link
   * CrossCloudIamUtils#configureCrossCloudIam}, and apply {@code postCustomize} hooks when no
   * customizer claimed the datasource.
   */
  @Nonnull
  public static CrossCloudIamUtils.CrossCloudConfig resolve(
      @Nonnull JdbcConnectionContext context, @Nonnull List<JdbcConnectionCustomizer> customizers) {
    Optional<CrossCloudIamUtils.CrossCloudConfig> claimed = configureOnly(context, customizers);
    if (claimed.isPresent()) {
      return claimed.get();
    }
    return resolveUnclaimed(context, customizers);
  }

  /**
   * Resolve JDBC connection configuration via {@link CrossCloudIamUtils#configureCrossCloudIam} and
   * {@code postCustomize} hooks after the caller has already verified no customizer claimed {@link
   * JdbcConnectionCustomizer#configure(JdbcConnectionContext)}.
   */
  @Nonnull
  public static CrossCloudIamUtils.CrossCloudConfig resolveUnclaimed(
      @Nonnull JdbcConnectionContext context, @Nonnull List<JdbcConnectionCustomizer> customizers) {
    CrossCloudIamUtils.CrossCloudConfig base =
        CrossCloudIamUtils.configureCrossCloudIam(
            context.originalUrl(),
            context.defaultDriver(),
            context.shouldUseIam(),
            context.cloudProvider(),
            context.awsRegion(),
            context.awsAccessKeyId(),
            context.awsSecretAccessKey(),
            context.awsSessionToken(),
            context.googleApplicationCredentials(),
            context.gcpProject(),
            context.instanceConnectionName());

    if (customizers.isEmpty()) {
      return base;
    }

    MutableJdbcConnectionConfig mutable =
        new MutableJdbcConnectionConfig(
            base.driver, base.url, base.customProperties, base.clearPassword);
    for (JdbcConnectionCustomizer customizer : customizers) {
      customizer.postCustomize(mutable, context);
    }
    return mutable.toCrossCloudConfig();
  }

  /**
   * Resolve the connection with {@link #resolve} and apply it to {@code target}: driver, URL,
   * username, custom properties, and the password, which is left empty when the resolved config
   * clears it. Pool sizing and listeners stay with the caller. Returns the resolved config so the
   * caller can adjust the URL afterwards.
   */
  @Nonnull
  public static CrossCloudIamUtils.CrossCloudConfig configureDataSource(
      @Nonnull DataSourceConfig target,
      @Nonnull JdbcConnectionContext context,
      @Nullable String username,
      @Nullable String password,
      @Nonnull List<JdbcConnectionCustomizer> customizers) {
    CrossCloudIamUtils.CrossCloudConfig resolved = resolve(context, customizers);
    target.setUsername(username);
    target.setPassword(resolved.clearPassword ? "" : password);
    target.setUrl(resolved.url);
    target.setDriver(resolved.driver);
    if (resolved.customProperties != null) {
      target.setCustomProperties(resolved.customProperties);
    }
    return resolved;
  }

  /**
   * Determine whether the Ebean read pool targets a distinct endpoint from PRIMARY. Consults
   * registered customizers first (failing fast if multiple claim), then falls back to URL
   * inequality.
   */
  public static boolean isDistinctReadEndpoint(
      @Nonnull EbeanConfiguration ebeanConfig,
      @Nullable Environment environment,
      @Nonnull List<JdbcConnectionCustomizer> customizers) {
    Boolean claimed = null;
    String claimantName = null;
    for (JdbcConnectionCustomizer customizer : customizers) {
      Optional<Boolean> candidate = customizer.isDistinctReadEndpoint(ebeanConfig, environment);
      if (candidate != null && candidate.isPresent()) {
        if (claimed != null) {
          throw new IllegalStateException(
              "Multiple JdbcConnectionCustomizers claimed isDistinctReadEndpoint: "
                  + claimantName
                  + " and "
                  + customizer.getClass().getName());
        }
        claimed = candidate.get();
        claimantName = customizer.getClass().getName();
      }
    }
    if (claimed != null) {
      return claimed;
    }
    ReadPoolConfiguration readPool = ebeanConfig.getReadPool();
    String primaryUrl = ebeanConfig.getUrl();
    String readUrl =
        readPool != null && StringUtils.hasText(readPool.getUrl()) ? readPool.getUrl() : primaryUrl;
    return readUrl != null && !readUrl.equals(primaryUrl);
  }
}
