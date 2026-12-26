package com.linkedin.gms.factory.common;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.beans.factory.ObjectProvider;

/** Discovery and dispatch helper for {@link SqlSetupIamUserHandler} extensions. */
public final class SqlSetupIamUserHandlers {

  private SqlSetupIamUserHandlers() {}

  /**
   * Combine Spring-managed {@link SqlSetupIamUserHandler} beans (if present) with {@link
   * ServiceLoader} providers, deduplicated by implementation class.
   */
  @Nonnull
  public static List<SqlSetupIamUserHandler> load(
      @Nullable ObjectProvider<SqlSetupIamUserHandler> provider) {
    List<SqlSetupIamUserHandler> result = new ArrayList<>();
    Set<Class<?>> seen = new HashSet<>();
    if (provider != null) {
      provider
          .orderedStream()
          .forEach(
              handler -> {
                if (seen.add(handler.getClass())) {
                  result.add(handler);
                }
              });
    }
    for (SqlSetupIamUserHandler handler : ServiceLoader.load(SqlSetupIamUserHandler.class)) {
      if (seen.add(handler.getClass())) {
        result.add(handler);
      }
    }
    return List.copyOf(result);
  }

  /**
   * Find the unique {@link SqlSetupIamUserHandler} supporting {@code context}. Fails fast if more
   * than one handler claims the same target.
   */
  @Nonnull
  public static Optional<SqlSetupIamUserHandler> findHandler(
      @Nonnull SqlSetupIamUserContext context, @Nonnull List<SqlSetupIamUserHandler> handlers) {
    SqlSetupIamUserHandler matched = null;
    for (SqlSetupIamUserHandler handler : handlers) {
      if (handler.supports(context)) {
        if (matched != null) {
          throw new IllegalStateException(
              "Multiple SqlSetupIamUserHandlers support database type "
                  + context.dbType()
                  + ": "
                  + matched.getClass().getName()
                  + " and "
                  + handler.getClass().getName());
        }
        matched = handler;
      }
    }
    return Optional.ofNullable(matched);
  }
}
