package io.datahubproject.metadata.context;

import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import io.datahubproject.metadata.context.usage.instrumentation.SessionContextEnricher;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;

@Builder(toBuilder = true)
@Getter
@EqualsAndHashCode
public class OperationContextConfig implements ContextInterface {
  /**
   * Whether the given session authentication is allowed to assume the system authentication as
   * needed
   */
  private final boolean allowSystemAuthentication;

  /** Configuration for search authorization */
  private final ViewAuthorizationConfiguration viewAuthorizationConfiguration;

  /**
   * {@code featureFlags.entitySnapshotting}: when on, authorization and search treat version
   * snapshots, their column copies and version sets as their HEAD.
   */
  private final boolean entitySnapshotting;

  /** Optional usage-metrics instrumentation hook for {@link OperationContext#asSession}. */
  @Builder.Default private final SessionContextEnricher sessionContextEnricher = null;

  /**
   * The memoized cache key component. The configuration is built once and not changed, and the
   * token is rebuilt on every context id otherwise. Initialized and final, so the builder cannot
   * set it.
   */
  @EqualsAndHashCode.Exclude
  @Getter(AccessLevel.NONE)
  private final AtomicReference<String> cacheKeyToken = new AtomicReference<>();

  @Override
  public Optional<String> getCacheKeyComponent() {
    String memoized = cacheKeyToken.get();
    if (memoized != null) {
      return Optional.of(memoized);
    }
    // String forms, not hash codes: enum and class hash codes differ between JVMs. The resolved
    // unrestricted types are a set, so they are sorted.
    ViewAuthorizationConfiguration view = viewAuthorizationConfiguration;
    String token =
        view == null
            ? "view=null"
            : "view="
                + view.toBuilder().effectiveUnrestrictedEntityTypes(null).build()
                + ";unrestricted="
                + (view.getEffectiveUnrestrictedEntityTypes() == null
                    ? ""
                    : new TreeSet<>(view.getEffectiveUnrestrictedEntityTypes()));
    if (sessionContextEnricher != null) {
      token += ";enricher=" + sessionContextEnricher.getClass().getName();
    }
    // A system session sees unrestricted results only when system authentication is allowed
    token += ";allowSystemAuthentication=" + allowSystemAuthentication;
    cacheKeyToken.compareAndSet(null, token);
    return Optional.of(token);
  }
}
