package io.datahubproject.metadata.context;

import com.datahub.authentication.Authentication;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.authorization.EntitySpec;
import com.datahub.context.ConfigEnrichment;
import com.datahub.context.Enrichment;
import com.datahub.context.EnrichmentBundle;
import com.datahub.context.OperationFingerprint;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.hash.Hashing;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.graph.cache.EntityGraphCache;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.query.LineageFlags;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.elasticsearch.canonicalization.QueryTimeCanonicalizer;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.telemetry.EnrichingSpanProcessor;
import io.datahubproject.metadata.context.usage.instrumentation.SessionContextEnricher;
import io.datahubproject.metadata.exception.ActorAccessException;
import io.datahubproject.metadata.exception.OperationContextException;
import io.datahubproject.metadata.exception.TraceException;
import io.opentelemetry.context.Scope;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/**
 * These contexts define a read/write context which allows more flexibility when reading and writing
 * to various data stores. This context can be considered per **operation** and allows for
 * supporting database read replicas, mirroring or sharding across multiple databases/elasticsearch
 * instances, and separation of data at the storage level.
 *
 * <p>Different operations might also include different EntityRegistries
 *
 * <p>An integral part of the operation's context is additionally the user's identity and this
 * context encompasses the `Authentication` context.
 */
@Builder(toBuilder = true)
@Getter
@Slf4j
public class OperationContext implements AuthorizationSession, OperationFingerprint {

  /**
   * This should be the primary entry point when a request is made to Rest.li, OpenAPI, Graphql or
   * other service layers.
   *
   * <p>Copy the context from a system level context to a specific request/user context. Inheriting
   * all other contexts except for the sessionActor. Consider this a down leveling of the access.
   *
   * <p>This allows the context to contain system context such as elasticsearch and database
   * contexts which are inherited from the system.
   *
   * @param systemOperationContext the base operation context
   * @param sessionAuthentication the lower level authentication
   * @param allowSystemAuthentication whether the context is allowed to escalate as needed
   * @return the new context
   */
  @Nonnull
  public static OperationContext asSession(
      OperationContext systemOperationContext,
      @Nonnull RequestContext.RequestContextBuilder requestContext,
      @Nonnull Authorizer authorizer,
      @Nonnull Authentication sessionAuthentication,
      boolean allowSystemAuthentication) {
    return OperationContext.asSession(
        systemOperationContext,
        requestContext.metricUtils(systemOperationContext.getMetricUtils().orElse(null)),
        authorizer,
        sessionAuthentication,
        allowSystemAuthentication,
        false);
  }

  @Nonnull
  public static OperationContext asSession(
      OperationContext systemOperationContext,
      @Nonnull RequestContext.RequestContextBuilder requestContext,
      @Nonnull Authorizer authorizer,
      @Nonnull Authentication sessionAuthentication,
      boolean allowSystemAuthentication,
      boolean skipCache)
      throws ActorAccessException {
    OperationContextConfig sessionConfig =
        systemOperationContext.getOperationContextConfig().toBuilder()
            .allowSystemAuthentication(allowSystemAuthentication)
            .build();
    SessionContextEnricher enricher = sessionConfig.getSessionContextEnricher();
    RequestContext.RequestContextBuilder sessionRequestBuilder =
        requestContext.metricUtils(systemOperationContext.getMetricUtils().orElse(null));
    if (enricher != null) {
      enricher.enrichBeforeBuild(sessionRequestBuilder, sessionAuthentication);
    }
    RequestContext builtRequestContext = sessionRequestBuilder.build();
    // Propagate enrichments from the request-side context (populated by upstream filters via
    // RequestContext#REQUEST_ENRICHMENTS_ATTR) into the session-scoped OperationContext, so
    // downstream code can retrieve them via getEnrichment(Class).
    final EnrichmentBundle sessionEnrichmentBundle = builtRequestContext.getEnrichmentBundle();
    // A request never removes stored retired references, even when the context it starts from may.
    final ValidationContext systemValidationContext = systemOperationContext.getValidationContext();
    OperationContext sessionContext =
        systemOperationContext.toBuilder()
            .operationContextConfig(sessionConfig)
            .authorizationContext(AuthorizationContext.builder().authorizer(authorizer).build())
            .requestContext(builtRequestContext)
            .validationContext(
                systemValidationContext != null
                        && systemValidationContext.isRemovesRetiredReferences()
                    ? systemValidationContext.toBuilder().removesRetiredReferences(false).build()
                    : systemValidationContext)
            .enrichmentBundle(sessionEnrichmentBundle)
            .build(sessionAuthentication, skipCache);
    if (enricher != null) {
      enricher.onSessionReady(sessionContext);
    }
    return sessionContext;
  }

  /**
   * Apply a set of default flags on top of any existing search flags
   *
   * @param opContext
   * @param flagDefaults
   * @return
   */
  public static OperationContext withSearchFlags(
      OperationContext opContext, Function<SearchFlags, SearchFlags> flagDefaults) {

    try {
      return opContext.toBuilder()
          // update search flags for the request's session
          .searchContext(opContext.getSearchContext().withFlagDefaults(flagDefaults))
          .build(opContext.getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Apply a set of default flags on top of any existing lineage flags
   *
   * @param opContext
   * @param flagDefaults
   * @return
   */
  public static OperationContext withLineageFlags(
      OperationContext opContext, Function<LineageFlags, LineageFlags> flagDefaults) {

    try {
      return opContext.toBuilder()
          // update lineage flags for the request's session
          .searchContext(opContext.getSearchContext().withLineageFlagDefaults(flagDefaults))
          .build(opContext.getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  public static OperationContext withReadPreference(
      @Nonnull OperationContext opContext, @Nonnull ReadPreference readPreference) {
    try {
      return opContext.toBuilder()
          .primaryStorageContext(
              opContext.getPrimaryStorageContext().withReadPreference(readPreference))
          .build(opContext.getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Set the system authentication object AND allow escalation of privilege for the session. This
   * OperationContext typically serves the default.
   *
   * <p>If you'd like to set the system authentication but not allow escalation, use the
   * systemActorContext() directly which does not reconfigure the escalation configuration.
   *
   * @param systemAuthentication the system authentication
   * @return builder
   */
  public static OperationContext asSystem(
      @Nonnull OperationContextConfig config,
      @Nonnull Authentication systemAuthentication,
      @Nonnull EntityRegistry entityRegistry,
      @Nullable ServicesRegistryContext servicesRegistryContext,
      @Nullable SearchContext searchContext,
      @Nullable RetrieverContext retrieverContext,
      @Nonnull ValidationContext validationContext,
      @Nullable SystemTelemetryContext systemTelemetryContext,
      boolean enforceExistenceEnabled) {

    return OperationContext.asSystem(
        config,
        systemAuthentication,
        entityRegistry,
        servicesRegistryContext,
        searchContext,
        retrieverContext,
        validationContext,
        systemTelemetryContext,
        PrimaryStorageContext.EMPTY,
        enforceExistenceEnabled);
  }

  public static OperationContext asSystem(
      @Nonnull OperationContextConfig config,
      @Nonnull Authentication systemAuthentication,
      @Nonnull EntityRegistry entityRegistry,
      @Nullable ServicesRegistryContext servicesRegistryContext,
      @Nullable SearchContext searchContext,
      @Nullable RetrieverContext retrieverContext,
      @Nonnull ValidationContext validationContext,
      @Nullable SystemTelemetryContext systemTelemetryContext,
      @Nullable PrimaryStorageContext primaryStorageContext,
      boolean enforceExistenceEnabled) {
    return OperationContext.asSystem(
        config,
        systemAuthentication,
        entityRegistry,
        servicesRegistryContext,
        searchContext,
        retrieverContext,
        validationContext,
        ObjectMapperContext.DEFAULT,
        systemTelemetryContext,
        primaryStorageContext,
        enforceExistenceEnabled);
  }

  public static OperationContext asSystem(
      @Nonnull OperationContextConfig config,
      @Nonnull Authentication systemAuthentication,
      @Nonnull EntityRegistry entityRegistry,
      @Nullable ServicesRegistryContext servicesRegistryContext,
      @Nullable SearchContext searchContext,
      @Nullable RetrieverContext retrieverContext,
      @Nonnull ValidationContext validationContext,
      @Nonnull ObjectMapperContext objectMapperContext,
      @Nullable SystemTelemetryContext systemTelemetryContext,
      @Nullable PrimaryStorageContext primaryStorageContext,
      boolean enforceExistenceEnabled) {
    ActorContext systemActorContext =
        ActorContext.builder()
            .systemAuth(true)
            .authentication(systemAuthentication)
            .enforceExistenceEnabled(enforceExistenceEnabled)
            .build();
    OperationContextConfig systemConfig =
        config.toBuilder().allowSystemAuthentication(true).build();

    try {
      return OperationContext.builder()
          .operationContextConfig(systemConfig)
          .systemActorContext(systemActorContext)
          .searchContext(searchContext != null ? searchContext : SearchContext.EMPTY)
          .entityRegistryContext(EntityRegistryContext.builder().build(entityRegistry))
          .servicesRegistryContext(servicesRegistryContext)
          // Authorizer.EMPTY doesn't actually apply to system auth
          .authorizationContext(
              AuthorizationContext.builder().authorizer(Authorizer.SYSTEM).build())
          .retrieverContext(retrieverContext)
          .validationContext(validationContext)
          .objectMapperContext(objectMapperContext)
          .systemTelemetryContext(systemTelemetryContext)
          .primaryStorageContext(
              primaryStorageContext != null ? primaryStorageContext : PrimaryStorageContext.EMPTY)
          .build(systemAuthentication, enforceExistenceEnabled);
    } catch (Exception e) {
      throw new RuntimeException("Failed to build OperationContext", e);
    }
  }

  @Nonnull private final OperationContextConfig operationContextConfig;
  @Nonnull private final ActorContext sessionActorContext;
  @Nullable private final ActorContext systemActorContext;
  @Nonnull private final SearchContext searchContext;
  @Nonnull private final AuthorizationContext authorizationContext;
  @Nonnull private final EntityRegistryContext entityRegistryContext;
  @Nullable private final ServicesRegistryContext servicesRegistryContext;
  @Nullable private final RequestContext requestContext;
  @Nonnull private final RetrieverContext retrieverContext;
  @Nonnull private final ObjectMapperContext objectMapperContext;
  @Nonnull private final ValidationContext validationContext;
  @Nullable private final SystemTelemetryContext systemTelemetryContext;
  @Nonnull private final PrimaryStorageContext primaryStorageContext;

  /**
   * Typed, class-keyed enrichments propagated from the request-side {@link RequestContext} at
   * {@link #asSession} time, or stamped programmatically for bootstrap paths that need per-domain
   * context without an HTTP request. Retrieve via {@link #getEnrichment(Class)}.
   *
   * <p>Backing field is nullable (contexts with no enrichments carry a null bundle). Callers must
   * use {@link #getEnrichmentBundle()} which normalizes null to {@link EnrichmentBundle#EMPTY} —
   * this closes the {@code opCtx.getEnrichmentBundle().plus(...)} NPE footgun.
   */
  @Nullable private final EnrichmentBundle enrichmentBundle;

  /**
   * Non-null accessor for the enrichment bundle. Returns {@link EnrichmentBundle#EMPTY} when no
   * enrichments were stamped, so callers can chain {@code .plus(...)} / {@code .get(...)} without
   * null checks. Overrides Lombok's generated getter for this field only.
   */
  @Nonnull
  public EnrichmentBundle getEnrichmentBundle() {
    return enrichmentBundle == null ? EnrichmentBundle.EMPTY : enrichmentBundle;
  }

  /**
   * Canonicalizes wall-clock derived query time windows so that requests asking the same logical
   * question produce an identical Elasticsearch/OpenSearch query. Nullable so that the ~50 places
   * that construct an OperationContext (tests included) need no change; {@link
   * #getQueryTimeCanonicalizer()} substitutes a pass-through instance when unset.
   */
  @Nullable private final QueryTimeCanonicalizer queryTimeCanonicalizer;

  // Mutable collection for pending aspect deletions during validation
  // This is per-operation and not shared across threads, so ArrayList is safe
  @Builder.Default @Nonnull
  private final List<Object> pendingDeletions = new java.util.ArrayList<>();

  public OperationContext withSearchFlags(
      @Nonnull Function<SearchFlags, SearchFlags> flagDefaults) {
    return OperationContext.withSearchFlags(this, flagDefaults);
  }

  public OperationContext withLineageFlags(
      @Nonnull Function<LineageFlags, LineageFlags> flagDefaults) {
    return OperationContext.withLineageFlags(this, flagDefaults);
  }

  public OperationContext withReadPreference(@Nonnull ReadPreference readPreference) {
    return OperationContext.withReadPreference(this, readPreference);
  }

  /**
   * Internal index-occupancy checks skip template execution. Does not change the search surface or
   * the template a user search would select.
   */
  @Nonnull
  public OperationContext withSkipTemplateExecution(boolean skipTemplateExecution) {
    try {
      return toBuilder()
          .searchContext(
              getSearchContext().toBuilder().skipTemplateExecution(skipTemplateExecution).build())
          .build(getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Applies the search template the View this search runs through names, as if the request had
   * named it in {@code searchFlags.searchTemplate}, unless the request names its own. Selection
   * reports a template applied here in the {@code view} slot. A null {@code template} leaves the
   * context unchanged.
   */
  @Nonnull
  public OperationContext withViewSearchTemplate(@Nullable Urn template) {
    final SearchFlags flags = getSearchContext().getSearchFlags();
    if (template == null || (flags != null && flags.hasSearchTemplate())) {
      return this;
    }
    final OperationContext named = withSearchFlags(f -> f.setSearchTemplate(template));
    try {
      return named.toBuilder()
          .searchContext(named.getSearchContext().toBuilder().searchTemplateFromView(true).build())
          .build(named.getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Drops the search template {@link #withViewSearchTemplate} applied, so the search selects its
   * template as if the View named none. The View's filter is not touched. A template the request
   * named itself is kept, and a context with no View template is returned unchanged.
   */
  @Nonnull
  public OperationContext withoutViewSearchTemplate() {
    if (!getSearchContext().isSearchTemplateFromView()) {
      return this;
    }
    final OperationContext unnamed =
        withSearchFlags(
            f -> {
              f.removeSearchTemplate();
              return f;
            });
    try {
      return unnamed.toBuilder()
          .searchContext(
              unnamed.getSearchContext().toBuilder().searchTemplateFromView(false).build())
          .build(unnamed.getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /** Tags the search surface used to select a query template. Does not select the template. */
  @Nonnull
  public OperationContext withSearchSurface(@Nullable String searchSurface) {
    try {
      return toBuilder()
          .searchContext(getSearchContext().toBuilder().searchSurface(searchSurface).build())
          .build(getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /** Records caller-owned optional filter fields for template matched-field reporting. */
  @Nonnull
  public OperationContext withCallerOptionalFilterFields(@Nonnull Set<String> fields) {
    try {
      return toBuilder()
          .searchContext(
              getSearchContext().toBuilder().callerOptionalFilterFields(Set.copyOf(fields)).build())
          .build(getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /** Records whether the caller's own filter had a criterion; see {@link SearchContext}. */
  public OperationContext withCallerFiltered(boolean callerFiltered) {
    try {
      return toBuilder()
          .searchContext(getSearchContext().toBuilder().callerFiltered(callerFiltered).build())
          .build(getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /** Records the filter a similarity anchor must pass; see {@link SearchContext}. */
  @Nonnull
  public OperationContext withAnchorFilter(@Nullable Filter anchorFilter) {
    try {
      return toBuilder()
          .searchContext(getSearchContext().toBuilder().anchorFilter(anchorFilter).build())
          .build(getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Records the template chosen for this invocation. Selection does not read this field. Replaces
   * any template recorded by a previous query on the copied context.
   */
  /**
   * Attaches the process-wide template runtime. A null runtime leaves templates off. Copies keep
   * the runtime already on this context.
   */
  @Nonnull
  public OperationContext withSearchTemplateRuntime(
      @Nullable SearchTemplateRuntime searchTemplateRuntime) {
    try {
      return toBuilder()
          .searchContext(
              getSearchContext().toBuilder().searchTemplateRuntime(searchTemplateRuntime).build())
          .build(getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  @Nonnull
  public OperationContext withResolvedSearchTemplate(
      @Nullable ResolvedSearchTemplate resolvedSearchTemplate) {
    try {
      return toBuilder()
          .searchContext(
              getSearchContext().toBuilder().resolvedSearchTemplate(resolvedSearchTemplate).build())
          .build(getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Attach the query time canonicalizer. Applied once when the system context is built; derived
   * session contexts inherit it through {@code toBuilder()}.
   */
  public OperationContext withQueryTimeCanonicalizer(
      @Nonnull QueryTimeCanonicalizer queryTimeCanonicalizer) {
    try {
      return toBuilder()
          .queryTimeCanonicalizer(queryTimeCanonicalizer)
          .build(getSessionActorContext(), false);
    } catch (OperationContextException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Never null: falls back to a pass-through canonicalizer when none was configured, so call sites
   * need no null handling and an unconfigured context behaves exactly as before the feature
   * existed.
   */
  @Nonnull
  public QueryTimeCanonicalizer getQueryTimeCanonicalizer() {
    return queryTimeCanonicalizer != null
        ? queryTimeCanonicalizer
        : QueryTimeCanonicalizer.DISABLED;
  }

  /**
   * The canonical view of "now" for this operation, read from the clock once.
   *
   * <p>Derive every wall-clock-based bound of a query from a single call so the bounds stay
   * consistent with each other, and only for values the application derives itself - a timestamp
   * the caller supplied explicitly must be passed through untouched.
   */
  @Nonnull
  public QueryTimeCanonicalizer.CanonicalNow canonicalNow() {
    return getQueryTimeCanonicalizer().now();
  }

  public OperationContext asSession(
      @Nonnull RequestContext.RequestContextBuilder requestContext,
      @Nonnull Authorizer authorizer,
      @Nonnull Authentication sessionAuthentication)
      throws ActorAccessException {
    return OperationContext.asSession(
        this,
        requestContext.metricUtils(getMetricUtils().orElse(null)),
        authorizer,
        sessionAuthentication,
        getOperationContextConfig().isAllowSystemAuthentication(),
        false);
  }

  @Nonnull
  public EntityRegistry getEntityRegistry() {
    return entityRegistryContext.getEntityRegistry();
  }

  @Nonnull
  public LineageRegistry getLineageRegistry() {
    return entityRegistryContext.getLineageRegistry();
  }

  @Nonnull
  public Set<String> getEntityAspectNames(String entityType) {
    return getEntityRegistryContext().getEntityAspectNames(entityType);
  }

  @Nonnull
  public Set<String> getEntityAspectNames(Urn urn) {
    return getEntityRegistryContext().getEntityAspectNames(urn);
  }

  @Nonnull
  public String getKeyAspectName(@Nonnull final Urn urn) {
    return getEntityRegistryContext().getKeyAspectName(urn);
  }

  /**
   * {@link OperationFingerprint#getActor()} — effective actor URN (system when escalation allowed,
   * otherwise session actor).
   */
  @Override
  @Nonnull
  public Urn getActor() {
    return getActorContext().getActorUrn();
  }

  /**
   * Requests for a generic authentication should return the system first if allowed.
   *
   * @return an entity client
   */
  @Nonnull
  public ActorContext getActorContext() {
    if (operationContextConfig.isAllowSystemAuthentication() && systemActorContext != null) {
      return systemActorContext;
    } else {
      return sessionActorContext;
    }
  }

  /**
   * Other users within the same group as the actor
   *
   * @return
   */
  public Collection<Urn> getActorPeers() {
    return authorizationContext.getAuthorizer().getActorPeers(sessionActorContext.getActorUrn());
  }

  /** Groups the session actor belongs to. */
  public Collection<Urn> getActorGroups() {
    return authorizationContext.getAuthorizer().getActorGroups(sessionActorContext.getActorUrn());
  }

  /**
   * Whether default authentication is system level. Implements {@link
   * com.datahub.context.OperationFingerprint#isSystemAuth()}.
   */
  @Override
  public boolean isSystemAuth() {
    return operationContextConfig.isAllowSystemAuthentication()
        && sessionActorContext.isSystemAuth();
  }

  /**
   * Requests for a generic authentication should return the system first if allowed.
   *
   * @return an entity client
   */
  public Authentication getAuthentication() {
    return getActorContext().getAuthentication();
  }

  public Authentication getSessionAuthentication() {
    return sessionActorContext.getAuthentication();
  }

  public Optional<Authentication> getSystemAuthentication() {
    return Optional.ofNullable(systemActorContext).map(ActorContext::getAuthentication);
  }

  /** AuditStamp prefer session authentication */
  public AuditStamp getAuditStamp(@Nullable Long currentTimeMs) {
    return AuditStampUtils.getAuditStamp(
        UrnUtils.getUrn(sessionActorContext.getAuthentication().getActor().toUrnStr()),
        currentTimeMs);
  }

  public AuditStamp getAuditStamp() {
    return getAuditStamp(null);
  }

  /**
   * This system context, letting its writes remove stored references to entity types the registry
   * retired. A write normally puts such a reference back when the request leaves it out, since
   * reads drop it; the cleanup that deletes the data of retired entity types needs it gone. Writes
   * of other unknown references, and writes that add a retired one, are treated as usual.
   *
   * <p>Only that cleanup calls this, in-process: nothing in a request or proposal sets it, and
   * {@link #asSession} drops it.
   *
   * @throws IllegalStateException on a context that is not system-authenticated
   */
  @Nonnull
  public OperationContext withRetiredReferenceRemoval() {
    if (!isSystemAuth()) {
      throw new IllegalStateException(
          "withRetiredReferenceRemoval requires a system-authenticated context");
    }
    final ValidationContext.ValidationContextBuilder validation =
        validationContext != null ? validationContext.toBuilder() : ValidationContext.builder();
    return toBuilder()
        .validationContext(validation.removesRetiredReferences(true).build())
        .build(getSessionActorContext(), false);
  }

  /**
   * Whether this context's writes may remove stored references to retired entity types: set by
   * {@link #withRetiredReferenceRemoval()}, and honoured only while the context is
   * system-authenticated.
   */
  public boolean removesRetiredReferences() {
    return isSystemAuth()
        && validationContext != null
        && validationContext.isRemovesRetiredReferences();
  }

  @Nonnull
  public AspectRetriever getAspectRetriever() {
    return retrieverContext.getAspectRetriever();
  }

  @Nonnull
  public EntityGraphCache getEntityGraphCache() {
    return retrieverContext.getEntityGraphCache();
  }

  /**
   * Provides a cached authorizer interface in the context of the session user
   *
   * @param privilege the requested privilege
   * @param resourceSpec the optional resource that is the target of the privilege
   * @return authorization result
   */
  @Override
  public AuthorizationResult authorize(
      @Nonnull String privilege, @Nullable EntitySpec resourceSpec) {
    return authorizationContext.authorize(this, getSessionActorContext(), privilege, resourceSpec);
  }

  public AuthorizationResult authorize(
      @Nonnull String privilege,
      @Nullable EntitySpec resourceSpec,
      @Nonnull Collection<EntitySpec> subResources) {
    return authorizationContext.authorize(
        this, getSessionActorContext(), privilege, resourceSpec, subResources);
  }

  @Nullable
  public SystemMetadata withTraceId(@Nullable SystemMetadata systemMetadata) {
    return withTraceId(systemMetadata, false);
  }

  @Nullable
  public SystemMetadata withTraceId(@Nullable SystemMetadata systemMetadata, boolean force) {
    if (systemMetadata != null && systemTelemetryContext != null) {
      return systemTelemetryContext.withTraceId(systemMetadata, force);
    }
    return systemMetadata;
  }

  public SystemMetadata withProducerTrace(
      String operationName, @Nullable SystemMetadata systemMetadata, String topicName) {
    if (systemMetadata != null && systemTelemetryContext != null) {
      return systemTelemetryContext.withProducerTrace(operationName, systemMetadata, topicName);
    }
    return systemMetadata;
  }

  /**
   * Generic method to capture spans
   *
   * @param name name of the span
   * @param operation the actual logic
   * @param attributes additional attributes
   * @return the output from the logic
   * @param <T> generic
   */
  public <T> T withSpan(String name, Supplier<T> operation, String... attributes) {
    if (systemTelemetryContext != null) {
      try (Scope scope = EnrichingSpanProcessor.attach(this)) {
        return systemTelemetryContext.withSpan(name, operation, attributes);
      }
    } else {
      return operation.get();
    }
  }

  public void withSpan(String name, Runnable operation, String... attributes) {
    if (systemTelemetryContext != null) {
      try (Scope scope = EnrichingSpanProcessor.attach(this)) {
        systemTelemetryContext.withSpan(name, operation, attributes);
      }
    } else {
      operation.run();
    }
  }

  public void withQueueSpan(
      String name,
      SystemMetadata systemMetadata,
      String topicName,
      Runnable operation,
      String... attributes) {
    if (systemMetadata != null) {
      withQueueSpan(name, List.of(systemMetadata), topicName, operation, attributes);
    } else {
      operation.run();
    }
  }

  public void withQueueSpan(
      String name,
      List<SystemMetadata> systemMetadata,
      String topicName,
      Runnable operation,
      String... attributes) {
    if (systemTelemetryContext != null) {
      systemTelemetryContext.withQueueSpan(name, systemMetadata, topicName, operation, attributes);
    } else {
      operation.run();
    }
  }

  public String traceException(Set<Throwable> throwables) {
    try {
      return getObjectMapper()
          .writeValueAsString(
              throwables.stream().map(TraceException::new).collect(Collectors.toList()));
    } catch (JsonProcessingException e) {
      log.error("Error creating trace.", e);
    }
    return throwables.stream().map(Throwable::getMessage).collect(Collectors.joining("\n"));
  }

  public Optional<MetricUtils> getMetricUtils() {
    return Optional.ofNullable(systemTelemetryContext).map(SystemTelemetryContext::getMetricUtils);
  }

  /**
   * Return a unique id for this context. Typically useful for building cache keys. It is a SHA-256
   * digest of the context components' cache key tokens, so two contexts share an id only when every
   * component's token is equal.
   *
   * <p>The overall context id can be comprised of one or more other contexts depending on the
   * requirements.
   *
   * @return id representing this context instance's unique identifier
   */
  public String getGlobalContextId() {
    return contextId(
        new String[] {
          "config",
          "authorization",
          "actor",
          "search",
          "entityRegistry",
          "servicesRegistry",
          "request",
          "retriever",
          "objectMapper",
          "telemetry"
        },
        getOperationContextConfig(),
        getAuthorizationContext(),
        getSessionActorContext(),
        getSearchContext(),
        getEntityRegistryContext(),
        getServicesRegistryContext(),
        getRequestContext(),
        getRetrieverContext(),
        getObjectMapperContext(),
        getSystemTelemetryContext());
  }

  // Context id specific to contexts which impact search responses
  public String getSearchContextId() {
    return contextId(
        new String[] {
          "config", "actor", "search", "entityRegistry", "servicesRegistry", "retriever"
        },
        getOperationContextConfig(),
        getSessionActorContext(),
        getSearchContext(),
        getEntityRegistryContext(),
        getServicesRegistryContext(),
        getRetrieverContext());
  }

  // Context id specific to entity lookups (not search)
  public String getEntityContextId() {
    return contextId(
        new String[] {"config", "actor", "entityRegistry", "servicesRegistry", "primaryStorage"},
        getOperationContextConfig(),
        getSessionActorContext(),
        getEntityRegistryContext(),
        getServicesRegistryContext(),
        getPrimaryStorageContext());
  }

  /**
   * A SHA-256 digest of the components' tokens, each labeled and in a fixed order, so two different
   * contexts cannot share an id by their parts' hashes summing or colliding. A missing component
   * and one that does not change results both read as empty.
   */
  @Nonnull
  private String contextId(@Nonnull String[] labels, @Nonnull ContextInterface... components) {
    StringBuilder joined = new StringBuilder();
    for (int i = 0; i < components.length; i++) {
      String token = components[i] == null ? "" : components[i].getCacheKeyComponent().orElse("");
      joined.append(labels[i]).append('=').append(token.length()).append(':').append(token);
      joined.append('\n');
    }
    return Hashing.sha256().hashString(joined, StandardCharsets.UTF_8) + enrichmentCacheKeySuffix();
  }

  /**
   * Discriminator folded into {@link #getGlobalContextId()}, {@link #getSearchContextId()}, and
   * {@link #getEntityContextId()} for any per-request enrichment (a request-scoped identity), so a
   * cache keyed on those ids isolates by enrichment. The empty bundle adds nothing, so this is a
   * no-op when no enrichments are present and only starts to discriminate once a deployment stamps
   * one — discharging the "fold that discriminator into the OperationContext-level cache key"
   * obligation noted on {@code SearchContext#getCacheKeyComponent}.
   */
  private String enrichmentCacheKeySuffix() {
    // Collision-resistant string token (not the 32-bit hashCode) so two distinct enrichments can
    // never share a cache key. Empty bundle -> "", keeping the id byte-identical to a context with
    // no enrichments.
    String token = getEnrichmentBundle().stableCacheToken();
    return token.isEmpty() ? "" : "|" + token;
  }

  @Nonnull
  public String getRequestID() {
    return Optional.ofNullable(requestContext).map(RequestContext::getRequestID).orElse("");
  }

  @Nonnull
  public ObjectMapper getObjectMapper() {
    return objectMapperContext.getObjectMapper();
  }

  @Nonnull
  public ObjectMapper getYamlMapper() {
    return objectMapperContext.getYamlMapper();
  }

  /**
   * Add a pending aspect deletion request to be processed after the current transaction commits.
   * Used by aspect size validation to collect oversized aspects that need remediation deletion.
   */
  public void addPendingDeletion(@Nonnull Object request) {
    pendingDeletions.add(request);
  }

  /**
   * Get all pending aspect deletion requests for this operation. Returns a copy to prevent external
   * modification.
   */
  @Nonnull
  public List<Object> getPendingDeletions() {
    return new java.util.ArrayList<>(pendingDeletions);
  }

  /**
   * Clear all pending aspect deletion requests for this operation. Should be called after deletions
   * are processed.
   */
  public void clearPendingDeletions() {
    pendingDeletions.clear();
  }

  /**
   * Typed retrieval of an {@link Enrichment} stamped onto this operation. See {@link Enrichment}
   * for the extension pattern and {@link EnrichmentBundle} for the storage container.
   */
  @Override
  @Nonnull
  public <T extends Enrichment> Optional<T> getEnrichment(@Nonnull final Class<T> type) {
    // getEnrichmentBundle() normalizes null → EMPTY, so this is always safe.
    return getEnrichmentBundle().get(type);
  }

  /** The stamped {@link ConfigEnrichment}'s answer for {@code key}, else {@code defaultValue}. */
  @Override
  @Nonnull
  public <T> T getConfig(@Nonnull final String key, @Nonnull final T defaultValue) {
    return getEnrichment(ConfigEnrichment.class)
        .map(enrichment -> enrichment.resolve(this, key, defaultValue))
        .filter(value -> defaultValue.getClass().isInstance(value))
        .orElse(defaultValue);
  }

  /**
   * Return a new {@link OperationContext} with {@code enrichment} added to (or replacing) any
   * same-class entry in this context's enrichments. Copy-on-write — the original context is
   * unchanged. Useful for downstream services that need to enhance an existing enrichment, e.g.:
   *
   * <pre>{@code
   * MyEnrichment existing = opContext.getEnrichment(MyEnrichment.class).orElseThrow();
   * OperationContext updated = opContext.withEnrichment(existing.withFoo("bar"));
   * }</pre>
   *
   * <p>The record's own {@code withXxx(...)} methods (idiomatic Java records) produce the updated
   * value; this helper stitches it back into a new session context.
   */
  @Nonnull
  public OperationContext withEnrichment(@Nonnull final Enrichment enrichment) {
    // build(ActorContext, boolean) does not declare `throws OperationContextException` and this
    // path modifies only enrichmentBundle — no actor/auth invariant can trip. No wrapping needed;
    // any RuntimeException propagates with its original type intact.
    return this.toBuilder()
        .enrichmentBundle(getEnrichmentBundle().plus(enrichment))
        .build(getSessionActorContext(), false);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;

    OperationContext that = (OperationContext) o;
    return operationContextConfig.equals(that.operationContextConfig)
        && sessionActorContext.equals(that.sessionActorContext)
        && searchContext.equals(that.searchContext)
        && entityRegistryContext.equals(that.entityRegistryContext);
  }

  @Override
  public int hashCode() {
    int result = operationContextConfig.hashCode();
    result = 31 * result + sessionActorContext.hashCode();
    result = 31 * result + searchContext.hashCode();
    result = 31 * result + entityRegistryContext.hashCode();
    return result;
  }

  public static class OperationContextBuilder {

    @Nullable private PrimaryStorageContext primaryStorageContext;

    public OperationContextBuilder primaryStorageContext(
        @Nullable PrimaryStorageContext primaryStorageContext) {
      this.primaryStorageContext = primaryStorageContext;
      return this;
    }

    @Nonnull
    public OperationContext build(
        @Nonnull Authentication sessionAuthentication, boolean enforceExistenceEnabled) {
      return build(sessionAuthentication, false, enforceExistenceEnabled);
    }

    @Nonnull
    public OperationContext build(
        @Nonnull Authentication sessionAuthentication,
        boolean skipCache,
        boolean enforceExistenceEnabled) {
      final Authentication systemAuthentication = systemAuthenticationOrNull();
      final ActorContext provisionalActor =
          ActorContext.builder()
              .authentication(sessionAuthentication)
              .systemAuth(ActorContext.isSystemSession(sessionAuthentication, systemAuthentication))
              .enforceExistenceEnabled(enforceExistenceEnabled)
              .build();
      final OperationContext provisionalContext = build(provisionalActor, skipCache);
      final ActorContext sessionActor =
          this.authorizationContext.buildSessionActor(
              provisionalContext,
              sessionAuthentication,
              systemAuthentication,
              enforceExistenceEnabled);
      return build(sessionActor, skipCache);
    }

    @Nullable
    private Authentication systemAuthenticationOrNull() {
      return this.systemActorContext != null ? this.systemActorContext.getAuthentication() : null;
    }

    @Nonnull
    public OperationContext build(@Nonnull ActorContext sessionActor, boolean skipCache) {
      AspectRetriever retriever =
          skipCache
              ? this.retrieverContext.getAspectRetriever()
              : this.retrieverContext.getCachingAspectRetriever();

      OperationContext authContext =
          new OperationContext(
              this.operationContextConfig,
              sessionActor,
              this.systemActorContext,
              Objects.requireNonNull(this.searchContext),
              Objects.requireNonNull(this.authorizationContext),
              this.entityRegistryContext,
              this.servicesRegistryContext,
              this.requestContext,
              this.retrieverContext,
              this.objectMapperContext != null
                  ? this.objectMapperContext
                  : ObjectMapperContext.DEFAULT,
              this.validationContext,
              this.systemTelemetryContext,
              this.primaryStorageContext != null
                  ? this.primaryStorageContext
                  : PrimaryStorageContext.EMPTY,
              this.enrichmentBundle,
              this.queryTimeCanonicalizer,
              new java.util.ArrayList<>());

      if (!sessionActor.isActive(authContext, retriever)) {
        throw new ActorAccessException("Actor is not active");
      }

      return authContext;
    }

    private OperationContext build() {
      return null;
    }
  }
}
