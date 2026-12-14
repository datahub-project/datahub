package com.linkedin.metadata.search.elasticsearch.query.template;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchQueryBuilder;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ResolvedSearchTemplate;
import io.datahubproject.metadata.exception.ActorAccessException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Caller URN (named by the request, or by the View it searches through), otherwise the seed for the
 * fulltext flag. The seed's routes then choose the template. A miss with no default stays on the
 * current template. A route's {@code match} conditions read the full request entity set, the
 * surface, and the set's semantic eligibility.
 */
public class SearchTemplateSelector {
  private final SearchTemplateConfiguration configuration;
  private final SearchTemplateLoader loader;
  private final SearchTemplateGates gates;

  public SearchTemplateSelector(
      @Nonnull SearchTemplateConfiguration configuration,
      @Nonnull SearchTemplateLoader loader,
      @Nonnull SearchTemplateGates gates) {
    if (configuration.getMaxRouteHops() <= 0) {
      throw new IllegalArgumentException(
          "elasticsearch.search.v3.templates.maxRouteHops must be positive");
    }
    this.configuration = configuration;
    this.loader = loader;
    this.gates = gates;
  }

  /**
   * @param entityNames the requested entity types, which route conditions read
   */
  @Nonnull
  public ResolvedSearchTemplate select(
      @Nonnull OperationContext opContext,
      @Nonnull String query,
      boolean fulltext,
      @Nullable SearchClientShim.SearchEngineType engineType,
      @Nonnull List<String> entityNames) {
    SearchTemplateRoutes.Inputs inputs =
        new SearchTemplateRoutes.Inputs(
            entityNames,
            opContext.getSearchContext().getSearchSurface(),
            gates.eligibility(entityNames));
    try {
      ResolvedSearchTemplate resolved =
          selectUnchecked(opContext, query, fulltext, engineType, inputs);
      SearchTemplateMetrics.selected(opContext, resolved.getUrn(), resolved.getEngineSlot());
      return resolved;
    } catch (ActorAccessException e) {
      // A refused read is an authorization result, not a template failure
      throw e;
    } catch (RuntimeException e) {
      SearchTemplateMetrics.renderFailure(opContext, "select");
      throw e;
    }
  }

  /**
   * A template the request or its View names is read under the usual policies, as reading it
   * through the entity APIs is: with view authorization on, a caller who may not read it may not
   * search with it. A View's template is checked too, since naming one in a View checks no read and
   * a View is resolved without checking the caller may use it. System templates ({@code editable:
   * false}, as every shipped one is) are not checked: they hold no user content and may be the
   * defaults every search runs. The leaf alone is read for that, before anything is merged, so a
   * template the caller may not read cannot fail on its parents first. The templates a named one
   * reaches through parents and routes are not checked, because a template may only reference
   * system or global ones.
   */
  void requireReadable(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    ViewAuthorizationConfiguration config =
        opContext.getOperationContextConfig().getViewAuthorizationConfiguration();
    if (!config.isEnabled()
        || opContext.isSystemAuth()
        || !AuthUtil.isViewRestrictedEntityType(config, urn.getEntityType())) {
      return;
    }
    if (SearchTemplateWriteRules.isSystem(loader.leaf(opContext, urn.toString()))) {
      return;
    }
    if (!EntityAuthorizationUtils.canViewEntity(opContext, urn)) {
      throw new ActorAccessException("Not authorized to read search template " + urn);
    }
  }

  @Nonnull
  private ResolvedSearchTemplate selectUnchecked(
      @Nonnull OperationContext opContext,
      @Nonnull String query,
      boolean fulltext,
      @Nullable SearchClientShim.SearchEngineType engineType,
      @Nonnull SearchTemplateRoutes.Inputs inputs) {
    String requestDialect = SearchTemplateDialects.requestDialect(engineType);
    String engineKey = SearchTemplateDialects.engineKey(engineType);
    SearchFlags flags = opContext.getSearchContext().getSearchFlags();
    if (flags != null && flags.getSearchTemplate() != null) {
      requireReadable(opContext, flags.getSearchTemplate());
      ResolvedSearchTemplate resolved =
          walk(opContext, query, requestDialect, flags.getSearchTemplate().toString(), inputs);
      resolved.setEngineSlot(
          opContext.getSearchContext().isSearchTemplateFromView()
              ? SearchTemplateMetrics.SLOT_VIEW
              : SearchTemplateMetrics.SLOT_CALLER);
      return resolved;
    }
    String seed = fulltext ? "fulltext" : "structured";
    String surface = opContext.getSearchContext().getSearchSurface();
    Map<String, Object> surfaceSlots = surfaceSlots(surface, seed);
    Map<String, Object> globalSlots = configuration.getDefaults().get(seed);
    List<Candidate> candidates = new ArrayList<>();
    add(candidates, urnAt(surfaceSlots, engineKey), engineKey);
    add(candidates, urnAt(surfaceSlots, "default"), "default");
    add(candidates, urnAt(globalSlots, engineKey), engineKey);
    add(candidates, urnAt(globalSlots, "default"), "default");
    for (Candidate candidate : candidates) {
      MergedSearchTemplate template = loader.find(opContext, candidate.urn());
      if (template != null
          && SearchTemplateDialects.matches(template.getDialect(), requestDialect)) {
        ResolvedSearchTemplate resolved =
            walk(opContext, query, requestDialect, candidate.urn(), inputs);
        resolved.setEngineSlot(candidate.slot());
        return resolved;
      }
    }
    throw new SearchTemplateException(
        "No search template for seed " + seed + " on dialect " + requestDialect);
  }

  @Nonnull
  private ResolvedSearchTemplate walk(
      @Nonnull OperationContext opContext,
      @Nonnull String query,
      @Nonnull String requestDialect,
      @Nonnull String urn,
      @Nonnull SearchTemplateRoutes.Inputs inputs) {
    MergedSearchTemplate current = loadMatching(opContext, requestDialect, urn);
    List<String> chain = new ArrayList<>();
    Set<String> visited = new HashSet<>();
    boolean conditional = false;
    while (true) {
      if (!visited.add(current.getUrn())) {
        throw new SearchTemplateException("Search template route repeats " + current.getUrn());
      }
      if (visited.size() > configuration.getMaxRouteHops()) {
        throw new SearchTemplateException(
            "Search template route hop limit is " + configuration.getMaxRouteHops());
      }
      chain.add(current.getUrn());
      SearchTemplateRoutes.Decision decision = SearchTemplateRoutes.decide(current, query, inputs);
      if (decision.target() == null
          && query.startsWith(SearchQueryBuilder.STRUCTURED_QUERY_PREFIX)) {
        decision =
            SearchTemplateRoutes.decide(
                current,
                query.substring(SearchQueryBuilder.STRUCTURED_QUERY_PREFIX.length()),
                inputs);
      }
      if (decision.usedDefault()) {
        SearchTemplateMetrics.fallback(opContext, "route");
      }
      conditional |= decision.conditional();
      if (decision.target() == null) {
        ResolvedSearchTemplate resolved =
            new ResolvedSearchTemplate(current.getUrn(), current.getLastModified(), null, null);
        resolved.setRouteChain(chain);
        // The request inputs are the same on every hop, so they are recorded once
        resolved.setRouteMatch(conditional ? inputs.identity() : null);
        SearchTemplateMetrics.routeDepth(opContext, chain.size());
        return resolved;
      }
      current = loadMatching(opContext, requestDialect, decision.target());
    }
  }

  @Nonnull
  private MergedSearchTemplate loadMatching(
      @Nonnull OperationContext opContext, @Nonnull String requestDialect, @Nonnull String urn) {
    MergedSearchTemplate template = loader.load(opContext, urn);
    if (!SearchTemplateDialects.matches(template.getDialect(), requestDialect)) {
      throw new SearchTemplateException(
          "Search template "
              + urn
              + " is dialect "
              + template.getDialect()
              + " and this request is "
              + requestDialect);
    }
    return template;
  }

  @Nullable
  private Map<String, Object> surfaceSlots(@Nullable String surface, @Nonnull String seed) {
    if (surface == null || configuration.getSurfaces() == null) {
      return null;
    }
    Map<String, Map<String, Object>> intents = configuration.getSurfaces().get(surface);
    if (intents == null) {
      return null;
    }
    return intents.get(seed);
  }

  @Nullable
  private static String urnAt(@Nullable Map<String, Object> slots, @Nonnull String key) {
    if (slots == null) {
      return null;
    }
    Object value = slots.get(key);
    if (value instanceof String urn && !urn.isBlank()) {
      return urn;
    }
    return null;
  }

  private static void add(
      @Nonnull List<Candidate> candidates, @Nullable String urn, @Nonnull String slot) {
    if (urn == null) {
      return;
    }
    for (Candidate candidate : candidates) {
      if (candidate.urn().equals(urn)) {
        return;
      }
    }
    candidates.add(new Candidate(urn, slot));
  }

  private record Candidate(@Nonnull String urn, @Nonnull String slot) {}
}
