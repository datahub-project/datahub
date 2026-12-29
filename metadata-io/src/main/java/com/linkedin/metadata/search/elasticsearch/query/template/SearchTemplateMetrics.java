package com.linkedin.metadata.search.elasticsearch.query.template;

import io.datahubproject.metadata.context.OperationContext;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Search-template counters and timers. Tags stay inside a fixed set: shipped template ids collapse
 * to those ids, and every other template is {@code custom}.
 */
public final class SearchTemplateMetrics {
  public static final String SELECTED = "search.template.selected";
  public static final String SERVED = "search.template.served";
  public static final String RENDER_FAILURE = "search.template.render.failure";
  public static final String ROUTE_DEPTH = "search.template.route.depth";
  public static final String LADDER_DEPTH = "search.template.ladder.depth";
  public static final String FALLBACK = "search.template.fallback";
  public static final String KEYWORD_RERANK_KEPT = "search.template.keywordRerank.kept";
  public static final String VECTOR_RETRIEVAL = "search.template.vectorRetrieval";
  public static final String KEYWORD_FALLBACK = "search.template.keywordFallback";
  public static final String RUNG = "search.template.rung";
  public static final String CLAUSE_BUDGET = "search.template.clause.budget.reduction";
  public static final String UNMATCHABLE_MINIMUM = "search.template.clauses.unmatchableMinimum";
  public static final String CACHE_AGE = "search.template.cache.age";
  public static final String CACHE = "search.template.cache";
  public static final String SHADOW = "search.template.shadow";
  public static final String VIEW_TEMPLATE_SKIPPED = "search.template.viewTemplateSkipped";
  public static final String NEUTRAL_SIGNAL = "search.template.ranking.neutralSignal";

  public static final String SLOT_CALLER = "caller";

  /**
   * The template the View the search runs through names, which selection treats as the caller's.
   */
  public static final String SLOT_VIEW = "view";

  private static final Set<String> SURFACES =
      Set.of(
          SearchTemplateSurfaces.SEARCH_ENTITIES,
          SearchTemplateSurfaces.SCROLL_ENTITIES,
          SearchTemplateSurfaces.AGGREGATE_ENTITIES,
          SearchTemplateSurfaces.SEMANTIC_SEARCH);

  private static final Set<String> SLOTS =
      Set.of(
          "default",
          "elasticsearch8",
          "elasticsearch9",
          "opensearch2",
          "opensearch3",
          "postgres",
          SLOT_CALLER,
          SLOT_VIEW);

  private SearchTemplateMetrics() {}

  public static void selected(
      @Nonnull OperationContext opContext, @Nonnull String urn, @Nullable String slot) {
    counter(opContext, SELECTED, "template", templateLabel(urn), "slot", slotLabel(slot));
  }

  /** A shadow render. The template was not executed. */
  public static void shadow(
      @Nonnull OperationContext opContext, @Nonnull String urn, @Nullable String surface) {
    counter(opContext, SHADOW, "template", templateLabel(urn), "surface", surfaceLabel(surface));
  }

  public static void served(@Nonnull OperationContext opContext, @Nonnull String urn) {
    counter(opContext, SERVED, "template", templateLabel(urn));
  }

  public static void renderFailure(@Nonnull OperationContext opContext, @Nonnull String stage) {
    counter(opContext, RENDER_FAILURE, "stage", stage);
  }

  /**
   * An engine-stage signal added no function for this search, by reason: {@code noDefinition} or
   * {@code notNumber} for a structured property, {@code classpath} for a structured property in
   * classpath mode, which reads no stored definition, {@code unmapped} for a field a searched index
   * does not map with the type the signal reads, and {@code mappingError} when the mapping of a
   * searched index could not be read. Counted once per property or field per compile, however many
   * formula terms read it.
   */
  public static void neutralSignal(@Nonnull OperationContext opContext, @Nonnull String reason) {
    counter(opContext, NEUTRAL_SIGNAL, "reason", reason);
  }

  public static void routeDepth(@Nonnull OperationContext opContext, int depth) {
    distribution(opContext, ROUTE_DEPTH, depth);
  }

  public static void ladderDepth(@Nonnull OperationContext opContext, int depth) {
    distribution(opContext, LADDER_DEPTH, depth);
  }

  public static void fallback(@Nonnull OperationContext opContext, @Nonnull String kind) {
    counter(opContext, FALLBACK, "kind", kind);
  }

  /**
   * A search on {@code surface} left out the template its View names, because that template cannot
   * serve the surface: semantic search with a template that reaches no vector rung. The View's
   * filter still applied.
   */
  public static void viewTemplateSkipped(
      @Nonnull OperationContext opContext, @Nonnull String urn, @Nullable String surface) {
    counter(
        opContext,
        VIEW_TEMPLATE_SKIPPED,
        "template",
        templateLabel(urn),
        "surface",
        surfaceLabel(surface));
  }

  /**
   * A keywordRerank rung kept keyword order, by reason. Not a template fallback: hybrid read off or
   * a request without Document rows keeps keyword order by design.
   */
  public static void keywordRerankKept(
      @Nonnull OperationContext opContext, @Nonnull String reason) {
    counter(opContext, KEYWORD_RERANK_KEPT, "reason", reason);
  }

  /**
   * A vector rung decision, by outcome: one of {@link SearchTemplateVectorRetrieval}'s outcomes.
   * Not a template fallback: an empty window, a clamped cap, a floor, or a page past the window are
   * expected states. Only a failure that follows {@code next} is also counted as a ladder fallback.
   */
  public static void vectorRetrieval(@Nonnull OperationContext opContext, @Nonnull String outcome) {
    counter(opContext, VECTOR_RETRIEVAL, "outcome", outcome);
  }

  /**
   * Semantic search, or a keyword search through a template the caller named, served keyword
   * results because it could not embed the query and the caller opted in, by the reason the
   * embedding failed.
   */
  public static void keywordFallback(@Nonnull OperationContext opContext, @Nonnull String reason) {
    counter(opContext, KEYWORD_FALLBACK, "reason", reason);
  }

  public static void rung(
      @Nonnull OperationContext opContext, int depth, boolean parallel, long durationNanos) {
    opContext
        .getMetricUtils()
        .ifPresent(
            metrics ->
                metrics.recordTimer(RUNG, durationNanos, "position", position(depth, parallel)));
  }

  public static void clauseBudget(@Nonnull OperationContext opContext, @Nonnull String kind) {
    counter(opContext, CLAUSE_BUDGET, "kind", kind);
  }

  /** A search whose clauses minimum asks for more should clauses than the merged query has. */
  public static void unmatchableMinimum(@Nonnull OperationContext opContext, @Nonnull String urn) {
    counter(opContext, UNMATCHABLE_MINIMUM, "template", templateLabel(urn));
  }

  /** {@code ageMillis} is how long the served merge has been cached. */
  public static void cache(@Nonnull OperationContext opContext, long ageMillis) {
    counter(opContext, CACHE, "outcome", "hit");
    distribution(opContext, CACHE_AGE, Math.max(0, ageMillis));
  }

  @Nonnull
  static String templateLabel(@Nullable String urn) {
    if (urn == null || urn.isBlank()) {
      return "custom";
    }
    try {
      if (!SearchTemplateBootstrap.urns().contains(urn)) {
        return "custom";
      }
    } catch (RuntimeException e) {
      return "custom";
    }
    int colon = urn.lastIndexOf(':');
    String id = colon < 0 ? urn : urn.substring(colon + 1);
    return id.isBlank() ? "custom" : id;
  }

  @Nonnull
  static String surfaceLabel(@Nullable String surface) {
    if (surface != null && SURFACES.contains(surface)) {
      return surface;
    }
    return "other";
  }

  @Nonnull
  static String slotLabel(@Nullable String slot) {
    if (slot != null && SLOTS.contains(slot)) {
      return slot;
    }
    return "other";
  }

  @Nonnull
  private static String position(int depth, boolean parallel) {
    if (parallel) {
      return "parallel";
    }
    if (depth <= 0) {
      return "first";
    }
    if (depth == 1) {
      return "next";
    }
    return "deeper";
  }

  private static void counter(
      @Nonnull OperationContext opContext, @Nonnull String name, @Nonnull String... tags) {
    opContext.getMetricUtils().ifPresent(metrics -> metrics.incrementMicrometer(name, 1, tags));
  }

  private static void distribution(
      @Nonnull OperationContext opContext, @Nonnull String name, long value) {
    opContext.getMetricUtils().ifPresent(metrics -> metrics.recordDistribution(name, value));
  }
}
