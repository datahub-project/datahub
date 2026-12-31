package com.linkedin.datahub.graphql.resolvers.search;

import static com.linkedin.metadata.Constants.DOCUMENT_ENTITY_NAME;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;
import static com.linkedin.metadata.utils.SearchUtil.INDEX_VIRTUAL_FIELD;

import com.google.common.collect.ImmutableSet;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.AggregationMetadata;
import com.linkedin.metadata.search.AggregationMetadataArray;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.utils.elasticsearch.FilterUtils;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Utility class for adding entity-specific default filters to cross-entity searches.
 *
 * <p>When searching across multiple entity types (e.g., datasets, documents, charts), certain
 * entity types may have default filters that should be applied. This utility ensures those filters
 * only affect the target entity types without excluding other entities from search results.
 *
 * <p>Document publication and placement rules only apply to documents. Other types, such as
 * metrics, can have their own visible lifecycle stages.
 */
public class DefaultEntityFiltersUtil {

  /**
   * Set of field names used in default entity filters. These fields should be excluded from
   * aggregation results since they are system/hidden filters that shouldn't be shown to users.
   */
  public static final Set<String> DEFAULT_FILTER_FIELDS =
      ImmutableSet.of("state", "lifecycleStage", "showInGlobalContext");

  static final String PUBLISHED_LIFECYCLE_STAGE_URN = "urn:li:lifecycleStageType:PUBLISHED";

  private DefaultEntityFiltersUtil() {
    // Utility class - prevent instantiation
  }

  /**
   * Removes aggregation metadata for fields that are used in default entity filters. These fields
   * are hidden/system filters that shouldn't be shown to users in the facet results.
   *
   * @param searchResult The search result to cleanse
   * @return The same search result with default filter fields removed from aggregations
   */
  @Nonnull
  public static SearchResult removeDefaultFilterFieldsFromAggregations(
      @Nonnull SearchResult searchResult) {
    if (!searchResult.hasMetadata() || !searchResult.getMetadata().hasAggregations()) {
      return searchResult;
    }

    SearchResultMetadata metadata = searchResult.getMetadata();
    AggregationMetadataArray originalAggs = metadata.getAggregations();

    // Filter out aggregations for default filter fields
    List<AggregationMetadata> filteredAggs =
        originalAggs.stream()
            .filter(agg -> !DEFAULT_FILTER_FIELDS.contains(agg.getName()))
            .collect(Collectors.toList());

    // Only update if we actually filtered something out
    if (filteredAggs.size() < originalAggs.size()) {
      metadata.setAggregations(new AggregationMetadataArray(filteredAggs));
    }

    return searchResult;
  }

  /**
   * Removes aggregation metadata for fields that are used in default entity filters. These fields
   * are hidden/system filters that shouldn't be shown to users in the facet results.
   *
   * @param scrollResult The scroll result to cleanse
   * @return The same scroll result with default filter fields removed from aggregations
   */
  @Nonnull
  public static ScrollResult removeDefaultFilterFieldsFromAggregations(
      @Nonnull ScrollResult scrollResult) {
    if (!scrollResult.hasMetadata() || !scrollResult.getMetadata().hasAggregations()) {
      return scrollResult;
    }

    SearchResultMetadata metadata = scrollResult.getMetadata();
    AggregationMetadataArray originalAggs = metadata.getAggregations();

    // Filter out aggregations for default filter fields
    List<AggregationMetadata> filteredAggs =
        originalAggs.stream()
            .filter(agg -> !DEFAULT_FILTER_FIELDS.contains(agg.getName()))
            .collect(Collectors.toList());

    // Only update if we actually filtered something out
    if (filteredAggs.size() < originalAggs.size()) {
      metadata.setAggregations(new AggregationMetadataArray(filteredAggs));
    }

    return scrollResult;
  }

  /**
   * Adds default entity-specific filters with optional privilege-based bypass.
   *
   * @param baseFilter The existing filter to combine with default filters (can be null)
   * @param entityTypes List of entity type names being searched
   * @param applyShowInGlobalContext Whether to filter out showInGlobalContext=false documents. A
   *     branch of the base filter that filters on showInGlobalContext itself is not filtered.
   * @param canManageDocuments When true, unpublished documents are not filtered out (for users with
   *     MANAGE_DOCUMENTS privilege). DRAFT documents remain excluded regardless.
   * @return The combined filter with default entity filters applied
   */
  @Nullable
  public static Filter addDefaultEntityFilters(
      @Nullable Filter baseFilter,
      @Nonnull List<String> entityTypes,
      boolean applyShowInGlobalContext,
      boolean canManageDocuments) {

    // Check if any entity types require default filters
    if (!entityTypes.contains(DOCUMENT_ENTITY_NAME)) {
      return baseFilter;
    }

    ConjunctiveCriterion otherEntities = otherEntityBranch(entityTypes);
    Filter documentDefaults =
        buildDefaultFilter(applyShowInGlobalContext, canManageDocuments, otherEntities);

    if (baseFilter == null || !baseFilter.hasOr() || baseFilter.getOr().isEmpty()) {
      return documentDefaults;
    }

    // Placement is not an access rule, so a caller branch that filters on showInGlobalContext gets
    // the defaults without the placement clause. A filter on state or lifecycleStage lifts nothing,
    // since the published-document default controls who sees unpublished documents.
    Filter withoutPlacement = buildDefaultFilter(false, canManageDocuments, otherEntities);
    List<ConjunctiveCriterion> combined = new ArrayList<>();
    for (ConjunctiveCriterion branch : baseFilter.getOr()) {
      combined.addAll(
          FilterUtils.combineFilters(
                  new Filter().setOr(new ConjunctiveCriterionArray(branch)),
                  filtersOnPlacement(branch) ? withoutPlacement : documentDefaults)
              .getOr());
    }
    return new Filter().setOr(new ConjunctiveCriterionArray(combined));
  }

  /** Whether a caller branch filters on showInGlobalContext, by the field or its keyword. */
  private static boolean filtersOnPlacement(@Nonnull ConjunctiveCriterion branch) {
    for (Criterion criterion : branch.getAnd()) {
      String field = criterion.getField();
      if ("showInGlobalContext".equals(field) || "showInGlobalContext.keyword".equals(field)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Applies default entity filters (e.g. PUBLISHED-only, showInGlobalContext for documents) to the
   * given filter, respecting search flags and user privileges. Skips filtering only when the caller
   * explicitly requests hidden lifecycle stages.
   *
   * <p>This is the single entry point that all cross-entity search resolvers (search, scroll,
   * aggregate, browse) should use to ensure consistent document visibility filtering.
   *
   * @param baseFilter The existing filter to combine with default filters (can be null)
   * @param entityTypes List of entity type names being searched
   * @param searchFlags The search flags from the request (can be null)
   * @param context The query context for authorization checks
   * @return The combined filter with default entity filters applied
   */
  @Nullable
  public static Filter applyDefaultEntityFilters(
      @Nullable Filter baseFilter,
      @Nonnull List<String> entityTypes,
      @Nullable SearchFlags searchFlags,
      @Nonnull QueryContext context) {
    if (searchFlags != null && Boolean.TRUE.equals(searchFlags.isIncludeHiddenLifecycleStages())) {
      return baseFilter;
    }
    boolean canManageDocs =
        entityTypes.contains(DOCUMENT_ENTITY_NAME)
            && AuthorizationUtils.canManageDocuments(context);
    return addDefaultEntityFilters(baseFilter, entityTypes, true, canManageDocs);
  }

  /**
   * A cross-entity search's filters from one manage-documents check: the request filter with the
   * default entity filters added, as {@link #applyDefaultEntityFilters} adds them, and the anchor
   * filter, the document defaults on their own. Search resolvers record the anchor filter on the
   * search context for a similarity anchor to pass, whatever types the request searches: a request
   * without documents adds no defaults but can still name a document as its anchor. When the
   * request sets {@code includeHiddenLifecycleStages}, the request filter is left as it is and the
   * anchor filter is null. The rule is written for documents, the only entity type that can anchor
   * a similarity search in this build; an anchor of another type would be held to it too, so it
   * needs a per-type branch before another type can anchor.
   */
  @Nonnull
  public static SearchFilters searchFilters(
      @Nullable Filter baseFilter,
      @Nonnull List<String> entityTypes,
      @Nullable SearchFlags searchFlags,
      @Nonnull QueryContext context) {
    if (searchFlags != null && Boolean.TRUE.equals(searchFlags.isIncludeHiddenLifecycleStages())) {
      return new SearchFilters(baseFilter, null);
    }
    final boolean canManageDocuments = AuthorizationUtils.canManageDocuments(context);
    return new SearchFilters(
        addDefaultEntityFilters(baseFilter, entityTypes, true, canManageDocuments),
        addDefaultEntityFilters(null, List.of(DOCUMENT_ENTITY_NAME), true, canManageDocuments));
  }

  /** A search's request filter and the anchor filter it records, from {@link #searchFilters}. */
  public record SearchFilters(@Nullable Filter filter, @Nullable Filter anchorFilter) {}

  /** Field names from caller-owned optional OR branches. */
  @Nonnull
  public static Set<String> callerOptionalFilterFields(@Nullable Filter filter) {
    if (filter == null || filter.getOr() == null || filter.getOr().size() < 2) {
      return Set.of();
    }
    Set<String> fields = new LinkedHashSet<>();
    for (ConjunctiveCriterion branch : filter.getOr()) {
      if (branch.getAnd() != null) {
        for (Criterion criterion : branch.getAnd()) {
          fields.add(criterion.getField());
        }
      }
    }
    return Set.copyOf(fields);
  }

  @Nullable
  private static ConjunctiveCriterion otherEntityBranch(List<String> entityTypes) {
    List<String> others =
        entityTypes.stream().filter(type -> !DOCUMENT_ENTITY_NAME.equals(type)).toList();
    if (others.isEmpty()) {
      return null;
    }

    CriterionArray criteria =
        new CriterionArray(buildCriterion(INDEX_VIRTUAL_FIELD, Condition.EQUAL, others));
    // ES skips its hidden-stage default when any branch filters on lifecycleStage, including
    // the publication clauses below. Keep the same exclusions as a search without documents.
    Set<String> hidden = ESUtils.resolveHiddenStageUrns(others);
    if (!hidden.isEmpty()) {
      criteria.add(buildCriterion("lifecycleStage", Condition.EQUAL, true, hidden));
    }
    return new ConjunctiveCriterion().setAnd(criteria);
  }

  private static Filter buildDefaultFilter(
      boolean applyShowInGlobalContext,
      boolean canManageDocuments,
      @Nullable ConjunctiveCriterion otherEntities) {
    List<ConjunctiveCriterion> orClauses = new ArrayList<>();

    // Clause 1: lifecycleStage = PUBLISHED
    List<Criterion> publishedCriteria = new ArrayList<>();
    publishedCriteria.add(buildEqualCriterion("lifecycleStage", PUBLISHED_LIFECYCLE_STAGE_URN));
    if (applyShowInGlobalContext) {
      publishedCriteria.add(buildNegatedCriterion("showInGlobalContext", "false"));
    }
    orClauses.add(new ConjunctiveCriterion().setAnd(new CriterionArray(publishedCriteria)));

    // Clause 2: lifecycleStage IS_NULL AND state != UNPUBLISHED (legacy fallback).
    // When canManageDocuments is true, skip the state != UNPUBLISHED filter so
    // privileged users can see unpublished documents.
    List<Criterion> legacyCriteria = new ArrayList<>();
    legacyCriteria.add(buildIsNullCriterion("lifecycleStage"));
    if (!canManageDocuments) {
      legacyCriteria.add(buildNegatedCriterion("state", "UNPUBLISHED"));
    }
    if (applyShowInGlobalContext) {
      legacyCriteria.add(buildNegatedCriterion("showInGlobalContext", "false"));
    }
    orClauses.add(new ConjunctiveCriterion().setAnd(new CriterionArray(legacyCriteria)));

    if (otherEntities != null) {
      for (ConjunctiveCriterion clause : orClauses) {
        clause
            .getAnd()
            .add(buildCriterion(INDEX_VIRTUAL_FIELD, Condition.EQUAL, DOCUMENT_ENTITY_NAME));
      }
      orClauses.add(otherEntities);
    }

    return new Filter().setOr(new ConjunctiveCriterionArray(orClauses));
  }

  private static Criterion buildEqualCriterion(String field, String value) {
    Criterion criterion = new Criterion();
    criterion.setField(field);
    criterion.setCondition(Condition.EQUAL);
    criterion.setValues(
        new com.linkedin.data.template.StringArray(Collections.singletonList(value)));
    return criterion;
  }

  /** Builds an IS_NULL criterion — matches documents where the field is absent / not set. */
  private static Criterion buildIsNullCriterion(String field) {
    Criterion criterion = new Criterion();
    criterion.setField(field);
    criterion.setCondition(Condition.IS_NULL);
    return criterion;
  }

  /**
   * Helper to build a negated Criterion (field != value).
   *
   * @param field The field name
   * @param value The value to exclude
   * @return A Criterion with EQUAL condition and negated=true
   */
  private static Criterion buildNegatedCriterion(String field, String value) {
    Criterion criterion = new Criterion();
    criterion.setField(field);
    criterion.setCondition(Condition.EQUAL);
    criterion.setValues(
        new com.linkedin.data.template.StringArray(Collections.singletonList(value)));
    criterion.setNegated(true);
    return criterion;
  }
}
