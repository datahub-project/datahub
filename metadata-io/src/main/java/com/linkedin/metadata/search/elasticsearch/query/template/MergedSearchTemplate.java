package com.linkedin.metadata.search.elasticsearch.query.template;

import com.linkedin.search.template.EntityTypeBoostArray;
import com.linkedin.search.template.FieldFactorArray;
import com.linkedin.search.template.FieldValueScoreArray;
import com.linkedin.search.template.HighlightFieldOverrides;
import com.linkedin.search.template.SearchFieldOverrides;
import com.linkedin.search.template.SearchTemplateBoostArray;
import com.linkedin.search.template.SearchTemplateBoostMode;
import com.linkedin.search.template.SearchTemplateLadder;
import com.linkedin.search.template.SearchTemplateNormalization;
import com.linkedin.search.template.SearchTemplateProfiles;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRetrieval;
import com.linkedin.search.template.SearchTemplateScope;
import com.linkedin.search.template.SearchTemplateScoreMode;
import com.linkedin.search.template.SearchTemplateSearchType;
import com.linkedin.search.template.StructuredPropertyQuery;
import com.linkedin.search.template.TermWeightArray;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;

/** Parent chain merged into one template. A null section is absent. */
@Value
@Builder
public class MergedSearchTemplate {
  @Nonnull String urn;
  @Nonnull String dialect;

  /** Resolved template and Mustache-context contract. Unset ancestors resolve to version 1. */
  @Builder.Default int apiVersion = SearchTemplateCapabilities.API_VERSION;

  /**
   * Capabilities required by the resolved body. Empty when the template declares none. A child list
   * replaces the parent list.
   */
  @Builder.Default @Nonnull List<String> capabilities = List.of();

  @Nullable String query;

  /** Hole name to the JSON spliced into that hole. Empty when the template fills none. */
  @Nonnull Map<String, String> queryFragments;

  @Nullable String clauses;
  @Nullable String functionScore;

  /** Function combination. Null leaves the mode in {@code functionScore}. */
  @Nullable SearchTemplateScoreMode scoreMode;

  /** Query combination. Null leaves the mode in {@code functionScore}. */
  @Nullable SearchTemplateBoostMode boostMode;

  /** Resolved search type. Null means the template request uses query-then-fetch. */
  @Nullable SearchTemplateSearchType searchType;

  /** Field factors appended inside the function score. Null when the template sets none. */
  @Nullable FieldFactorArray fieldFactors;

  /** Term weights appended after field factors. Null when the template sets none. */
  @Nullable TermWeightArray termWeights;

  @Nullable String rescore;
  @Nullable String knn;

  /** True when {@code knn} comes from an ancestor rather than the template itself. */
  boolean knnInherited;

  @Nullable SearchTemplateRanking ranking;
  @Nullable com.linkedin.search.template.SearchTemplateComponent component;
  @Nullable SearchTemplateRetrieval retrieval;

  /**
   * Embedding profile selection merged root-first. Null resolves each entity to its registry
   * default.
   */
  @Nullable SearchTemplateProfiles profiles;

  /**
   * True when a template in the chain set {@code profiles}, a {@code useDefault} reset included. A
   * reset merges to a null selection, and it still supersedes the deprecated model and field names.
   */
  @Builder.Default boolean profilesSet = false;

  /** Static entity scope. Null means the whole request. */
  @Nullable SearchTemplateScope scope;

  @Nullable SearchTemplateLadder ladder;
  @Nullable String aggregations;
  @Nullable String sort;
  @Nullable SearchFieldOverrides fields;
  @Nullable StructuredPropertyQuery structuredPropertyQuery;

  /** Numeric field multipliers. Null when the template sets none. */
  @Nullable FieldValueScoreArray fieldValueScores;

  /** Entity-type multipliers. Null when the template sets none. */
  @Nullable EntityTypeBoostArray entityTypeBoosts;

  /** Wildcard, synonym, fuzzy, and broad-query limits. Null uses the historical defaults. */
  @Nullable SearchTemplateNormalization normalization;

  @Nullable SearchTemplateBoostArray boosts;
  @Nullable HighlightFieldOverrides highlightFields;
  @Builder.Default boolean matchedFields = true;
  @Nonnull Map<String, String> parameters;

  /**
   * Named word lists merged root-first by name, in the order they were first set. Ranking list
   * references are already resolved into {@link #ranking}. Empty when the template sets none.
   */
  @Builder.Default @Nonnull Map<String, List<String>> lists = Map.of();

  /** {@link #lists}, each encoded once as a JSON array, for {@code listsJson}. */
  @Builder.Default @Nonnull Map<String, String> listsJson = Map.of();

  /** Synonym lines of the lists {@code normalization.synonymLists} names, parsed once. */
  @Builder.Default @Nonnull
  SearchTemplateSynonyms.Groups synonymGroups = SearchTemplateSynonyms.Groups.NONE;

  /**
   * Latest {@code systemMetadata.aspectModified} time on this template and its parents. Zero when
   * none of those rows recorded a write time.
   */
  long lastModified;

  /** Compiled route patterns, in order. Empty when this template is pinned. */
  @Builder.Default @Nonnull List<SearchTemplateRoutes.Compiled> routes = List.of();

  /** Template used when no pattern matches. Null stays on this template. */
  @Nullable String defaultRoute;

  /** URNs from the requested template through its parents, used to drop the cache on a write. */
  @Nonnull List<String> chain;

  /**
   * The requested template came from the shipped file, or this process always reads that file.
   * Stored lookups such as structured properties are empty in that case.
   */
  @Builder.Default boolean classpathBridge = false;
}
