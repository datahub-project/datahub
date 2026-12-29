package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.search.template.RankingBooleanMatch;
import com.linkedin.search.template.RankingBooleanOperator;
import com.linkedin.search.template.RankingBooleanValue;
import com.linkedin.search.template.RankingKeywordMatch;
import com.linkedin.search.template.RankingKeywordPresence;
import com.linkedin.search.template.RankingSignal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.Operator;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;

/**
 * Filter clauses for the engine-stage ranking signals, one builder per signal kind, plus the
 * entity-type applicability filter that wraps them. A builder returns null when the condition
 * cannot hold for this search (a blank query, a query without the shape the kind reads, or no field
 * to read), so the signal is false for every document it applies to.
 */
final class RankingSignalClauses {
  /** Stored tag URNs of a document. A fixed V3 index field. */
  static final String TAGS_FIELD = "tags_urn";

  /** Name prefixes that mark a backup or generated asset. */
  static final List<String> BACKUP_NAME_PREFIXES = List.of("safe_", "__");

  /** How the all-terms signal splits a query into tokens. */
  private static final Pattern TOKEN_SEPARATORS = Pattern.compile("[\\s_\\-]+");

  private static final Pattern DOT = Pattern.compile("\\.");

  private RankingSignalClauses() {}

  /**
   * The entity-type restriction of a signal: {@code entityTypes} as a {@code terms} filter on
   * {@code _entityType}, {@code excludedEntityTypes} as a {@code must_not}. Null when the signal
   * applies to every type. {@code _entityType} stores the registry entity name, the same names the
   * signal lists.
   */
  @Nullable
  static QueryBuilder applicability(@Nonnull RankingSignal signal) {
    List<String> included = present(signal.getEntityTypes());
    List<String> excluded = present(signal.getExcludedEntityTypes());
    if (included.isEmpty() && excluded.isEmpty()) {
      return null;
    }
    QueryBuilder includedClause =
        included.isEmpty()
            ? null
            : QueryBuilders.termsQuery(MappingConstants.ENTITY_TYPE_FIELD, included);
    if (excluded.isEmpty()) {
      return includedClause;
    }
    BoolQueryBuilder bool =
        QueryBuilders.boolQuery()
            .mustNot(QueryBuilders.termsQuery(MappingConstants.ENTITY_TYPE_FIELD, excluded));
    if (includedClause != null) {
      bool.filter(includedClause);
    }
    return bool;
  }

  /** Documents the signal applies to that meet {@code condition}. */
  @Nonnull
  static QueryBuilder when(@Nullable QueryBuilder applicability, @Nonnull QueryBuilder condition) {
    if (applicability == null) {
      return condition;
    }
    return QueryBuilders.boolQuery().filter(applicability).filter(condition);
  }

  /** Documents the signal applies to that do not meet {@code condition}. */
  @Nonnull
  static QueryBuilder unless(
      @Nullable QueryBuilder applicability, @Nonnull QueryBuilder condition) {
    BoolQueryBuilder bool = QueryBuilders.boolQuery().mustNot(condition);
    if (applicability != null) {
      bool.filter(applicability);
    }
    return bool;
  }

  /**
   * {@code FIELD_BOOLEAN}: {@code TRUE} and {@code FALSE} as a {@code term} on the stored boolean,
   * {@code EXISTS} and {@code NOT_EXISTS} as presence, combined by the operator. Unset {@code
   * booleanMatch} reads as {@code TRUE}.
   */
  @Nullable
  static QueryBuilder fieldBoolean(@Nonnull RankingSignal signal) {
    String field = field(signal);
    if (field == null) {
      return null;
    }
    RankingBooleanMatch match = signal.hasBooleanMatch() ? signal.getBooleanMatch() : null;
    List<RankingBooleanValue> values =
        match != null && match.getValues() != null && !match.getValues().isEmpty()
            ? match.getValues()
            : List.of(RankingBooleanValue.TRUE);
    List<QueryBuilder> clauses = new ArrayList<>(values.size());
    for (RankingBooleanValue value : values) {
      clauses.add(
          switch (value == null ? RankingBooleanValue.TRUE : value) {
            case FALSE -> QueryBuilders.termQuery(field, false);
            case EXISTS -> QueryBuilders.existsQuery(field);
            case NOT_EXISTS -> QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery(field));
            default -> QueryBuilders.termQuery(field, true);
          });
    }
    return combine(clauses, and(match != null ? match.getOperator() : null));
  }

  /**
   * {@code FIELD_KEYWORD}: {@code values} as {@code terms} (any) or one {@code term} each (every),
   * {@code excludedValues} as a {@code must_not terms}, and {@code presence} as {@code exists} or
   * its negation. The value clause and the presence clause combine by the operator.
   */
  @Nullable
  static QueryBuilder fieldKeyword(@Nonnull RankingSignal signal) {
    String field = field(signal);
    RankingKeywordMatch match = signal.hasKeywordMatch() ? signal.getKeywordMatch() : null;
    if (field == null || match == null) {
      return null;
    }
    boolean and = and(match.getOperator());
    List<String> values = present(match.getValues());
    List<String> excluded = present(match.getExcludedValues());
    QueryBuilder valueClause =
        tokenClause(
            values.isEmpty() ? null : tokens(field, values, and),
            excluded.isEmpty() ? null : QueryBuilders.termsQuery(field, excluded));
    QueryBuilder presenceClause = null;
    if (match.getPresence() == RankingKeywordPresence.EXISTS) {
      presenceClause = QueryBuilders.existsQuery(field);
    } else if (match.getPresence() == RankingKeywordPresence.NOT_EXISTS) {
      presenceClause = QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery(field));
    }
    if (valueClause == null) {
      return presenceClause;
    }
    if (presenceClause == null) {
      return valueClause;
    }
    return combine(List.of(valueClause, presenceClause), and);
  }

  /** {@code BACKUP_NAME}: the stored name starts with a backup prefix, in any case. */
  @Nullable
  static QueryBuilder backupName(@Nonnull RankingFields fields) {
    if (StringUtils.isBlank(fields.nameKeyword())) {
      return null;
    }
    List<QueryBuilder> clauses = new ArrayList<>(BACKUP_NAME_PREFIXES.size());
    for (String prefix : BACKUP_NAME_PREFIXES) {
      clauses.add(QueryBuilders.prefixQuery(fields.nameKeyword(), prefix).caseInsensitive(true));
    }
    return combine(clauses, false);
  }

  /**
   * {@code NON_PRODUCTION_NAME}: a name or qualified-name token is a non-production word. Reads the
   * analyzed {@code .text} fields of both labels, so {@code orders_staging} holds {@code staging}.
   * The words are the signal's {@code keywordMatch} {@code values} (any or every, within one
   * field), else {@code defaults}, less its {@code excludedValues} (in no field), so a match that
   * only excludes words narrows the defaults. Words are lowercased, as the field's analyzer stores
   * them.
   */
  @Nullable
  static QueryBuilder nonProductionName(
      @Nonnull RankingSignal signal,
      @Nonnull RankingFields fields,
      @Nonnull List<String> defaults) {
    Set<String> textFields = new LinkedHashSet<>(fields.nameText());
    textFields.addAll(fields.qualifiedNameText());
    textFields.removeIf(StringUtils::isBlank);
    if (textFields.isEmpty()) {
      return null;
    }
    RankingKeywordMatch match = signal.hasKeywordMatch() ? signal.getKeywordMatch() : null;
    List<String> values = match == null ? List.of() : lowercase(present(match.getValues()));
    List<String> excluded =
        match == null ? List.of() : lowercase(present(match.getExcludedValues()));
    if (values.isEmpty()) {
      values = defaults;
    }
    boolean and = match != null && and(match.getOperator());
    List<String> included = values;
    return tokenClause(
        included.isEmpty() ? null : anyField(textFields, field -> tokens(field, included, and)),
        excluded.isEmpty()
            ? null
            : anyField(textFields, field -> QueryBuilders.termsQuery(field, excluded)));
  }

  /**
   * {@code NAME_MATCH}: the stored name equals the query or one of its whole-query synonyms, in any
   * case. The same {@code term} the full-text body renders for an exact name.
   */
  @Nullable
  static QueryBuilder nameMatch(
      @Nonnull String query, @Nonnull List<String> synonyms, @Nonnull RankingFields fields) {
    if (!nameQuery(query) || StringUtils.isBlank(fields.nameKeyword())) {
      return null;
    }
    Set<String> seen = new LinkedHashSet<>();
    List<QueryBuilder> clauses = new ArrayList<>(1 + synonyms.size());
    for (String value : concat(query, synonyms)) {
      if (StringUtils.isNotBlank(value) && seen.add(value.toLowerCase(Locale.ROOT))) {
        clauses.add(QueryBuilders.termQuery(fields.nameKeyword(), value).caseInsensitive(true));
      }
    }
    return combine(clauses, false);
  }

  /**
   * {@code ALL_TERMS_MATCH}: every query token is in one analyzed name field. Only for a query of
   * two or more tokens, split on whitespace, underscores and hyphens.
   */
  @Nullable
  static QueryBuilder allTermsMatch(@Nonnull String query, @Nonnull RankingFields fields) {
    if (!nameQuery(query)) {
      return null;
    }
    List<String> tokens =
        Arrays.stream(TOKEN_SEPARATORS.split(query.trim())).filter(t -> !t.isEmpty()).toList();
    List<String> textFields = notBlank(fields.nameText());
    if (tokens.size() < 2 || textFields.isEmpty()) {
      return null;
    }
    String text = String.join(" ", tokens);
    return anyField(
        textFields, field -> QueryBuilders.matchQuery(field, text).operator(Operator.AND));
  }

  /**
   * {@code QUALIFIED_NAME_MATCH}: only for a query with a dot. The qualified name or id equals the
   * query in any case, or an analyzed qualified-name field holds the query's segments as a phrase,
   * in order. For three or more segments the phrase without the first segment also counts, so a
   * path that differs only in its first qualifier matches.
   */
  @Nullable
  static QueryBuilder qualifiedNameMatch(@Nonnull String query, @Nonnull RankingFields fields) {
    if (!nameQuery(query) || query.indexOf('.') < 0) {
      return null;
    }
    String trimmed = query.trim();
    List<QueryBuilder> clauses = new ArrayList<>();
    Set<String> keywords = new LinkedHashSet<>();
    keywords.add(fields.qualifiedNameKeyword());
    keywords.add(fields.idKeyword());
    for (String keyword : keywords) {
      if (StringUtils.isNotBlank(keyword)) {
        clauses.add(QueryBuilders.termQuery(keyword, trimmed).caseInsensitive(true));
      }
    }
    List<String> segments =
        Arrays.stream(DOT.split(trimmed)).map(String::trim).filter(s -> !s.isEmpty()).toList();
    if (segments.size() >= 2) {
      List<String> phrases = new ArrayList<>(2);
      phrases.add(String.join(" ", segments));
      if (segments.size() >= 3) {
        phrases.add(String.join(" ", segments.subList(1, segments.size())));
      }
      for (String field : notBlank(fields.qualifiedNameText())) {
        for (String phrase : phrases) {
          clauses.add(QueryBuilders.matchPhraseQuery(field, phrase));
        }
      }
    }
    return combine(clauses, false);
  }

  /** {@code TAG_WEIGHTS}: the document has this tag. */
  @Nonnull
  static QueryBuilder tag(@Nonnull String tagUrn) {
    return QueryBuilders.termQuery(TAGS_FIELD, tagUrn);
  }

  /** A query the name signals can read: not blank and not the match-all {@code *}. */
  private static boolean nameQuery(@Nonnull String query) {
    String trimmed = query.trim();
    return !trimmed.isEmpty() && !"*".equals(trimmed);
  }

  /** Values as one {@code terms} (any), or one {@code term} each (every). */
  @Nonnull
  private static QueryBuilder tokens(
      @Nonnull String field, @Nonnull List<String> values, boolean and) {
    if (!and || values.size() == 1) {
      return values.size() == 1
          ? QueryBuilders.termQuery(field, values.get(0))
          : QueryBuilders.termsQuery(field, values);
    }
    BoolQueryBuilder bool = QueryBuilders.boolQuery();
    values.forEach(value -> bool.filter(QueryBuilders.termQuery(field, value)));
    return bool;
  }

  /** An included-token clause less an excluded-token clause; either may be absent. */
  @Nullable
  private static QueryBuilder tokenClause(
      @Nullable QueryBuilder included, @Nullable QueryBuilder excluded) {
    if (excluded == null) {
      return included;
    }
    BoolQueryBuilder bool = QueryBuilders.boolQuery().mustNot(excluded);
    if (included != null) {
      bool.filter(included);
    }
    return bool;
  }

  @Nonnull
  private static QueryBuilder anyField(
      @Nonnull Collection<String> fields, @Nonnull Function<String, QueryBuilder> clause) {
    return combine(fields.stream().map(clause).toList(), false);
  }

  /** One clause as itself; several as every ({@code filter}) or any ({@code should}). */
  @Nullable
  private static QueryBuilder combine(@Nonnull List<QueryBuilder> clauses, boolean and) {
    if (clauses.isEmpty()) {
      return null;
    }
    if (clauses.size() == 1) {
      return clauses.get(0);
    }
    BoolQueryBuilder bool = QueryBuilders.boolQuery();
    if (and) {
      clauses.forEach(bool::filter);
    } else {
      clauses.forEach(bool::should);
      bool.minimumShouldMatch(1);
    }
    return bool;
  }

  private static boolean and(@Nullable RankingBooleanOperator operator) {
    return operator == RankingBooleanOperator.AND;
  }

  @Nullable
  private static String field(@Nonnull RankingSignal signal) {
    return signal.hasField() && StringUtils.isNotBlank(signal.getField())
        ? signal.getField()
        : null;
  }

  @Nonnull
  private static List<String> present(@Nullable List<String> values) {
    return values == null ? List.of() : notBlank(values);
  }

  @Nonnull
  private static List<String> notBlank(@Nonnull List<String> values) {
    return values.stream().filter(StringUtils::isNotBlank).distinct().toList();
  }

  @Nonnull
  private static List<String> lowercase(@Nonnull List<String> values) {
    return values.stream().map(value -> value.toLowerCase(Locale.ROOT)).distinct().toList();
  }

  @Nonnull
  private static List<String> concat(@Nonnull String first, @Nonnull List<String> rest) {
    List<String> all = new ArrayList<>(1 + rest.size());
    all.add(first.trim());
    all.addAll(rest);
    return all;
  }

  /** Text of each whole-query synonym element in the render context. */
  @Nonnull
  static List<String> synonymTexts(@Nullable Object elements, @Nonnull String textKey) {
    if (!(elements instanceof Collection<?> collection)) {
      return List.of();
    }
    List<String> texts = new ArrayList<>(collection.size());
    for (Object element : collection) {
      Object text = element instanceof Map<?, ?> map ? map.get(textKey) : element;
      if (text == null && element != null) {
        text = element.toString();
      }
      if (text != null && StringUtils.isNotBlank(text.toString())) {
        texts.add(text.toString().trim());
      }
    }
    return texts;
  }
}
