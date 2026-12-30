package com.linkedin.metadata.search.elasticsearch.query.template;

import com.linkedin.metadata.search.elasticsearch.query.request.v3.MatchedFields;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.V3SearchQueryBuilder;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.understanding.QueryIntent;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.understanding.QueryUnderstanding;
import com.linkedin.metadata.search.utils.ESUtils;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** Per-query values the template body branches on. The body does not compute them. */
public final class SearchTemplateQueryShape {
  private static final Pattern STORAGE =
      Pattern.compile("^(s3|gs|hdfs):\\\\?/\\\\?/", Pattern.CASE_INSENSITIVE);
  private static final Pattern DATAHUB_URN =
      Pattern.compile("^urn:li:[a-z][a-z0-9]*[:()].*", Pattern.CASE_INSENSITIVE);
  private static final Pattern LONG_DIGITS = Pattern.compile("\\d{6,}");
  private static final Pattern DELIMITER = Pattern.compile("[_\\-./:]+");
  private static final Pattern NAME_SEPARATORS = Pattern.compile("[\\s_\\-./]+");

  /** What a name may put between two words, in the order {@link #separatorForms} lists them. */
  static final List<String> SEPARATORS = List.of(" ", "_", "-", ".", "/");

  /** The most {@link #queryWords}, so a pasted sentence adds a bounded number of clauses. */
  static final int MAX_QUERY_WORDS = 10;

  /**
   * The default of {@code elasticsearch.entityIndex.v3.minTokenLength}. On an instance that sets a
   * higher one, {@link #queryWords} can hold a word the index drops, so a clause that requires
   * every word sets {@code zero_terms_query} to {@code all}.
   */
  private static final int MIN_INDEXED_WORD_LENGTH = 2;

  private static final List<String> SPACELESS_DOTTED_KEYS =
      List.of(
          SearchTemplateContextVariables.SPACELESS_DOTTED,
          SearchTemplateContextVariables.TERMINAL_SEGMENT,
          SearchTemplateContextVariables.DOTTED_PATH,
          SearchTemplateContextVariables.DOTTED_PATH_PREFIX,
          SearchTemplateContextVariables.DOTTED_PATH_SUFFIX,
          SearchTemplateContextVariables.DOTTED_PATH_CONTAINS,
          SearchTemplateContextVariables.QUALIFIER_PATH,
          SearchTemplateContextVariables.QUALIFIER_PATH_PREFIX,
          SearchTemplateContextVariables.QUALIFIER_PATH_SUFFIX,
          SearchTemplateContextVariables.QUALIFIER_PATH_CONTAINS);

  public final String raw;
  public final String escaped;

  /** Escaped text before letter/digit splitting. */
  public final String unsplit;

  /** Escaped text with a space at each letter/digit boundary. */
  public final String normalized;

  public final String fuzzyQuery;
  public final String lightQueryText;
  public final String shortened;
  public final String lastSegment;
  public final boolean multiWord;
  public final boolean longQuery;
  public final boolean dotted;
  public final boolean fullyQualifiedName;
  public final boolean deepPath;
  public final boolean longExactName;
  public final boolean operatorEscaped;
  public final boolean alphanumericSplit;
  public final boolean nameOnly;
  public final String wildcardTerm;
  public final String wholeIdentifier;
  public final String letterDigitQuery;
  public final String fqnQuery;
  public final List<String> synonyms;

  /** Synonyms of the whole query only, without each word's. */
  public final List<String> exactSynonyms;

  /**
   * A dotted query with no whitespace, at least two non-empty segments, and not a URN or storage
   * path. Cranfield sentences that end in a period are not this shape.
   */
  public final boolean spacelessDotted;

  /** Last non-empty dot segment. Set only when {@link #spacelessDotted} is true. */
  public final String terminalSegment;

  /** Dot segments before {@link #terminalSegment}. Empty when {@link #spacelessDotted} is false. */
  public final List<String> qualifierSegments;

  /**
   * The query's words, lowercase and in typed order, joined by each of {@link #SEPARATORS}. Empty
   * for a query of fewer than two words.
   */
  public final List<Map<String, String>> separatorForms;

  /**
   * The query's distinct words in typed order, at most {@link #MAX_QUERY_WORDS}: those a Search V3
   * {@code .text} subfield indexes, or every typed word when it indexes none. Empty for a blank
   * query only.
   */
  public final List<Map<String, String>> queryWords;

  /**
   * The typed text as a dotted path: the segments of a dotted one, or the words of any other query,
   * joined by dots, with case and accents folded as in a {@code .lowercase} subfield. Null for
   * fewer than two of them and for more than {@link #MAX_QUERY_WORDS}.
   */
  public final String typedPath;

  private SearchTemplateQueryShape(
      String raw,
      String escaped,
      String unsplit,
      String normalized,
      String fuzzyQuery,
      String lightQueryText,
      String shortened,
      String lastSegment,
      boolean multiWord,
      boolean longQuery,
      boolean dotted,
      boolean fullyQualifiedName,
      boolean deepPath,
      boolean longExactName,
      boolean operatorEscaped,
      boolean alphanumericSplit,
      boolean nameOnly,
      String wildcardTerm,
      String wholeIdentifier,
      String letterDigitQuery,
      String fqnQuery,
      List<String> synonyms,
      List<String> exactSynonyms,
      boolean spacelessDotted,
      String terminalSegment,
      List<String> qualifierSegments,
      List<Map<String, String>> separatorForms,
      List<Map<String, String>> queryWords,
      String typedPath) {
    this.raw = raw;
    this.escaped = escaped;
    this.unsplit = unsplit;
    this.normalized = normalized;
    this.fuzzyQuery = fuzzyQuery;
    this.lightQueryText = lightQueryText;
    this.shortened = shortened;
    this.lastSegment = lastSegment;
    this.multiWord = multiWord;
    this.longQuery = longQuery;
    this.dotted = dotted;
    this.fullyQualifiedName = fullyQualifiedName;
    this.deepPath = deepPath;
    this.longExactName = longExactName;
    this.operatorEscaped = operatorEscaped;
    this.alphanumericSplit = alphanumericSplit;
    this.nameOnly = nameOnly;
    this.wildcardTerm = wildcardTerm;
    this.wholeIdentifier = wholeIdentifier;
    this.letterDigitQuery = letterDigitQuery;
    this.fqnQuery = fqnQuery;
    this.synonyms = synonyms;
    this.exactSynonyms = exactSynonyms;
    this.spacelessDotted = spacelessDotted;
    this.terminalSegment = terminalSegment;
    this.qualifierSegments = qualifierSegments;
    this.separatorForms = separatorForms;
    this.queryWords = queryWords;
    this.typedPath = typedPath;
  }

  @Nonnull
  public static SearchTemplateQueryShape of(@Nullable String query) {
    return of(query, 5, SearchTemplateSynonyms.Groups.NONE);
  }

  /** {@code synonyms} reads the template's synonym lines besides the synonym files. */
  @Nonnull
  public static SearchTemplateQueryShape of(
      @Nullable String query,
      int wildcardMinimumLength,
      @Nonnull SearchTemplateSynonyms.Groups synonymGroups) {
    String raw = query == null ? "" : query.trim();
    String plain = escapeOperators(raw);
    String unsplit = plain.replaceAll("\\s+", " ").trim();
    String normalized =
        V3SearchQueryBuilder.splitAlphanumericTokens(plain).replaceAll("\\s+", " ").trim();
    String[] tokens = normalized.isEmpty() ? new String[0] : normalized.split(" ");
    String fuzzy = normalized.isEmpty() ? "" : V3SearchQueryBuilder.makeFuzzyQuery(normalized);
    boolean letterDigit = !normalized.equals(unsplit);
    int dots = 0;
    for (int i = 0; i < raw.length(); i++) {
      if (raw.charAt(i) == '.') {
        dots++;
      }
    }
    String[] words = raw.isEmpty() ? new String[0] : raw.split("\\s+");
    String wildcard = null;
    if (words.length == 1
        && words[0].length() >= Math.max(wildcardMinimumLength, 1)
        && !raw.startsWith("\"")) {
      wildcard = escapeWildcard(words[0].toLowerCase(Locale.ROOT));
    }
    String fqnQuery =
        dots >= 2 ? raw.trim().replace('.', ' ').replaceAll("\\s+", " ").trim() : null;
    boolean delimitedIdentifier =
        !raw.contains(" ")
            && (raw.indexOf('_') >= 0 || raw.indexOf('-') >= 0 || raw.indexOf('/') >= 0);
    List<String> dottedSegments = dotSegments(raw);
    boolean spacelessDotted = !dottedSegments.isEmpty();
    // More words than the limit are a sentence and not a path. The templates read a path in several
    // fields, so one with more parts could pass the engine's clause limit
    List<String> pathParts = spacelessDotted ? dottedSegments : Arrays.asList(words);
    String typedPath =
        pathParts.size() >= 2 && pathParts.size() <= MAX_QUERY_WORDS
            ? ESUtils.keywordNormalize(String.join(".", pathParts))
            : null;
    return new SearchTemplateQueryShape(
        raw,
        plain,
        unsplit,
        normalized,
        fuzzy,
        cutAtWord(normalized, 80),
        cutAtWord(unsplit, 80),
        lastSegment(raw),
        tokens.length >= 2,
        tokens.length >= 4,
        raw.indexOf('.') >= 0,
        dots >= 2,
        dots >= 3,
        !raw.contains(" ") && delimiterParts(raw) >= 5,
        !plain.equals(raw),
        letterDigit,
        words.length <= 1,
        wildcard,
        letterDigit || delimitedIdentifier ? raw.trim() : null,
        letterDigit ? normalized : null,
        fqnQuery,
        SearchTemplateSynonyms.expansions(raw, synonymGroups),
        SearchTemplateSynonyms.wholeQuery(raw, synonymGroups),
        spacelessDotted,
        spacelessDotted ? dottedSegments.get(dottedSegments.size() - 1) : null,
        spacelessDotted
            ? List.copyOf(dottedSegments.subList(0, dottedSegments.size() - 1))
            : List.of(),
        separatorForms(raw),
        queryWords(raw),
        typedPath);
  }

  @Nonnull
  private static List<Map<String, String>> separatorForms(@Nonnull String raw) {
    List<String> words = nameWords(raw);
    return words.size() < 2
        ? List.of()
        : SEPARATORS.stream()
            .map(
                separator ->
                    Map.of(SearchTemplateContextVariables.FORM, String.join(separator, words)))
            .toList();
  }

  @Nonnull
  private static List<Map<String, String>> queryWords(@Nonnull String raw) {
    Set<String> words = new LinkedHashSet<>();
    for (String word : SearchTemplateSynonyms.words(raw)) {
      List<String> forms = MatchedFields.keptForms(word, MIN_INDEXED_WORD_LENGTH);
      // The parts of an identifier follow the whole one and stand for it, so customer_orders also
      // matches customer_orders_daily
      words.addAll(forms.size() > 1 ? forms.subList(1, forms.size()) : forms);
    }
    if (words.isEmpty()) {
      words.addAll(nameWords(raw));
    }
    if (words.isEmpty() && !raw.isEmpty()) {
      // Only separators, such as "--": no term starts with them, so a clause on them matches
      // nothing, while no clause at all would match everything
      words.add(raw);
    }
    return words.stream()
        .limit(MAX_QUERY_WORDS)
        .map(word -> Map.of(SearchTemplateContextVariables.WORD, word))
        .toList();
  }

  /** The words of a name as a reader sees them: the lowercase runs between separators. */
  @Nonnull
  private static List<String> nameWords(@Nonnull String raw) {
    return NAME_SEPARATORS
        .splitAsStream(raw.toLowerCase(Locale.ROOT))
        .filter(word -> !word.isEmpty())
        .toList();
  }

  /**
   * Sets the flags and values a template body branches on in a render context, as a search sets
   * them for this query, and clears the ones this query does not have, so a context filled for
   * another query reads as this one. The synonym lists are cut to {@code synonymCap}. When {@code
   * read} is set, a render adds each synonym it reads from them to it.
   */
  public void putContext(
      @Nonnull Map<String, Object> context, int synonymCap, @Nullable Set<String> read) {
    List<String> cappedSynonyms = capped(synonyms, synonymCap);
    set(
        context,
        SearchTemplateContextVariables.SYNONYM_QUERIES,
        cappedSynonyms.isEmpty()
            ? null
            : SearchTemplateMustache.synonymTexts(cappedSynonyms, read));
    set(
        context,
        SearchTemplateContextVariables.SYNONYMS,
        cappedSynonyms.isEmpty()
            ? null
            : SearchTemplateMustache.synonymElements(cappedSynonyms, read));
    List<String> cappedExactSynonyms = capped(exactSynonyms, synonymCap);
    set(
        context,
        SearchTemplateContextVariables.EXACT_SYNONYMS,
        cappedExactSynonyms.isEmpty()
            ? null
            : SearchTemplateMustache.synonymElements(cappedExactSynonyms, read));
    set(context, SearchTemplateContextVariables.WILDCARD_TERM, wildcardTerm);
    flag(context, SearchTemplateContextVariables.NAME_ONLY, nameOnly);
    // A search gives a one-word query no light fields, so a context filled for a longer query does
    // not keep them
    if (nameOnly) {
      context.remove(SearchTemplateContextVariables.HAS_LIGHT_FIELDS);
      context.put(SearchTemplateContextVariables.LIGHT_FIELDS_JSON, "[]");
    }
    flag(context, SearchTemplateContextVariables.MULTI_WORD, multiWord);
    flag(context, SearchTemplateContextVariables.LONG_QUERY, longQuery);
    flag(context, SearchTemplateContextVariables.LONG_PHRASE, longQuery);
    flag(context, SearchTemplateContextVariables.DOTTED_QUERY, dotted);
    flag(context, SearchTemplateContextVariables.DOTTED, dotted);
    flag(context, SearchTemplateContextVariables.FULLY_QUALIFIED_NAME, fullyQualifiedName);
    flag(context, SearchTemplateContextVariables.DEEP_PATH, deepPath);
    flag(context, SearchTemplateContextVariables.LONG_EXACT_NAME, longExactName);
    flag(context, SearchTemplateContextVariables.OPERATOR_ESCAPED, operatorEscaped);
    flag(context, SearchTemplateContextVariables.SPACELESS_IDENTIFIER, stopOnEmptyLight(raw));
    set(context, SearchTemplateContextVariables.WHOLE_IDENTIFIER, wholeIdentifier);
    flag(context, SearchTemplateContextVariables.LETTER_DIGIT_PARTS, letterDigitQuery != null);
    set(context, SearchTemplateContextVariables.LETTER_DIGIT_QUERY, letterDigitQuery);
    flag(context, SearchTemplateContextVariables.FQN_PARTS, fqnQuery != null);
    set(context, SearchTemplateContextVariables.FQN_QUERY, fqnQuery);
    putSpacelessDotted(context);
    set(
        context,
        SearchTemplateContextVariables.SEPARATOR_FORMS,
        separatorForms.isEmpty() ? null : separatorForms);
    set(
        context,
        SearchTemplateContextVariables.QUERY_WORDS,
        queryWords.isEmpty() ? null : queryWords);
    set(context, SearchTemplateContextVariables.TYPED_PATH, typedPath);
  }

  /** The {@code flags} section of a render context. */
  @Nonnull
  public Map<String, Object> flags() {
    Map<String, Object> flags = new LinkedHashMap<>();
    flags.put(SearchTemplateContextVariables.ALPHANUMERIC_SPLIT, alphanumericSplit);
    flags.put(SearchTemplateContextVariables.EXACT_NAME_LETTER_DIGIT, exactNameLetterDigit());
    return flags;
  }

  @Nonnull
  public static List<String> capped(@Nonnull List<String> synonyms, int synonymCap) {
    if (synonymCap >= synonyms.size()) {
      return synonyms;
    }
    return synonymCap <= 0 ? List.of() : synonyms.subList(0, synonymCap);
  }

  /**
   * Completeness tiers for a spaceless dotted query. The full path and the qualifier prefix are
   * each one bounded keyword match, so a deeper name does not add clauses. Patterns treat {@code
   * *}, {@code ?}, and {@code \} as literals. The name whole-identifier clause uses the full-path
   * patterns as a filter: a shorter name that merely contains the same tokens would otherwise
   * outrank the bounded path. Patterns keep the written case. A keyword-root wildcard cannot set
   * {@code case_insensitive}: OpenSearch 3 fails that shard. {@link SearchTemplateJson#parseQuery}
   * drops the flag and adds the lowercase pattern.
   */
  private void putSpacelessDotted(@Nonnull Map<String, Object> context) {
    if (!spacelessDotted) {
      SPACELESS_DOTTED_KEYS.forEach(context::remove);
      return;
    }
    List<String> qualifiers = new ArrayList<>(qualifierSegments);
    List<String> segments = new ArrayList<>(qualifiers);
    segments.add(terminalSegment);
    context.put(SearchTemplateContextVariables.SPACELESS_DOTTED, Boolean.TRUE);
    context.put(SearchTemplateContextVariables.TERMINAL_SEGMENT, terminalSegment);
    putBoundedPath(
        context,
        String.join(".", segments),
        SearchTemplateContextVariables.DOTTED_PATH,
        SearchTemplateContextVariables.DOTTED_PATH_PREFIX,
        SearchTemplateContextVariables.DOTTED_PATH_SUFFIX,
        SearchTemplateContextVariables.DOTTED_PATH_CONTAINS);
    // One joined prefix, not one clause set per segment. The query size stays fixed as the path
    // gets deeper, and a single shared segment is not enough context.
    putBoundedPath(
        context,
        String.join(".", qualifiers),
        SearchTemplateContextVariables.QUALIFIER_PATH,
        SearchTemplateContextVariables.QUALIFIER_PATH_PREFIX,
        SearchTemplateContextVariables.QUALIFIER_PATH_SUFFIX,
        SearchTemplateContextVariables.QUALIFIER_PATH_CONTAINS);
  }

  private static void putBoundedPath(
      @Nonnull Map<String, Object> context,
      @Nonnull String path,
      @Nonnull String exact,
      @Nonnull String prefix,
      @Nonnull String suffix,
      @Nonnull String contains) {
    String literal = wildcardLiteral(path);
    context.put(exact, path);
    context.put(prefix, literal + ".*");
    context.put(suffix, "*." + literal);
    context.put(contains, "*." + literal + ".*");
  }

  private static void flag(
      @Nonnull Map<String, Object> context, @Nonnull String key, boolean value) {
    set(context, key, value ? Boolean.TRUE : null);
  }

  private static void set(
      @Nonnull Map<String, Object> context, @Nonnull String key, @Nullable Object value) {
    if (value == null) {
      context.remove(key);
    } else {
      context.put(key, value);
    }
  }

  /**
   * Non-empty dot segments of a spaceless, non-identity query. Empty unless there are at least two,
   * so {@code orders.} and a sentence ending in {@code .} do not qualify.
   */
  @Nonnull
  private static List<String> dotSegments(@Nonnull String raw) {
    if (raw.isEmpty()
        || isIdentity(raw)
        || raw.chars().anyMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c))) {
      return List.of();
    }
    List<String> segments = new ArrayList<>();
    for (String part : raw.split("\\.", -1)) {
      if (!part.isEmpty()) {
        segments.add(part);
      }
    }
    return segments.size() >= 2 ? List.copyOf(segments) : List.of();
  }

  /** Escapes wildcard metacharacters so a segment is matched literally inside a wildcard query. */
  @Nonnull
  public static String wildcardLiteral(@Nonnull String value) {
    StringBuilder out = new StringBuilder(value.length());
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c == '\\' || c == '*' || c == '?') {
        out.append('\\');
      }
      out.append(c);
    }
    return out.toString();
  }

  private static int delimiterParts(@Nonnull String text) {
    int parts = 1;
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c == '.' || c == '_' || c == '-' || c == '/') {
        parts++;
      }
    }
    return parts;
  }

  /**
   * A DataHub URN ({@code urn:li:} plus an entity type) or a storage path. {@code urn:} alone is
   * not an identity lookup.
   */
  public static boolean isIdentity(@Nullable String query) {
    if (query == null) {
      return false;
    }
    String text = query.trim();
    return DATAHUB_URN.matcher(text).matches() || STORAGE.matcher(text).find();
  }

  /**
   * A single exact-name token that splits at a letter/digit boundary, such as {@code orders2017}. A
   * multi-word query that contains such a token is not this shape.
   */
  public boolean exactNameLetterDigit() {
    return alphanumericSplit && QueryUnderstanding.understand(raw) == QueryIntent.EXACT_NAME;
  }

  /** A spaceless id or a long delimited name stops the light cascade on an empty total. */
  public static boolean stopOnEmptyLight(@Nullable String query) {
    if (query == null) {
      return false;
    }
    String trimmed = query.trim();
    if (trimmed.chars().anyMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c))) {
      return false;
    }
    if (LONG_DIGITS.matcher(trimmed).find()) {
      return true;
    }
    return Arrays.stream(DELIMITER.split(trimmed)).filter(part -> !part.isEmpty()).count() >= 4;
  }

  @Nonnull
  private static String escapeWildcard(@Nonnull String value) {
    StringBuilder out = new StringBuilder(value.length());
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c == '\\' || c == '*' || c == '?') {
        out.append('\\');
      }
      out.append(c);
    }
    return out.toString();
  }

  /**
   * Backslash first, then the operator. A copied {@code \} would consume the escape added to the
   * next character, so {@code foo\*} would reach simple_query_string as a literal backslash and a
   * live {@code *}.
   */
  @Nonnull
  private static String escapeOperators(@Nonnull String value) {
    StringBuilder out = new StringBuilder(value.length());
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c == '\\' || c == '+' || c == '|' || c == '-' || c == '*' || c == '(' || c == ')'
          || c == '~' || c == '"') {
        out.append('\\');
      }
      out.append(c);
    }
    return out.toString();
  }

  @Nonnull
  private static String cutAtWord(@Nonnull String value, int limit) {
    if (value.length() <= limit) {
      return value;
    }
    int cut = value.lastIndexOf(' ', limit);
    if (cut <= 0) {
      return value.substring(0, limit);
    }
    return value.substring(0, cut);
  }

  @Nonnull
  private static String lastSegment(@Nonnull String value) {
    if (!value.regionMatches(true, 0, "urn:", 0, 4)) {
      int slash = value.lastIndexOf('/');
      if (slash >= 0 && slash < value.length() - 1) {
        return value.substring(slash + 1);
      }
    }
    int open = value.lastIndexOf('(');
    int close = value.lastIndexOf(')');
    if (open >= 0 && close > open) {
      String[] parts = value.substring(open + 1, close).split(",");
      if (parts.length >= 2) {
        return parts[1].trim();
      }
    }
    int colon = value.lastIndexOf(':');
    if (colon < 0 || colon == value.length() - 1) {
      return value;
    }
    return value.substring(colon + 1);
  }
}
