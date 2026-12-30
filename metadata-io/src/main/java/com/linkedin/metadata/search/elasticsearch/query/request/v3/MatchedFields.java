package com.linkedin.metadata.search.elasticsearch.query.request.v3;

import static com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2LegacySettingsBuilder.DATAHUB_STOP_WORDS_LIST;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.metadata.search.MatchedField;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFields;
import com.linkedin.metadata.search.elasticsearch.query.request.CustomizedQueryHandler;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchHitMatches;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateSynonyms;
import com.linkedin.metadata.search.utils.ESUtils;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.tartarus.snowball.ext.EnglishStemmer;

/**
 * The fields a Search V3 hit matched on ("Matched on" in the UI), found after the query from the
 * document's own root values. The engine cannot highlight the shared {@code _search} fields the
 * query reads: {@code copy_to} fills them, so they are not in {@code _source}, and storing them
 * would cost every write. A field matches when one of its words stems to the same word as a word of
 * the query, as the shared fields' {@code stemmed} subfields do, or starts with the last word of
 * the query, as their phrase prefix does; an identifier such as {@code customer_id} also matches by
 * its parts, and a stored word such as {@code stgOrders} by the words inside it at a change from
 * lower to upper case, as the index analyzers keep them, though a field reports such a part, or a
 * prefix of the glued word, only when none of its values holds a typed word as a word. When no word
 * of the query is long enough for the analyzers, a value instead matches when, folded, it equals
 * the query, as the keyword clauses compare them, in a field one of those clauses searched. A
 * one-word synonym of a word or phrase of the query, from an equivalence line or an explicit rule
 * of the synonym files, matches a word with the same stem, but a field reports it only when no
 * typed word matched that field. One word of a multi-word term on an explicit rule is not a synonym
 * of the rule's inputs. As in the analyzers' synonym graph, the longest phrase at each word wins,
 * such as {@code data platform}, and its words get no synonyms of their own, unless the query also
 * searched them, as a template body that loops {@code synonyms} does. A multi-word synonym of the
 * graph matches, at the synonym level, a value that holds its words at the positions the phrase
 * gives them, as the index analyzers place them: each part of a camelCase word takes the next
 * position, the parts of an identifier around its underscores share the position of the token they
 * come from, and a word the analyzers drop, such as a stop word, still takes its position, in the
 * value and in the phrase. This is best effort: a multi-word synonym that a template loops over is
 * not applied, words are split on what is not a letter, a digit or an underscore even when a main
 * tokenizer is configured, and as on V2 only the first matching value of a field is reported.
 *
 * <p>One instance serves one query, for the hits of one response, from one thread.
 */
public final class MatchedFields {

  // Letters and digits in any script, as the shared fields' tokenizer splits them, the accents of
  // decomposed letters, which belong to their word, and underscores, which join an identifier
  private static final Pattern WORD = Pattern.compile("[\\p{L}\\p{N}\\p{M}_]+");
  private static final Pattern UNDERSCORES = Pattern.compile("_+");
  // Longer values are cut to this many characters around the first match, about what the V2
  // highlighter returns
  private static final int MAX_VALUE_LENGTH = 200;
  // The rules of the stem_override filter, which the stemmed analyzers apply before snowball
  private static final String STEM_OVERRIDE_RULES = "elasticsearch/stem_override.txt";
  private static final Map<String, String> STEM_OVERRIDES = stemOverrides();
  // A phrase word the analyzers drop: its position still separates the words around it
  private static final String GAP = "";

  private final String query;
  private final int minWordLength;
  private final int maxWordLength;
  private final EnglishStemmer stemmer = new EnglishStemmer();
  private final Set<String> queryStems;
  // Stems of one-word synonyms of the query's words and phrases, matched after the typed words
  private final Set<String> synonymStems;
  // Multi-word synonyms from the analyzers' synonym graph, as the stem of each word, or GAP for one
  // the analyzers drop; a value matches one only when it holds the words at the same positions, as
  // the graph's phrase does
  private final List<List<String>> synonymPhrases;
  private final int longestPhrase;
  // The forms of the query's last word, which match as a prefix
  private final List<String> lastQueryForms;
  // The query as the keyword clauses compare it with a whole value: unquoted and folded
  private final String keywordQuery;
  private final Set<String> keywordFields;
  private final List<String> queryTokens;
  private final List<List<String>> queryWordForms;

  /**
   * @param minWordLength words shorter than this are dropped, as the analyzers' {@code min_length}
   *     filter drops them
   * @param maxWordLength words longer than this are dropped whole, before they are split, and keep
   *     their position, as the analyzers' {@code v3_max_token_length} filter drops them
   * @param searchedSynonyms synonyms the query also searched besides those of the analyzers'
   *     synonym graph, such as the {@code synonyms} list a template body loops over, which holds
   *     each word's own synonyms; a multi-word one is left out, since the clauses that loop over
   *     them are not phrases
   * @param keywordFields the fields, by label or path, that a keyword clause of the query compared
   *     with a whole value; when no query word is long enough for the analyzers, only these can
   *     hold an exact match
   */
  public MatchedFields(
      @Nonnull final String query,
      final int minWordLength,
      final int maxWordLength,
      @Nonnull final List<String> searchedSynonyms,
      @Nonnull final Set<String> keywordFields) {
    this.query = query;
    this.minWordLength = minWordLength;
    this.maxWordLength = maxWordLength;
    this.keywordFields = Set.copyOf(keywordFields);
    final List<List<String>> queryWords = new ArrayList<>();
    final List<String> tokens = new ArrayList<>();
    // The analyzers fold each word and expand its synonyms before they drop short words, so the
    // lookup reads every folded word, without quotes or punctuation
    final List<String> foldedWords = new ArrayList<>();
    final Matcher matcher = WORD.matcher(query);
    while (matcher.find()) {
      foldedWords.add(SearchTemplateSynonyms.fold(matcher.group()));
      // The search analyzers drop a word as long as the index analyzers do, so only a keyword
      // clause, which compares the whole value, can match it
      final List<String> wordForms =
          matcher.group().length() > maxWordLength ? List.of() : forms(matcher.group());
      if (!wordForms.isEmpty()) {
        queryWords.add(wordForms);
        tokens.add(matcher.group());
      }
    }
    this.queryStems =
        queryWords.stream().flatMap(List::stream).map(this::stem).collect(Collectors.toSet());
    // The analyzers expand synonyms, so a document that holds a synonym matched the query. Their
    // synonym graph takes the longest phrase at each word, and matchExpansions reads the query the
    // same way. A multi-word synonym of the graph matches only as a phrase, so it is kept as one
    // and never matches each of its words alone. A multi-word searched synonym is left out: the
    // template clauses that loop over them are not phrases.
    final String foldedQuery = String.join(" ", foldedWords);
    final List<String> graphSynonyms = SearchTemplateSynonyms.matchExpansions(foldedQuery);
    final Set<String> synonymStems = new HashSet<>();
    final List<List<String>> synonymPhrases = new ArrayList<>();
    for (String synonym : graphSynonyms) {
      addSynonym(synonym, synonymStems, synonymPhrases);
    }
    for (String synonym : searchedSynonyms) {
      addSynonym(synonym, synonymStems, null);
    }
    synonymStems.removeAll(queryStems);
    this.synonymStems = Set.copyOf(synonymStems);
    // A phrase whose every word the query typed already matches at the typed level
    synonymPhrases.removeIf(
        phrase -> phrase.stream().filter(word -> !GAP.equals(word)).allMatch(queryStems::contains));
    this.synonymPhrases = List.copyOf(synonymPhrases);
    this.longestPhrase = synonymPhrases.stream().mapToInt(List::size).max().orElse(0);
    this.lastQueryForms = queryWords.isEmpty() ? List.of() : queryWords.get(queryWords.size() - 1);
    // A query with no word, such as *, matches no value, not even one that equals it
    this.keywordQuery =
        foldedWords.isEmpty()
            ? ""
            : ESUtils.keywordNormalize(CustomizedQueryHandler.unquote(query).trim());
    this.queryWordForms = List.copyOf(queryWords);
    this.queryTokens = List.copyOf(tokens);
  }

  /**
   * Adds a one-word synonym's stems to {@code stems}, or a multi-word one's to {@code phrases} as
   * the stem of each word, with {@link #GAP} for a word the analyzers drop inside it, or drops it
   * when {@code phrases} is null.
   */
  private void addSynonym(
      @Nonnull final String synonym,
      @Nonnull final Set<String> stems,
      @Nullable final List<List<String>> phrases) {
    final Matcher synonymWords = WORD.matcher(synonym);
    final List<String> words = new ArrayList<>();
    while (synonymWords.find()) {
      words.add(synonymWords.group());
    }
    if (words.size() == 1) {
      forms(words.get(0)).forEach(form -> stems.add(stem(form)));
      return;
    }
    if (phrases == null) {
      return;
    }
    final List<String> phrase = new ArrayList<>();
    for (String word : words) {
      final List<String> wordForms = forms(word);
      phrase.add(wordForms.isEmpty() ? GAP : stem(wordForms.get(0)));
    }
    // A dropped word at either end binds no other word's position
    while (!phrase.isEmpty() && GAP.equals(phrase.get(0))) {
      phrase.remove(0);
    }
    while (!phrase.isEmpty() && GAP.equals(phrase.get(phrase.size() - 1))) {
      phrase.remove(phrase.size() - 1);
    }
    if (phrase.stream().filter(word -> !GAP.equals(word)).count() > 1
        && !phrases.contains(phrase)) {
      phrases.add(List.copyOf(phrase));
    }
  }

  /**
   * The fields among {@code fields} whose value in {@code source} matches, in level order rather
   * than in the order of {@code fields}: those holding a typed word as a word, then inside a
   * camelCase word, then the same two for a synonym, in the order of {@code fields} within a level.
   */
  @Nonnull
  public List<MatchedField> find(
      @Nonnull final Map<String, Object> source, @Nonnull final Collection<String> fields) {
    return find(source, fields, Map.of());
  }

  /**
   * Each fetched path stops at its first match, reported under {@code names}. A path is left out
   * when another path of the same name matched better: a typed word the value holds as a word beats
   * one found only inside a camelCase word, and any typed word beats a synonym. The explanation is
   * filled only when {@code includeExplain} is set, from the same matches.
   */
  @Nonnull
  public SearchHitMatches matches(
      @Nonnull final Map<String, Object> source,
      @Nonnull final Collection<String> fields,
      @Nonnull final Map<String, String> names,
      final boolean includeExplain) {
    final List<Map.Entry<String, List<String>>> groups = new ArrayList<>();
    for (String field : fields) {
      groups.add(Map.entry(names.getOrDefault(field, field), List.of(field)));
    }
    return scan(source, groups, includeExplain);
  }

  /**
   * One value per name, from the paths listed for it in order: the first value that holds a typed
   * word as a word, else the first that holds one inside a camelCase word, else the same two for a
   * synonym. A path can be listed under more than one name.
   */
  @Nonnull
  public SearchHitMatches firstPerName(
      @Nonnull final Map<String, Object> source,
      @Nonnull final Map<String, List<String>> pathsByName,
      final boolean includeExplain) {
    return scan(source, List.copyOf(pathsByName.entrySet()), includeExplain);
  }

  /**
   * One pass over each group's values, each word classified once. A group keeps its first value at
   * the best level its words reach, and a name keeps the best level of its groups: a group of the
   * name at a lower level is left out, and every group at that level is reported. Matches are
   * reported in level order, then group order, so a caller that reads the first value of several
   * names gets the best one.
   */
  @Nonnull
  private SearchHitMatches scan(
      @Nonnull final Map<String, Object> source,
      @Nonnull final List<Map.Entry<String, List<String>>> groups,
      final boolean includeExplain) {
    if (!hasQueryWords()) {
      return SearchHitMatches.EMPTY;
    }
    final List<GroupMatch> found = new ArrayList<>();
    final Map<String, Level> best = new HashMap<>();
    for (Map.Entry<String, List<String>> group : groups) {
      final String name = group.getKey();
      final GroupMatch match = bestValue(name, source, group.getValue(), best.get(name));
      if (match != null) {
        found.add(match);
        best.put(name, match.level());
      }
    }
    final List<MatchedField> matchedFields = new ArrayList<>();
    final List<MatchEvidence> evidence = new ArrayList<>();
    for (Level level : Level.values()) {
      for (GroupMatch match : found) {
        if (match.level() != level || best.get(match.name()) != level) {
          continue;
        }
        matchedFields.add(
            new MatchedField()
                .setName(match.name())
                .setValue(fragment(match.text(), match.start())));
        if (includeExplain) {
          evidence.add(evidence(match.name(), match.text(), match.start()));
        }
      }
    }
    return new SearchHitMatches(matchedFields, evidence);
  }

  /**
   * The first value along {@code paths} at the best level its words reach, or null. {@code floor}
   * is the level the name already matched at, so only a value at that level or better is looked
   * for, and the paths are read only up to a typed whole word, which nothing beats.
   */
  @Nullable
  private GroupMatch bestValue(
      @Nonnull final String name,
      @Nonnull final Map<String, Object> source,
      @Nonnull final List<String> paths,
      @Nullable final Level floor) {
    // Levels with a lower ordinal are looked for: the floor or better, then only better than the
    // value found
    int bound = floor == null ? Level.values().length : floor.ordinal() + 1;
    GroupMatch best = null;
    for (String path : paths) {
      final boolean keywordCompared = keywordFields.contains(name) || keywordFields.contains(path);
      for (Object value : values(at(source, path))) {
        final String text = String.valueOf(value);
        final WordMatch match = firstMatch(text, bound, keywordCompared);
        if (match != null) {
          best = new GroupMatch(name, match.level(), text, match.start());
          bound = match.level().ordinal();
          if (bound == 0) {
            return best;
          }
        }
      }
    }
    return best;
  }

  private record GroupMatch(
      @Nonnull String name, @Nonnull Level level, @Nonnull String text, int start) {}

  private record WordMatch(@Nonnull Level level, int start) {}

  /**
   * How a value matched, best first. A camelCase word matches by its parts, as the index splits it,
   * but a word the value holds as a word is better evidence of the name: a key such as
   * DataEngineering must not hide the display name Data Engineering. Any typed word beats a
   * synonym.
   */
  private enum Level {
    TYPED_WORD,
    TYPED_PART,
    SYNONYM_WORD,
    SYNONYM_PART
  }

  /**
   * {@code names} reports a fetched path under another name. A nulled URN label is fetched from the
   * aspect field that stores its parsed name. Results come back in level order, as from {@link
   * #find(Map, Collection)}, not in the order of {@code fields}.
   */
  @Nonnull
  public List<MatchedField> find(
      @Nonnull final Map<String, Object> source,
      @Nonnull final Collection<String> fields,
      @Nonnull final Map<String, String> names) {
    return matches(source, fields, names, false).matched();
  }

  /**
   * The same matches as {@link #find}, with the subfield, match kind, and query word. Shared {@code
   * copy_to} fields are not stored, so the subfield is inferred: an exact value or a prefix is the
   * keyword root, and a stem or word match is the stemmed subfield.
   */
  @Nonnull
  public List<MatchEvidence> explain(
      @Nonnull final Map<String, Object> source,
      @Nonnull final Collection<String> fields,
      @Nonnull final Map<String, String> names) {
    return matches(source, fields, names, true).explain();
  }

  @Nonnull
  private MatchEvidence evidence(
      @Nonnull final String field, @Nonnull final String text, final int match) {
    final int rank = matchRank(text, match);
    final String mode =
        rank == 0 ? MatchEvidence.EXACT : rank == 1 ? MatchEvidence.PREFIX : MatchEvidence.WORD;
    final String subfield = subfield(field, mode);
    final String matchedQuery = MatchEvidence.WORD.equals(mode) ? queryWord(text) : query.trim();
    return new MatchEvidence(field, fragment(text, match), subfield, mode, matchedQuery);
  }

  @Nonnull
  private static String subfield(@Nonnull final String field, @Nonnull final String mode) {
    if (field.endsWith(ESUtils.KEYWORD_SUFFIX)
        || field.endsWith(V3SearchFields.STEMMED_SUFFIX)
        || field.endsWith(V3SearchFields.TEXT_SUFFIX)) {
      return field;
    }
    return MatchEvidence.WORD.equals(mode) ? field + V3SearchFields.STEMMED_SUFFIX : field;
  }

  /**
   * The query token whose stem or prefix matched, or the whole query when none is found, as for a
   * synonym.
   */
  @Nonnull
  private String queryWord(@Nonnull final String text) {
    final Matcher matcher = WORD.matcher(text);
    while (matcher.find()) {
      for (String form : valueForms(matcher.group())) {
        if (lastQueryForms.stream().anyMatch(form::startsWith) && !queryTokens.isEmpty()) {
          return queryTokens.get(queryTokens.size() - 1);
        }
        final String stemmed = stem(form);
        for (int i = 0; i < queryWordForms.size(); i++) {
          for (String queryForm : queryWordForms.get(i)) {
            if (queryForm.equals(form) || stem(queryForm).equals(stemmed)) {
              return queryTokens.get(i);
            }
          }
        }
      }
    }
    return query.trim();
  }

  /**
   * Exact, then a value that starts with the query, then the earliest word match. When no query
   * word is long enough for the analyzers, the hit matched a keyword clause, which compares whole
   * values: a value that equals the query, folded, is exact, and no value is a prefix match.
   */
  private int matchRank(@Nonnull final String text, final int match) {
    if (lastQueryForms.isEmpty()) {
      return equalsKeywordQuery(text) ? 0 : 2 + match;
    }
    final String trimmed = query.trim();
    if (text.equalsIgnoreCase(trimmed)) {
      return 0;
    }
    if (!trimmed.isEmpty() && text.regionMatches(true, 0, trimmed, 0, trimmed.length())) {
      return 1;
    }
    return 2 + match;
  }

  /** A dotted field is either a flat key or a path through nested objects. */
  @Nullable
  private static Object at(@Nonnull final Map<String, Object> source, @Nonnull final String field) {
    if (source.containsKey(field)) {
      return source.get(field);
    }
    Object current = source;
    for (String part : field.split("\\.", -1)) {
      if (!(current instanceof Map<?, ?> map) || !map.containsKey(part)) {
        return null;
      }
      current = map.get(part);
    }
    return current;
  }

  /**
   * Whether no word of the query is long enough for the analyzers, so only keyword clauses, which
   * compare whole values, can have matched it.
   */
  public boolean comparesWholeValuesOnly() {
    return lastQueryForms.isEmpty();
  }

  /**
   * Whether a field could match the query: it has a word long enough for the analyzers, a synonym
   * of one, or at least a word, which a keyword clause compares with a whole value. A query with no
   * word, such as *, or a blank one has none.
   */
  public boolean hasQueryWords() {
    return !lastQueryForms.isEmpty()
        || !synonymStems.isEmpty()
        || !synonymPhrases.isEmpty()
        || !keywordQuery.isEmpty();
  }

  /**
   * The best level, with an ordinal below {@code bound}, that a word of the value reaches, and
   * where the first word at that level starts, or null. The value is read word by word, each word
   * classified once, and only up to a word at the best level a word can reach.
   */
  @Nullable
  private WordMatch firstMatch(
      @Nonnull final String text, final int bound, final boolean keywordCompared) {
    int top = Level.TYPED_WORD.ordinal();
    if (lastQueryForms.isEmpty()) {
      // No query word is long enough for the analyzers, so a hit matched on a keyword clause: a
      // term on the whole value, folded, which no prefix of it matches, and only on a field such a
      // clause searched. Only a synonym matches a word.
      if (keywordCompared && equalsKeywordQuery(text)) {
        return new WordMatch(Level.TYPED_WORD, 0);
      }
      if (synonymStems.isEmpty() && synonymPhrases.isEmpty()) {
        return null;
      }
      top = Level.SYNONYM_WORD.ordinal();
    }
    WordMatch found = null;
    int limit = bound;
    // The stems of the last positions, each with where it starts in its word, and that word's
    // start, for the synonym phrases that end at a position
    final List<Map<String, Integer>> recentStems = new ArrayList<>();
    final List<Integer> recentStarts = new ArrayList<>();
    final Matcher matcher = WORD.matcher(text);
    while (limit > top && matcher.find()) {
      final String word = matcher.group();
      final boolean indexed = word.length() <= maxWordLength;
      final Level level = indexed ? wordLevel(word, limit) : null;
      if (level != null) {
        found = new WordMatch(level, matcher.start());
        limit = level.ordinal();
      }
      if (longestPhrase == 0) {
        continue;
      }
      // A word the analyzers drop keeps its position, empty, so it still breaks a phrase around it
      for (Position position : indexed ? positions(word) : List.of(new Position(Map.of()))) {
        recentStems.add(position.stems());
        recentStarts.add(matcher.start());
        if (recentStems.size() > longestPhrase) {
          recentStems.remove(0);
          recentStarts.remove(0);
        }
        if (limit > Level.SYNONYM_WORD.ordinal()) {
          final int phraseStart = phraseStart(recentStems, recentStarts);
          if (phraseStart >= 0) {
            found = new WordMatch(Level.SYNONYM_WORD, phraseStart);
            limit = Level.SYNONYM_WORD.ordinal();
          }
        }
      }
    }
    return found;
  }

  /**
   * The positions the index analyzers give one word of a value, in order, each with the stems of
   * the tokens they keep there and where each stem's text starts in the word. Each camelCase part
   * takes the next position, so {@code dataPlatform} holds two words in a row, and the whole word
   * shares the first. The parts of a token around its underscores share that token's position, so
   * {@code data_platform} holds its words at one position, each starting where its part does. A
   * position whose tokens the analyzers all drop, such as a stop word's, is empty.
   */
  @VisibleForTesting
  @Nonnull
  List<Position> positions(@Nonnull final String word) {
    // The parts split the folded word, so their offsets hold in the word only when folding kept its
    // length; otherwise the whole word's start stands in
    final boolean sameLength = SearchTemplateSynonyms.fold(word).length() == word.length();
    final List<String> parts = camelParts(word);
    final List<Position> positions = new ArrayList<>();
    int offset = 0;
    for (String part : parts.isEmpty() ? List.of(word) : parts) {
      positions.add(new Position(tokenStems(part, sameLength ? offset : 0, sameLength)));
      offset += part.length();
    }
    if (!parts.isEmpty()) {
      tokenStems(word, 0, sameLength).forEach(positions.get(0).stems()::putIfAbsent);
    }
    return positions;
  }

  /**
   * The stems of the forms the analyzers keep of one token that starts at {@code start} in its
   * word, each with where its text starts there: a part around the token's underscores starts where
   * it does when {@code exact}, and at the token's start otherwise.
   */
  @Nonnull
  private Map<String, Integer> tokenStems(
      @Nonnull final String token, final int start, final boolean exact) {
    final String folded = SearchTemplateSynonyms.fold(token);
    final Map<String, Integer> stems = new HashMap<>();
    for (String form : forms(token)) {
      stems.putIfAbsent(stem(form), exact ? start + partStart(folded, form) : start);
    }
    return stems;
  }

  /**
   * Where {@code form}, the folded token itself or one of its parts around the underscores, starts
   * in it: not where the same text first appears inside another part, as data does in metadata.
   */
  private static int partStart(@Nonnull final String folded, @Nonnull final String form) {
    for (int at = folded.indexOf(form); at >= 0; at = folded.indexOf(form, at + 1)) {
      final int end = at + form.length();
      if ((at == 0 || folded.charAt(at - 1) == '_')
          && (end == folded.length() || folded.charAt(end) == '_')) {
        return at;
      }
    }
    return 0;
  }

  /** One position of a value's word: its stems, each with where its text starts in the word. */
  @VisibleForTesting
  record Position(@Nonnull Map<String, Integer> stems) {}

  /**
   * Where the synonym phrase that ends at the last of {@code recentStems} starts, or -1 when none
   * does.
   */
  private int phraseStart(
      @Nonnull final List<Map<String, Integer>> recentStems,
      @Nonnull final List<Integer> recentStarts) {
    for (List<String> phrase : synonymPhrases) {
      final int offset = recentStems.size() - phrase.size();
      if (offset < 0) {
        continue;
      }
      boolean matches = true;
      for (int i = 0; i < phrase.size() && matches; i++) {
        matches =
            GAP.equals(phrase.get(i)) || recentStems.get(offset + i).containsKey(phrase.get(i));
      }
      if (matches) {
        // A phrase never starts with GAP, so its first word is one of the stems there
        return recentStarts.get(offset) + recentStems.get(offset).get(phrase.get(0));
      }
    }
    return -1;
  }

  /** Whether the whole value, folded, equals the query, as a keyword clause compares them. */
  private boolean equalsKeywordQuery(@Nonnull final String text) {
    if (keywordQuery.isEmpty()) {
      return false;
    }
    final String trimmed = text.trim();
    // Folding and lower case never shorten a value, so a longer one cannot equal the query, and a
    // long value is not folded for nothing
    return trimmed.length() <= keywordQuery.length()
        && ESUtils.keywordNormalize(trimmed).equals(keywordQuery);
  }

  /**
   * The best level, with an ordinal below {@code limit}, at which one word of a value matches, or
   * null, from its forms, their stems and its camel-case parts, each worked out once. A prefix of a
   * word or of an underscore part glued from camelCase parts, such as {@code data} in {@code
   * DataEngineering}, counts with the parts, so a value that holds the query as a word wins; the
   * glued word itself, or its stem, still counts as a word, and so does a prefix of a part that is
   * not glued, such as {@code dail} in {@code stgOrders_daily}.
   */
  @Nullable
  private Level wordLevel(@Nonnull final String word, final int limit) {
    boolean typed = false;
    boolean prefix = false;
    boolean gluedPrefix = false;
    boolean synonym = false;
    for (String form : forms(word)) {
      final String stemmed = stem(form);
      typed |= queryStems.contains(stemmed);
      if (isPrefix(form)) {
        if (glued(word, form)) {
          gluedPrefix = true;
        } else {
          prefix = true;
        }
      }
      synonym |= synonymStems.contains(stemmed);
    }
    if (typed || prefix) {
      return Level.TYPED_WORD;
    }
    if (limit <= Level.TYPED_PART.ordinal()) {
      return null;
    }
    boolean typedPart = gluedPrefix;
    boolean synonymPart = false;
    for (String form : partForms(camelParts(word))) {
      final String stemmed = stem(form);
      typedPart |= isPrefix(form) || queryStems.contains(stemmed);
      synonymPart |= synonymStems.contains(stemmed);
    }
    if (typedPart) {
      return Level.TYPED_PART;
    }
    if (synonym && limit > Level.SYNONYM_WORD.ordinal()) {
      return Level.SYNONYM_WORD;
    }
    return synonymPart && limit > Level.SYNONYM_PART.ordinal() ? Level.SYNONYM_PART : null;
  }

  /**
   * Whether the piece of {@code word} that {@code form} folds, the word or one of its underscore
   * parts, is glued from camelCase parts.
   */
  private static boolean glued(@Nonnull final String word, @Nonnull final String form) {
    if (form.indexOf('_') < 0) {
      for (String piece : UNDERSCORES.split(word)) {
        if (SearchTemplateSynonyms.fold(piece).equals(form)) {
          return !camelParts(piece).isEmpty();
        }
      }
    }
    return !camelParts(word).isEmpty();
  }

  /** Whether a form starts with a form of the query's last word, as the phrase prefix matches. */
  private boolean isPrefix(@Nonnull final String form) {
    return lastQueryForms.stream().anyMatch(form::startsWith);
  }

  @Nonnull
  private List<String> forms(@Nonnull final String word) {
    return keptForms(word, minWordLength);
  }

  /**
   * The forms the analyzers keep of one word: the word, with case and accents folded, and for an
   * identifier its parts around the underscores, without stop words and words shorter than {@code
   * minWordLength}.
   */
  @Nonnull
  public static List<String> keptForms(@Nonnull final String word, final int minWordLength) {
    final String folded = SearchTemplateSynonyms.fold(word);
    final List<String> forms = new ArrayList<>();
    if (isKept(folded, minWordLength)) {
      forms.add(folded);
    }
    if (folded.indexOf('_') >= 0) {
      for (String part : UNDERSCORES.split(folded)) {
        if (isKept(part, minWordLength) && !forms.contains(part)) {
          forms.add(part);
        }
      }
    }
    return forms;
  }

  /**
   * The forms the index analyzers keep of one word of a stored value: those of the word and of each
   * word inside it.
   */
  @Nonnull
  private List<String> valueForms(@Nonnull final String word) {
    final List<String> forms = forms(word);
    forms.addAll(partForms(camelParts(word)));
    return forms;
  }

  /**
   * The forms of the words inside one word of a stored value, its {@link #camelParts}, as the index
   * analyzers split it. The search analyzers do not split a word, so a query word has only {@link
   * #forms}.
   */
  @Nonnull
  private List<String> partForms(@Nonnull final List<String> parts) {
    final List<String> forms = new ArrayList<>();
    for (String part : parts) {
      for (String form : forms(part)) {
        if (!forms.contains(form)) {
          forms.add(form);
        }
      }
    }
    return forms;
  }

  /**
   * The words inside a word as the index analyzers' camel-case filter splits it after ASCII
   * folding: before an upper-case letter that follows a lower-case one, so {@code stgOrders} holds
   * {@code stg} and {@code Orders}. A capitalized word such as {@code Sample}, an acronym such as
   * {@code XMLParser}, and a case change after a digit or an underscore, as in {@code v2Orders},
   * stay whole. Empty when the word does not split.
   */
  @Nonnull
  private static List<String> camelParts(@Nonnull final String word) {
    final String folded = SearchTemplateSynonyms.asciiFold(word);
    final List<String> parts = new ArrayList<>();
    int start = 0;
    // By UTF-16 unit, as the filter reads a word, so a letter outside the BMP never splits
    for (int i = 1; i < folded.length(); i++) {
      if (Character.getType(folded.charAt(i - 1)) == Character.LOWERCASE_LETTER
          && Character.getType(folded.charAt(i)) == Character.UPPERCASE_LETTER) {
        parts.add(folded.substring(start, i));
        start = i;
      }
    }
    if (parts.isEmpty()) {
      return List.of();
    }
    parts.add(folded.substring(start));
    return parts;
  }

  private static boolean isKept(@Nonnull final String word, final int minWordLength) {
    return word.length() >= Math.max(1, minWordLength)
        && !DATAHUB_STOP_WORDS_LIST.contains(word)
        && !EnglishAnalyzer.ENGLISH_STOP_WORDS_SET.contains(word);
  }

  @Nonnull
  private String stem(@Nonnull final String word) {
    final String override = STEM_OVERRIDES.get(word);
    if (override != null) {
      return override;
    }
    stemmer.setCurrent(word);
    stemmer.stem();
    return stemmer.getCurrent();
  }

  /**
   * The stem of each word a stem_override rule such as {@code customers, customer => customer}
   * names.
   */
  @Nonnull
  private static Map<String, String> stemOverrides() {
    // Shipped with this class; the index analyzers cannot be built without it either
    final InputStream rules =
        Objects.requireNonNull(
            MatchedFields.class.getClassLoader().getResourceAsStream(STEM_OVERRIDE_RULES),
            STEM_OVERRIDE_RULES);
    final Map<String, String> overrides = new HashMap<>();
    try (BufferedReader reader =
        new BufferedReader(new InputStreamReader(rules, StandardCharsets.UTF_8))) {
      reader
          .lines()
          .map(line -> line.trim().toLowerCase(Locale.ROOT))
          .filter(line -> !line.startsWith("#") && line.contains("=>"))
          .forEach(
              line -> {
                final int arrow = line.indexOf("=>");
                final String stem = line.substring(arrow + 2).trim();
                for (String word : line.substring(0, arrow).split(",")) {
                  // The first rule naming a word wins, as in the engine's filter
                  overrides.putIfAbsent(word.trim(), stem);
                }
              });
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return Map.copyOf(overrides);
  }

  @Nonnull
  private static List<?> values(@Nullable final Object value) {
    if (value == null) {
      return List.of();
    }
    return value instanceof List<?> list ? list : List.of(value);
  }

  @Nonnull
  private static String fragment(@Nonnull final String text, final int match) {
    if (text.length() <= MAX_VALUE_LENGTH) {
      return text;
    }
    final int start =
        Math.max(0, Math.min(match - MAX_VALUE_LENGTH / 4, text.length() - MAX_VALUE_LENGTH));
    return text.substring(start, start + MAX_VALUE_LENGTH);
  }
}
