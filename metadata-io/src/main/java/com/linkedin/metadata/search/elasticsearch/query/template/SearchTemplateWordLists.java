package com.linkedin.metadata.search.elasticsearch.query.template;

import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.search.elasticsearch.query.v3.ranking.RankingSignalRules;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.search.template.RankingKeywordMatch;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalArray;
import com.linkedin.search.template.SearchTemplateNormalization;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateWordList;
import com.linkedin.search.template.SearchTemplateWordListMap;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Named word lists ({@code lists}). A child merges each name with the parent's list of that name:
 * {@code values} replaces it, {@code add} and {@code remove} patch it, and a record that sets none
 * of them drops it. Words are trimmed, order is kept, and a repeated word is dropped. The limits
 * hold for one aspect at write time and for the merged template at write time and at load.
 */
public final class SearchTemplateWordLists {
  public static final int MAX_LISTS = 64;
  public static final int MAX_WORDS = 5_000;
  public static final int MAX_LIST_WORDS = 1_000;
  public static final int MAX_WORD_LENGTH = 256;

  public static final String LISTS = "lists";
  public static final String LISTS_JSON = "listsJson";

  private static final Pattern NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  /** A tag that reads {@code lists} or {@code listsJson}: sigil, then the dotted name. */
  private static final Pattern REFERENCE =
      Pattern.compile("\\{\\{\\s*([#^/&]?)\\s*(lists|listsJson)(\\.[^\\s}]*)?\\s*}}");

  /** One Mustache tag; a comment ends at its first close delimiter, as Mustache reads it. */
  private static final Pattern TAG = Pattern.compile("\\{\\{(.*?)}}", Pattern.DOTALL);

  private static final String SIGILS = "#^/&!?$";

  /**
   * A {@code simple_query_string} operator in a synonym term: {@code + | " * ( ) ~ \} anywhere, or
   * {@code -} that starts a word. A hyphen inside a word, as in {@code e-commerce}, is not one.
   */
  private static final Pattern QUERY_OPERATOR = Pattern.compile("[+|\"*()~\\\\]|(?:^|\\s)-");

  private SearchTemplateWordLists() {}

  /**
   * Merges one template's {@code lists} onto the lists inherited so far. Unset keeps them. Fails a
   * record that combines {@code values} with {@code add} or {@code remove}, or a name or word that
   * is not valid, so a stored template that skipped the write check still fails closed.
   */
  @Nonnull
  static Map<String, List<String>> merge(
      @Nonnull Map<String, List<String>> inherited, @Nullable SearchTemplateWordListMap overlay) {
    if (overlay == null) {
      return inherited;
    }
    Map<String, List<String>> merged = new LinkedHashMap<>(inherited);
    overlay.forEach(
        (name, list) -> {
          requireName(name, "lists");
          requireCombination(name, list);
          if (list == null || dropsList(list)) {
            merged.remove(name);
            return;
          }
          if (list.hasValues()) {
            merged.put(name, words(name, list.getValues()));
            return;
          }
          List<String> added = list.hasAdd() ? words(name, list.getAdd()) : List.of();
          // A patch on a list no ancestor has would make an empty list, which hides a typo or a
          // list the parent dropped: a reader would find the name and read nothing.
          if (!merged.containsKey(name) && added.isEmpty()) {
            throw new SearchTemplateException(
                "Search template lists."
                    + name
                    + " patches a list the parent chain does not have; set values to create it");
          }
          Set<String> words = new LinkedHashSet<>(merged.getOrDefault(name, List.of()));
          if (list.hasRemove()) {
            words.removeAll(words(name, list.getRemove()));
          }
          words.addAll(added);
          merged.put(name, List.copyOf(words));
        });
    return merged;
  }

  /** The merged lists, read-only, after the merged-template limits are checked. */
  @Nonnull
  static Map<String, List<String>> seal(@Nonnull Map<String, List<String>> lists) {
    requireLimits(lists);
    return lists.isEmpty() ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(lists));
  }

  /**
   * Write-time rules for one aspect's {@code lists}: names, words, and that {@code values} is not
   * combined with a patch. A merged template's lists arrive here as {@code values}, so the same
   * call checks the merged limits.
   */
  static void check(@Nullable SearchTemplateWordListMap lists) {
    if (lists == null) {
      return;
    }
    Map<String, List<String>> words = new LinkedHashMap<>();
    lists.forEach(
        (name, list) -> {
          requireName(name, "lists");
          requireCombination(name, list);
          if (list == null) {
            return;
          }
          List<String> listed = new ArrayList<>();
          if (list.hasValues()) {
            listed.addAll(words(name, list.getValues()));
          }
          if (list.hasAdd()) {
            listed.addAll(words(name, list.getAdd()));
          }
          if (list.hasRemove()) {
            List<String> removed = words(name, list.getRemove());
            for (String word : removed) {
              if (listed.contains(word)) {
                throw new SearchTemplateException(
                    "Search template lists." + name + " adds and removes " + word);
              }
            }
            requireLimits(Map.of(name, removed));
          }
          words.put(name, listed);
        });
    requireLimits(words);
  }

  /** Fails a name that is not {@code [A-Za-z_][A-Za-z0-9_]*}. */
  public static void requireName(@Nullable String name, @Nonnull String field) {
    if (name == null || !NAME.matcher(name).matches()) {
      throw new SearchTemplateException("Search template " + field + " name is not valid: " + name);
    }
  }

  /** The words of a named list, or a failure naming the reader that needs it. */
  @Nonnull
  static List<String> require(
      @Nonnull Map<String, List<String>> lists, @Nonnull String name, @Nonnull String reader) {
    List<String> words = lists.get(name);
    if (words == null) {
      throw new SearchTemplateException(
          "Search template " + reader + " names a list the template does not have: " + name);
    }
    return words;
  }

  /**
   * The synonym groups of the lists {@code normalization.synonymLists} names, parsed once per
   * merged template. Each word is one equivalence line, {@code a, b}: a {@code =>} rule, a comment,
   * a line of fewer than two distinct terms, a term with a {@code simple_query_string} operator,
   * and a term on two lines are rejected.
   */
  @Nonnull
  static SearchTemplateSynonyms.Groups synonymGroups(
      @Nonnull Map<String, List<String>> lists,
      @Nullable SearchTemplateNormalization normalization) {
    if (normalization == null
        || !normalization.hasSynonymLists()
        || normalization.getSynonymLists() == null) {
      return SearchTemplateSynonyms.Groups.NONE;
    }
    List<String> lines = new ArrayList<>();
    // A term on two lines would take the members of only one, so it is rejected, and the order of
    // synonymLists cannot change what a term expands to.
    Map<String, String> lineOf = new LinkedHashMap<>();
    for (String name : normalization.getSynonymLists()) {
      requireName(name, "normalization.synonymLists");
      for (String line : require(lists, name, "normalization.synonymLists")) {
        for (String term : requireSynonymLine(name, line)) {
          String where = name + ": " + line;
          String earlier = lineOf.putIfAbsent(term, where);
          if (earlier != null) {
            throw new SearchTemplateException(
                "Search template synonym term "
                    + term
                    + " is on two lines, "
                    + earlier
                    + " and "
                    + where
                    + "; put its synonyms on one line");
          }
        }
        lines.add(line);
      }
    }
    return SearchTemplateSynonyms.Groups.of(lines);
  }

  /** The line's distinct terms, lower case, once the line is a valid equivalence line. */
  @Nonnull
  private static List<String> requireSynonymLine(@Nonnull String name, @Nonnull String line) {
    if (line.contains("=>")) {
      throw new SearchTemplateException(
          "Search template synonym list " + name + " holds a => rule, which is not supported");
    }
    List<String> terms = SearchTemplateSynonyms.Groups.terms(line);
    if (line.startsWith("#") || terms.size() < 2) {
      throw new SearchTemplateException(
          "Search template synonym list "
              + name
              + " holds a word that is not a line of two or more distinct comma-separated terms");
    }
    for (String term : terms) {
      if (QUERY_OPERATOR.matcher(term).find()) {
        throw new SearchTemplateException(
            "Search template synonym list "
                + name
                + " term "
                + term
                + " holds a query operator (+ | \" * ( ) ~ \\ or a leading -), which a"
                + " simple_query_string clause would apply");
      }
    }
    return terms;
  }

  /**
   * Replaces each {@code keywordMatch} list reference with the named list's words, in both ranking
   * stages ({@code signals} and {@code add}, and those of {@code rescore}), on a copy. A ranking
   * without a reference is returned as it is. A missing list fails.
   */
  @Nullable
  public static SearchTemplateRanking resolveRanking(
      @Nullable SearchTemplateRanking ranking, @Nonnull Map<String, List<String>> lists) {
    if (ranking == null || !referencesList(ranking)) {
      return ranking;
    }
    SearchTemplateRanking resolved = GenericRecordUtils.copy(ranking, SearchTemplateRanking.class);
    if (resolved.hasSignals() && resolved.getSignals() != null) {
      resolved.setSignals(resolveSignals(resolved.getSignals(), lists));
    }
    if (resolved.hasAdd() && resolved.getAdd() != null) {
      resolved.setAdd(resolveSignals(resolved.getAdd(), lists));
    }
    if (resolved.hasRescore() && resolved.getRescore() != null) {
      SearchTemplateRankingRescore rescore = resolved.getRescore();
      if (rescore.hasSignals() && rescore.getSignals() != null) {
        rescore.setSignals(resolveSignals(rescore.getSignals(), lists));
      }
      if (rescore.hasAdd() && rescore.getAdd() != null) {
        rescore.setAdd(resolveSignals(rescore.getAdd(), lists));
      }
    }
    return resolved;
  }

  private static boolean referencesList(@Nonnull SearchTemplateRanking ranking) {
    SearchTemplateRankingRescore rescore = ranking.hasRescore() ? ranking.getRescore() : null;
    return referencesList(ranking.getSignals())
        || referencesList(ranking.getAdd())
        || (rescore != null
            && (referencesList(rescore.getSignals()) || referencesList(rescore.getAdd())));
  }

  private static boolean referencesList(@Nullable List<RankingSignal> signals) {
    if (signals == null) {
      return false;
    }
    for (RankingSignal signal : signals) {
      RankingKeywordMatch match = signal.hasKeywordMatch() ? signal.getKeywordMatch() : null;
      if (match != null && (match.hasValuesList() || match.hasExcludedValuesList())) {
        return true;
      }
    }
    return false;
  }

  @Nonnull
  private static RankingSignalArray resolveSignals(
      @Nonnull List<RankingSignal> signals, @Nonnull Map<String, List<String>> lists) {
    List<RankingSignal> resolved = new ArrayList<>(signals.size());
    for (RankingSignal signal : signals) {
      RankingKeywordMatch match = signal.hasKeywordMatch() ? signal.getKeywordMatch() : null;
      if (match == null || !(match.hasValuesList() || match.hasExcludedValuesList())) {
        resolved.add(signal);
        continue;
      }
      if ((match.hasValuesList() && match.hasValues())
          || (match.hasExcludedValuesList() && match.hasExcludedValues())) {
        throw new SearchTemplateException(
            "Search template ranking keywordMatch side is inline or a list, not both: "
                + signal.getName());
      }
      RankingKeywordMatch words = GenericRecordUtils.copy(match, RankingKeywordMatch.class);
      String reader = "ranking signal " + signal.getName() + " keywordMatch";
      if (words.hasValuesList()) {
        words.setValues(new StringArray(require(lists, words.getValuesList(), reader)));
        words.removeValuesList();
      }
      if (words.hasExcludedValuesList()) {
        words.setExcludedValues(
            new StringArray(require(lists, words.getExcludedValuesList(), reader)));
        words.removeExcludedValuesList();
      }
      RankingSignalRules.checkResolvedKeywordMatch(words);
      RankingSignal copy = GenericRecordUtils.copy(signal, RankingSignal.class);
      copy.setKeywordMatch(words);
      resolved.add(copy);
    }
    return new RankingSignalArray(resolved);
  }

  /**
   * The list names a Mustache body reads through {@code lists.<name>} or {@code listsJson.<name>}.
   * A tag of either name without a valid list name is rejected.
   */
  @Nonnull
  static Set<String> references(@Nullable String body) {
    Set<String> names = new LinkedHashSet<>();
    if (body == null) {
      return names;
    }
    Matcher matcher = REFERENCE.matcher(body);
    while (matcher.find()) {
      String path = matcher.group(3);
      if (path == null) {
        throw new SearchTemplateException(
            "Search template reads " + matcher.group(2) + " without a list name");
      }
      String name = path.substring(1);
      requireName(name, matcher.group(2));
      names.add(name);
    }
    return names;
  }

  /** Every list the bodies read is one the merged template has. */
  static void requireReferenced(
      @Nonnull Map<String, List<String>> lists, @Nonnull Iterable<String> bodies) {
    for (String body : bodies) {
      for (String name : references(body)) {
        require(lists, name, "body");
      }
    }
  }

  /** Whether a Mustache section the merged template renders reads a list. */
  public static boolean readsLists(@Nonnull MergedSearchTemplate merged) {
    for (String body : bodies(merged)) {
      if (!references(body).isEmpty()) {
        return true;
      }
    }
    return false;
  }

  /** The Mustache sections a search renders, as the write check joins them. */
  @Nonnull
  static List<String> bodies(@Nonnull MergedSearchTemplate merged) {
    List<String> bodies = new ArrayList<>();
    for (String body :
        Arrays.asList(
            merged.getQuery(),
            merged.getClauses(),
            merged.getFunctionScore(),
            merged.getRescore(),
            merged.getKnn(),
            merged.getAggregations(),
            merged.getSort())) {
      if (body != null) {
        bodies.add(body);
      }
    }
    bodies.addAll(merged.getQueryFragments().values());
    return bodies;
  }

  /**
   * A list word reaches a body only escaped: {@code {{.}}} in a {@code {{#lists.name}}} section, or
   * the encoded {@code {{&listsJson.name}}}. Nothing wraps a word to make a raw tag safe, so a raw
   * {@code lists} tag, and any raw tag but {@code listsJson} inside a section over a list, are
   * rejected. The scan reads the tags in order, as Mustache does: a comment ends at its first close
   * delimiter, and a section ends at the close tag that matches its own open tag, nested sections
   * of the same name included. {@code ?} opens a section over the list like {@code #}.
   */
  static void rejectRawWords(@Nonnull String section, @Nullable String template) {
    if (template == null) {
      return;
    }
    Deque<String> open = new ArrayDeque<>();
    Matcher tag = TAG.matcher(template);
    while (tag.find()) {
      String content = tag.group(1).trim();
      if (content.isEmpty()) {
        continue;
      }
      char sigil = content.charAt(0);
      String name = SIGILS.indexOf(sigil) >= 0 ? content.substring(1).trim() : content;
      switch (sigil) {
        case '!' -> {
          // A comment renders nothing, and the close tag it holds closes nothing.
        }
        case '#', '?' -> open.push(isListName(name) ? name : "");
        case '^', '$' -> open.push("");
        case '/' -> {
          if (!open.isEmpty()) {
            open.pop();
          }
        }
        case '&' -> {
          if (LISTS.equals(name) || name.startsWith(LISTS + ".")) {
            throw new SearchTemplateException(
                "Search template " + section + " writes a list unescaped; use listsJson");
          }
          String list = innermostList(open);
          if (list != null && !isJsonReference(name)) {
            throw new SearchTemplateException(
                "Search template "
                    + section
                    + " writes {{&"
                    + name
                    + "}} inside a "
                    + list
                    + " section; write a list word as {{.}}, and only listsJson raw there");
          }
        }
        default -> {}
      }
    }
  }

  private static boolean isListName(@Nonnull String name) {
    return LISTS.equals(name) || name.startsWith(LISTS + ".");
  }

  @Nullable
  private static String innermostList(@Nonnull Deque<String> open) {
    for (String name : open) {
      if (!name.isEmpty()) {
        return name;
      }
    }
    return null;
  }

  /** {@code listsJson.<name>}, the encoded list a body may write raw. */
  static boolean isJsonReference(@Nonnull String name) {
    return name.startsWith(LISTS_JSON + ".")
        && NAME.matcher(name.substring(LISTS_JSON.length() + 1)).matches();
  }

  /** {@code lists.<name>} or {@code listsJson.<name>}. */
  static boolean isListPath(@Nonnull String name) {
    return isJsonReference(name)
        || (name.startsWith(LISTS + ".")
            && NAME.matcher(name.substring(LISTS.length() + 1)).matches());
  }

  /** Each list encoded as a JSON array, read-only, for {@code listsJson}. */
  @Nonnull
  public static Map<String, String> json(@Nonnull Map<String, List<String>> lists) {
    if (lists.isEmpty()) {
      return Map.of();
    }
    Map<String, String> encoded = new LinkedHashMap<>();
    lists.forEach((name, words) -> encoded.put(name, SearchTemplateMustache.json(words)));
    return Collections.unmodifiableMap(encoded);
  }

  /** A merged template's lists as {@code values} records, for the write checks of one aspect. */
  @Nonnull
  static SearchTemplateWordListMap records(@Nonnull Map<String, List<String>> lists) {
    SearchTemplateWordListMap records = new SearchTemplateWordListMap();
    lists.forEach(
        (name, words) ->
            records.put(name, new SearchTemplateWordList().setValues(new StringArray(words))));
    return records;
  }

  /** The {@code values} of each list that sets them, as a merged template's lists read. */
  @Nonnull
  static Map<String, List<String>> values(@Nonnull SearchTemplateProperties properties) {
    if (!properties.hasLists() || properties.getLists() == null) {
      return Map.of();
    }
    Map<String, List<String>> values = new LinkedHashMap<>();
    properties
        .getLists()
        .forEach(
            (name, list) -> {
              if (list != null && list.hasValues()) {
                values.put(name, words(name, list.getValues()));
              }
            });
    return values;
  }

  private static boolean dropsList(@Nonnull SearchTemplateWordList list) {
    return !list.hasValues() && !list.hasAdd() && !list.hasRemove();
  }

  private static void requireCombination(
      @Nonnull String name, @Nullable SearchTemplateWordList list) {
    if (list != null && list.hasValues() && (list.hasAdd() || list.hasRemove())) {
      throw new SearchTemplateException(
          "Search template lists." + name + " values cannot be combined with add or remove");
    }
  }

  @Nonnull
  private static List<String> words(@Nonnull String name, @Nullable List<String> raw) {
    if (raw == null) {
      return List.of();
    }
    Set<String> words = new LinkedHashSet<>();
    for (String word : raw) {
      String trimmed = word == null ? "" : word.trim();
      if (trimmed.isEmpty() || trimmed.length() > MAX_WORD_LENGTH || hasControl(trimmed)) {
        throw new SearchTemplateException(
            "Search template lists."
                + name
                + " words are trimmed, non-empty, at most "
                + MAX_WORD_LENGTH
                + " characters, and hold no control characters");
      }
      words.add(trimmed);
    }
    return List.copyOf(words);
  }

  private static boolean hasControl(@Nonnull String word) {
    for (int i = 0; i < word.length(); i++) {
      if (Character.isISOControl(word.charAt(i))) {
        return true;
      }
    }
    return false;
  }

  private static void requireLimits(@Nonnull Map<String, List<String>> lists) {
    if (lists.size() > MAX_LISTS) {
      throw new SearchTemplateException(
          "Search template has " + lists.size() + " lists and the limit is " + MAX_LISTS);
    }
    int total = 0;
    for (Map.Entry<String, List<String>> list : lists.entrySet()) {
      int size = list.getValue().size();
      if (size > MAX_LIST_WORDS) {
        throw new SearchTemplateException(
            "Search template lists."
                + list.getKey()
                + " has "
                + size
                + " words and the limit is "
                + MAX_LIST_WORDS);
      }
      total += size;
    }
    if (total > MAX_WORDS) {
      throw new SearchTemplateException(
          "Search template lists hold " + total + " words and the limit is " + MAX_WORDS);
    }
  }
}
