package com.linkedin.metadata.search.elasticsearch.query.template;

import com.google.common.annotations.VisibleForTesting;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.apache.lucene.analysis.miscellaneous.ASCIIFoldingFilter;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * Synonyms from the files the analyzers already load. Template lists take no explicit {@code a =>
 * x, y} rules: as whole-term synonyms they scored {@code cac} as an exact name match for {@code
 * customer}. The matched-field scan takes their outputs, as the analyzers emit them, but not one
 * word of a multi-word term on the same rule.
 */
@Slf4j
public final class SearchTemplateSynonyms {
  private static final String SYNONYM_FILES = "classpath*:elasticsearch/synonyms/*.txt";
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  // A word is a run of letters, digits, marks and underscores, as MatchedFields splits a query.
  private static final Pattern WORD = Pattern.compile("[\\p{L}\\p{N}\\p{M}_]+");
  private static volatile Catalog installed;

  /**
   * Two views of the synonym files. {@code templates} keeps the last line that lists a term, as
   * template lists always have: the shipped exact-name terms loop over {@code synonyms}, so giving
   * a term the members of all its lines would also give those members the exact-name boost. {@code
   * graph} is the synonym map the analyzers build, with every line of a term and the explicit
   * rules, and only the matched-field scan reads it.
   */
  private record Catalog(
      @Nonnull Map<String, List<String>> templates, @Nonnull SynonymGraph graph) {}

  /**
   * The synonym map the analyzers build from the files. {@code members} holds, for every input, the
   * other members of each equivalence line that lists it and the outputs of each explicit rule it
   * starts, except an output that is one word of a multi-word term on that rule. It is keyed by the
   * input's words, so {@code multi-factor authentication} is found as {@code multi factor
   * authentication}. {@code longest} is the most words in one input. Its terms are folded as the
   * scan folds the query, since the analyzers parse each rule through ASCII folding and lower case.
   */
  @VisibleForTesting
  record SynonymGraph(@Nonnull Map<String, List<String>> members, int longest) {

    @Nonnull
    static SynonymGraph of(@Nonnull List<String> lines) {
      List<String> folded = lines.stream().map(SearchTemplateSynonyms::fold).toList();
      Map<String, Set<String>> members = new HashMap<>();
      parse(folded).forEach((term, others) -> add(members, term, others));
      for (String line : folded) {
        String trimmed = line.trim();
        int arrow = trimmed.indexOf("=>");
        if (arrow < 0 || trimmed.startsWith("#")) {
          continue;
        }
        List<String> inputs = terms(trimmed.substring(0, arrow));
        List<String> outputs = terms(trimmed.substring(arrow + 2));
        // For bigquery, big query => bigquery, big, query the analyzers recall a document that
        // holds only big, but one word of a multi-word term is not its synonym, so the scan gives
        // bigquery neither big nor query
        Set<String> phraseWords = new HashSet<>();
        for (List<String> side : List.of(inputs, outputs)) {
          for (String term : side) {
            List<String> words = words(term);
            if (words.size() > 1) {
              phraseWords.addAll(words);
            }
          }
        }
        for (String input : inputs) {
          add(
              members,
              input,
              outputs.stream()
                  .filter(output -> !output.equals(input) && !phraseWords.contains(wordKey(output)))
                  .toList());
        }
      }
      int longest = 0;
      for (String input : members.keySet()) {
        longest = Math.max(longest, input.split(" ").length);
      }
      Map<String, List<String>> lists = new HashMap<>();
      members.forEach((input, others) -> lists.put(input, List.copyOf(others)));
      return new SynonymGraph(Map.copyOf(lists), longest);
    }

    private static void add(
        @Nonnull Map<String, Set<String>> members,
        @Nonnull String term,
        @Nonnull List<String> others) {
      String input = wordKey(term);
      if (!input.isEmpty()) {
        members.computeIfAbsent(input, ignored -> new LinkedHashSet<>()).addAll(others);
      }
    }

    /**
     * The synonyms the analyzers' synonym graph applies to the query. It reads the words left to
     * right and, at each word, takes the longest input that starts there, adds its members and
     * moves past the words it covers, so a word inside a longer input gets no synonyms of its own.
     */
    @Nonnull
    List<String> expand(@Nonnull String query) {
      List<String> words = words(fold(query));
      Set<String> found = new LinkedHashSet<>();
      int start = 0;
      while (start < words.size()) {
        int length = Math.min(longest, words.size() - start);
        for (; length > 0; length--) {
          List<String> others = members.get(String.join(" ", words.subList(start, start + length)));
          if (others != null) {
            found.addAll(others);
            break;
          }
        }
        // A word that no input starts at is passed over alone
        start += Math.max(length, 1);
      }
      return List.copyOf(found);
    }
  }

  private SearchTemplateSynonyms() {}

  /** The query builder installs the catalog when it is constructed. */
  public static void installFromClasspath() {
    installed = load();
  }

  @Nonnull
  private static Catalog current() {
    Catalog catalog = installed;
    if (catalog != null) {
      return catalog;
    }
    synchronized (SearchTemplateSynonyms.class) {
      if (installed == null) {
        installed = load();
      }
      return installed;
    }
  }

  /** Other members of the equivalence class for the query and for each of its one-word tokens. */
  @Nonnull
  public static List<String> expansions(@Nonnull String query) {
    String text = normalize(query);
    if (text.isEmpty()) {
      return List.of();
    }
    Map<String, List<String>> templates = current().templates();
    Set<String> found = new LinkedHashSet<>(others(templates, text));
    for (String token : text.split("\\s+")) {
      // As before word keys, a token is looked up only when it is one word with nothing around
      // it, so data-platform team does not take the synonyms of data platform
      if (token.equals(wordKey(token))) {
        found.addAll(others(templates, token));
      }
    }
    found.remove(text);
    return List.copyOf(found);
  }

  /**
   * Other members of the equivalence class for the whole query only. A word's synonym is not a
   * synonym of a longer query, so a clause that must not treat it as one, such as an exact-name
   * term, can read this list rather than {@link #expansions}.
   */
  @Nonnull
  public static List<String> wholeQuery(@Nonnull String query) {
    String text = normalize(query);
    return text.isEmpty() ? List.of() : others(current().templates(), text);
  }

  /**
   * Synonyms the analyzers apply to the query, for the matched-field scan: at each word, the
   * members of the longest input that starts there, from every line that lists it, and the outputs
   * of an explicit rule it starts. A word inside a longer input gets no synonyms of its own.
   */
  @Nonnull
  public static List<String> matchExpansions(@Nonnull String query) {
    return current().graph().expand(query);
  }

  /**
   * A term or query as the catalogs key it: its words one space apart, as the analyzers split them,
   * so {@code multi-factor authentication} and {@code multi factor authentication} are one.
   */
  @Nonnull
  private static String wordKey(@Nonnull String text) {
    return String.join(" ", words(text));
  }

  /**
   * Folds a word as the analyzers do: ASCII folding, which keeps combining marks, then lower case
   * one code point at a time.
   */
  @Nonnull
  public static String fold(@Nonnull String word) {
    return asciiFold(word)
        .codePoints()
        .map(Character::toLowerCase)
        .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
        .toString();
  }

  /** ASCII folding alone, which keeps the case, as the analyzers' camel-case filter reads it. */
  @Nonnull
  public static String asciiFold(@Nonnull String word) {
    int ascii = 0;
    while (ascii < word.length() && word.charAt(ascii) < 0x80) {
      ascii++;
    }
    // ASCII folds to itself, so most words skip the copy
    if (ascii == word.length()) {
      return word;
    }
    char[] chars = word.toCharArray();
    // A character folds to at most four
    char[] folded = new char[chars.length * 4];
    int length = ASCIIFoldingFilter.foldToASCII(chars, 0, folded, 0, chars.length);
    return new String(folded, 0, length);
  }

  /** The comma-separated terms of one side of a synonym line. */
  @Nonnull
  private static List<String> terms(@Nonnull String side) {
    List<String> terms = new ArrayList<>();
    for (String part : side.split(",")) {
      String term = part.trim();
      if (!term.isEmpty()) {
        terms.add(term);
      }
    }
    return terms;
  }

  /** The words of a text, as MatchedFields splits a query. */
  @Nonnull
  private static List<String> words(@Nonnull String text) {
    List<String> words = new ArrayList<>();
    Matcher matcher = WORD.matcher(text);
    while (matcher.find()) {
      words.add(matcher.group());
    }
    return words;
  }

  /** Lower case, with each run of whitespace one space, as the analyzers split the words. */
  @Nonnull
  private static String normalize(@Nonnull String query) {
    return WHITESPACE.matcher(query.toLowerCase(Locale.ROOT).trim()).replaceAll(" ");
  }

  /**
   * The terms of the last line that lists the words of {@code text}, without {@code text} itself.
   * Another spelling of the same words stays: a keyword clause compares it as another value.
   */
  @VisibleForTesting
  @Nonnull
  static List<String> others(@Nonnull Map<String, List<String>> catalog, @Nonnull String text) {
    List<String> terms = catalog.getOrDefault(wordKey(text), List.of());
    return terms.stream().filter(term -> !term.equals(text)).toList();
  }

  @Nonnull
  private static Catalog load() {
    List<String> lines = new ArrayList<>();
    try {
      Resource[] resources = new PathMatchingResourcePatternResolver().getResources(SYNONYM_FILES);
      if (resources.length == 0) {
        log.warn(
            "No synonym files match {}; template synonyms and matched-field synonyms are off",
            SYNONYM_FILES);
      }
      for (Resource resource : resources) {
        try (InputStream in = resource.getInputStream();
            BufferedReader reader =
                new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
          String line;
          while ((line = reader.readLine()) != null) {
            lines.add(line);
          }
        }
      }
    } catch (IOException e) {
      throw new SearchTemplateException("Failed to read search synonym files", e);
    }
    return new Catalog(lastLines(lines), SynonymGraph.of(lines));
  }

  /**
   * The terms of the last line that lists a term, as the template lists read them, keyed by the
   * term's words. Each spelling of a term on the line is kept, so a lookup can leave out only its
   * own.
   */
  @Nonnull
  static Map<String, List<String>> lastLines(@Nonnull List<String> lines) {
    Map<String, List<String>> map = new LinkedHashMap<>();
    for (List<String> terms : equivalenceLines(lines)) {
      List<String> line = List.copyOf(new LinkedHashSet<>(terms));
      for (String term : line) {
        String key = wordKey(term);
        if (!key.isEmpty()) {
          map.put(key, line);
        }
      }
    }
    return Map.copyOf(map);
  }

  /**
   * The equivalence classes of synonym file lines. A term on several lines takes the other members
   * of all of them, as the analyzers' synonym map does.
   */
  @Nonnull
  static Map<String, List<String>> parse(@Nonnull List<String> lines) {
    Map<String, Set<String>> merged = new LinkedHashMap<>();
    for (List<String> terms : equivalenceLines(lines)) {
      for (String term : terms) {
        Set<String> others = merged.computeIfAbsent(term, ignored -> new LinkedHashSet<>());
        for (String other : terms) {
          if (!other.equals(term)) {
            others.add(other);
          }
        }
      }
    }
    Map<String, List<String>> map = new LinkedHashMap<>();
    merged.forEach((term, others) -> map.put(term, List.copyOf(others)));
    return Map.copyOf(map);
  }

  /** The terms of each equivalence line, lower case; comments and explicit rules are skipped. */
  @Nonnull
  private static List<List<String>> equivalenceLines(@Nonnull List<String> lines) {
    List<List<String>> parsed = new ArrayList<>();
    for (String line : lines) {
      String trimmed = line.trim().toLowerCase(Locale.ROOT);
      if (trimmed.isEmpty() || trimmed.startsWith("#") || trimmed.contains("=>")) {
        continue;
      }
      List<String> terms = terms(trimmed);
      if (terms.size() >= 2) {
        parsed.add(terms);
      }
    }
    return parsed;
  }
}
