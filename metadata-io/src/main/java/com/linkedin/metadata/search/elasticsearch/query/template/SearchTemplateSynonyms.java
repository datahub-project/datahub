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
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * Equivalence lines from the synonym files the analyzers already load. Explicit {@code a => x, y}
 * rules add no synonyms: as whole-term synonyms they scored {@code cac} as an exact name match for
 * {@code customer}.
 */
public final class SearchTemplateSynonyms {
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  // A word is a run of letters, digits, marks and underscores, as MatchedFields splits a query.
  private static final Pattern WORD = Pattern.compile("[\\p{L}\\p{N}\\p{M}_]+");
  private static volatile Catalog installed;

  /**
   * Two views of the synonym files. {@code templates} keeps the last line that lists a term, as
   * template lists always have: the shipped exact-name terms loop over {@code synonyms}, so giving
   * a term the members of all its lines would also give those members the exact-name boost. {@code
   * graph} is the synonym map the analyzers build, with every line of a term, and only the
   * matched-field scan reads it.
   */
  private record Catalog(
      @Nonnull Map<String, List<String>> templates, @Nonnull SynonymGraph graph) {}

  /**
   * The synonym map the analyzers build from the files. {@code members} holds the other members of
   * every equivalence line that lists an input, keyed by the input's words, so {@code multi-factor
   * authentication} is found as {@code multi factor authentication}. {@code explicit} holds the
   * inputs of explicit rules, which cover words but add nothing here. {@code longest} is the most
   * words in one input.
   */
  @VisibleForTesting
  record SynonymGraph(
      @Nonnull Map<String, List<String>> members, @Nonnull Set<String> explicit, int longest) {

    @Nonnull
    static SynonymGraph of(@Nonnull List<String> lines) {
      Map<String, Set<String>> members = new HashMap<>();
      parse(lines)
          .forEach(
              (term, others) -> {
                String input = String.join(" ", words(term));
                if (!input.isEmpty()) {
                  members.computeIfAbsent(input, ignored -> new LinkedHashSet<>()).addAll(others);
                }
              });
      Set<String> explicit = new HashSet<>();
      for (String line : lines) {
        String trimmed = line.trim().toLowerCase(Locale.ROOT);
        int arrow = trimmed.indexOf("=>");
        if (arrow < 0 || trimmed.startsWith("#")) {
          continue;
        }
        for (String term : trimmed.substring(0, arrow).split(",")) {
          String input = String.join(" ", words(term));
          if (!input.isEmpty()) {
            explicit.add(input);
          }
        }
      }
      int longest = 0;
      for (String input : members.keySet()) {
        longest = Math.max(longest, input.split(" ").length);
      }
      for (String input : explicit) {
        longest = Math.max(longest, input.split(" ").length);
      }
      Map<String, List<String>> lists = new HashMap<>();
      members.forEach((input, others) -> lists.put(input, List.copyOf(others)));
      return new SynonymGraph(Map.copyOf(lists), Set.copyOf(explicit), longest);
    }

    /**
     * The synonyms the analyzers' synonym graph applies to the query. It reads the words left to
     * right and, at each word, takes the longest input that starts there, adds its members and
     * moves past the words it covers, so a word inside a longer input gets no synonyms of its own.
     */
    @Nonnull
    List<String> expand(@Nonnull String query) {
      List<String> words = words(query.toLowerCase(Locale.ROOT));
      Set<String> found = new LinkedHashSet<>();
      int start = 0;
      while (start < words.size()) {
        int length = Math.min(longest, words.size() - start);
        for (; length > 0; length--) {
          String input = String.join(" ", words.subList(start, start + length));
          List<String> others = members.get(input);
          if (others != null) {
            found.addAll(others);
            break;
          }
          if (explicit.contains(input)) {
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

  /** Other members of the equivalence class for the query and for each of its tokens. */
  @Nonnull
  public static List<String> expansions(@Nonnull String query) {
    String text = normalize(query);
    if (text.isEmpty()) {
      return List.of();
    }
    Set<String> found = new LinkedHashSet<>();
    Map<String, List<String>> templates = current().templates();
    addOthers(found, templates, text);
    for (String token : text.split("\\s+")) {
      addOthers(found, templates, token);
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
    if (text.isEmpty()) {
      return List.of();
    }
    Set<String> found = new LinkedHashSet<>();
    addOthers(found, current().templates(), text);
    found.remove(text);
    return List.copyOf(found);
  }

  /**
   * Synonyms the analyzers apply to the query, for the matched-field scan: at each word, the
   * members of the longest input that starts there, from every line that lists it. A word inside a
   * longer input gets no synonyms of its own.
   */
  @Nonnull
  public static List<String> matchExpansions(@Nonnull String query) {
    return current().graph().expand(query);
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

  private static void addOthers(Set<String> found, Map<String, List<String>> catalog, String term) {
    List<String> others = catalog.get(term);
    if (others != null) {
      found.addAll(others);
    }
  }

  @Nonnull
  private static Catalog load() {
    List<String> lines = new ArrayList<>();
    try {
      Resource[] resources =
          new PathMatchingResourcePatternResolver()
              .getResources("classpath*:elasticsearch/synonyms/*.txt");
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

  /** Each term's members from the last line that lists it, as the template lists read them. */
  @Nonnull
  static Map<String, List<String>> lastLines(@Nonnull List<String> lines) {
    Map<String, List<String>> map = new LinkedHashMap<>();
    for (List<String> terms : equivalenceLines(lines)) {
      for (String term : terms) {
        map.put(term, terms.stream().filter(other -> !other.equals(term)).toList());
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
      List<String> terms = new ArrayList<>();
      for (String part : trimmed.split(",")) {
        String term = part.trim();
        if (!term.isEmpty()) {
          terms.add(term);
        }
      }
      if (terms.size() >= 2) {
        parsed.add(terms);
      }
    }
    return parsed;
  }
}
