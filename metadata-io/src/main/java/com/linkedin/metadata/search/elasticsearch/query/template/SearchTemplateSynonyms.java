package com.linkedin.metadata.search.elasticsearch.query.template;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * Equivalence lines from the synonym files the analyzers already load. Explicit {@code a => x, y}
 * rules are skipped: as whole-term synonyms they scored {@code cac} as an exact name match for
 * {@code customer}.
 */
public final class SearchTemplateSynonyms {
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");
  private static volatile Map<String, List<String>> installed;

  private SearchTemplateSynonyms() {}

  /** The query builder installs the catalog when it is constructed. */
  public static void installFromClasspath() {
    installed = load();
  }

  @Nonnull
  private static Map<String, List<String>> current() {
    Map<String, List<String>> catalog = installed;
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
    addOthers(found, text);
    for (String token : text.split("\\s+")) {
      addOthers(found, token);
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
    addOthers(found, text);
    found.remove(text);
    return List.copyOf(found);
  }

  /**
   * Other members of the equivalence class of each term of two or more words that the query holds
   * as consecutive words, as the analyzers' synonym graph matches {@code data platform} inside
   * {@code data platform team}. Each such term is looked for in the query, rather than each run of
   * the query's words in the catalog, so a long query costs one scan per term.
   */
  @Nonnull
  public static List<String> phrases(@Nonnull String query) {
    String text = " " + normalize(query) + " ";
    Set<String> found = new LinkedHashSet<>();
    current()
        .forEach(
            (term, others) -> {
              if (term.indexOf(' ') > 0 && text.contains(" " + term + " ")) {
                found.addAll(others);
              }
            });
    return List.copyOf(found);
  }

  /** Lower case, with each run of whitespace one space, as the analyzers split the words. */
  @Nonnull
  private static String normalize(@Nonnull String query) {
    return WHITESPACE.matcher(query.toLowerCase(Locale.ROOT).trim()).replaceAll(" ");
  }

  private static void addOthers(Set<String> found, String term) {
    List<String> others = current().get(term);
    if (others != null) {
      found.addAll(others);
    }
  }

  @Nonnull
  private static Map<String, List<String>> load() {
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
    return parse(lines);
  }

  /**
   * The equivalence classes of synonym file lines. A term on several lines takes the other members
   * of all of them, as the analyzers' synonym map does.
   */
  @Nonnull
  static Map<String, List<String>> parse(@Nonnull List<String> lines) {
    Map<String, Set<String>> merged = new LinkedHashMap<>();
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
      if (terms.size() < 2) {
        continue;
      }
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
}
