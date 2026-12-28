package com.linkedin.metadata.search.quality;

import io.datahubproject.test.search.RankedSearchHit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Order checks that hold for any query, read from the names a search reports as matched. A probe
 * lists the ones it asks for in {@code nameOrder}:
 *
 * <ul>
 *   <li>{@code exact-first}: when the first twenty results have an exact match on the name, the
 *       first result is one;
 *   <li>{@code tiers-in-order}: on the first page, name matches come as exact matches, then prefix
 *       matches, then other name matches;
 *   <li>{@code columns-last}: on the first page, no result matched only through its columns is
 *       above a name match;
 *   <li>{@code same-case-first}: among the exact matches on the first page, every one written as
 *       the query is written comes before every one written in another case;
 *   <li>{@code path-first}: for a dotted query, the first result is the asset whose path ends with
 *       the query.
 * </ul>
 *
 * <p>A dataset with no name aspect is named by the last segment of its key: that segment can be an
 * exact or a prefix match, and a match on any other segment of the key is another match on the
 * name. The suite these checks come from graded such a dataset by its whole key.
 */
final class NameOrderChecks {
  static final String EXACT_FIRST = "exact-first";
  static final String TIERS_IN_ORDER = "tiers-in-order";
  static final String COLUMNS_LAST = "columns-last";
  static final String SAME_CASE_FIRST = "same-case-first";
  static final String PATH_FIRST = "path-first";

  static final int WINDOW = 20;
  private static final int PAGE = 10;
  private static final Set<String> NAME_FIELDS = Set.of("name", "title");
  private static final Set<String> COLUMN_FIELDS =
      Set.of(
          "name_1",
          "fieldPaths",
          "fieldLabels",
          "fieldDescriptions",
          "editedFieldDescriptions",
          "fieldTags",
          "editedFieldTags",
          "fieldGlossaryTerms",
          "editedFieldGlossaryTerms");
  private static final Pattern SEPARATORS = Pattern.compile("[\\s_.,\\-]+");

  /** A key is cut where the engine's {@code pattern} analyzer cuts text. */
  private static final Pattern KEY_SEPARATORS = Pattern.compile("\\W+");

  private static final String DATASET_URN = "urn:li:dataset:(";

  private NameOrderChecks() {}

  /** The checks in {@code asked} that {@code hits} do not meet, each with the reason. */
  @Nonnull
  static List<String> failures(
      @Nonnull String query, @Nonnull List<String> asked, @Nonnull List<RankedSearchHit> hits) {
    List<RankedSearchHit> window = hits.subList(0, Math.min(WINDOW, hits.size()));
    List<RankedSearchHit> page = hits.subList(0, Math.min(PAGE, hits.size()));
    List<String> failures = new ArrayList<>();
    for (String check : asked) {
      boolean holds =
          switch (check) {
            case EXACT_FIRST -> exactFirst(query, window);
            case TIERS_IN_ORDER -> tiersInOrder(query, page);
            case COLUMNS_LAST -> columnsLast(query, page);
            case SAME_CASE_FIRST -> sameCaseFirst(query, page);
            case PATH_FIRST -> pathFirst(query, page);
            default -> throw new IllegalArgumentException("Unknown name-order check " + check);
          };
      if (!holds) {
        failures.add(check + " does not hold for '" + query + "': " + describe(query, page));
      }
    }
    return failures;
  }

  private static boolean exactFirst(String query, List<RankedSearchHit> window) {
    return window.stream().noneMatch(hit -> kind(hit, query) == 0)
        || kind(window.get(0), query) == 0;
  }

  private static boolean tiersInOrder(String query, List<RankedSearchHit> page) {
    int worst = -1;
    for (RankedSearchHit hit : page) {
      int kind = kind(hit, query);
      if (kind == 3) {
        continue;
      }
      if (kind < worst) {
        return false;
      }
      worst = kind;
    }
    return true;
  }

  private static boolean columnsLast(String query, List<RankedSearchHit> page) {
    boolean seenColumnOnly = false;
    for (RankedSearchHit hit : page) {
      if (columnOnly(hit)) {
        seenColumnOnly = true;
      } else if (seenColumnOnly && kind(hit, query) < 3) {
        return false;
      }
    }
    return true;
  }

  private static boolean sameCaseFirst(String query, List<RankedSearchHit> page) {
    boolean seenOtherCase = false;
    for (RankedSearchHit hit : page) {
      if (kind(hit, query) != 0) {
        continue;
      }
      if (!sameCase(hit, query)) {
        seenOtherCase = true;
      } else if (seenOtherCase) {
        return false;
      }
    }
    return true;
  }

  private static boolean pathFirst(String query, List<RankedSearchHit> page) {
    if (!query.contains(".")) {
      return true;
    }
    return !page.isEmpty()
        && page.get(0)
            .getUrn()
            .toLowerCase(Locale.ROOT)
            .contains(query.toLowerCase(Locale.ROOT) + ",");
  }

  /** 0 exact match, 1 prefix match, 2 another match on the name, 3 no match on the name. */
  private static int kind(RankedSearchHit hit, String query) {
    String words = words(query);
    String stemmed = singular(query);
    int best = 3;
    String key = keyOnly(hit);
    if (key != null) {
      String last = lastSegment(key);
      if (words(last).equals(words)) {
        return 0;
      }
      String name = singular(last);
      return name.equals(stemmed) || name.startsWith(stemmed + " ") ? 1 : 2;
    }
    for (String value : matched(hit, NAME_FIELDS)) {
      if (words(value).equals(words)) {
        return 0;
      }
      String name = singular(value);
      best = Math.min(best, name.equals(stemmed) || name.startsWith(stemmed + " ") ? 1 : 2);
    }
    return best;
  }

  private static boolean sameCase(RankedSearchHit hit, String query) {
    String key = keyOnly(hit);
    if (key != null) {
      return lastSegment(key).equals(query.trim());
    }
    return matched(hit, NAME_FIELDS).stream().anyMatch(value -> value.trim().equals(query.trim()));
  }

  /**
   * The key of a dataset whose only matched name is its key, which is a dataset with no name
   * aspect. Null for a dataset matched on a name of its own and for every other entity type.
   */
  @Nullable
  private static String keyOnly(RankedSearchHit hit) {
    String urn = hit.getUrn();
    if (!urn.startsWith(DATASET_URN) || urn.indexOf(',') == urn.lastIndexOf(',')) {
      return null;
    }
    String key = urn.substring(urn.indexOf(',') + 1, urn.lastIndexOf(','));
    List<String> names = matched(hit, NAME_FIELDS);
    return !names.isEmpty() && names.stream().allMatch(key::equalsIgnoreCase) ? key : null;
  }

  private static String lastSegment(String key) {
    String[] segments = KEY_SEPARATORS.split(key);
    return segments.length == 0 ? key : segments[segments.length - 1];
  }

  private static boolean columnOnly(RankedSearchHit hit) {
    List<String> fields = hit.getMatchedFields().stream().map(NameOrderChecks::field).toList();
    return !fields.isEmpty() && COLUMN_FIELDS.containsAll(fields);
  }

  /**
   * Values of the matched fields named in {@code fields}. An entry is a field, a space, a value.
   */
  private static List<String> matched(RankedSearchHit hit, Set<String> fields) {
    return hit.getMatchedFields().stream()
        .filter(entry -> fields.contains(field(entry)))
        .map(entry -> entry.contains(" ") ? entry.substring(entry.indexOf(' ') + 1) : "")
        .filter(value -> !value.isEmpty())
        .toList();
  }

  private static String field(String entry) {
    String name = entry.contains(" ") ? entry.substring(0, entry.indexOf(' ')) : entry;
    return name.contains(".") ? name.substring(0, name.indexOf('.')) : name;
  }

  private static String words(String text) {
    return SEPARATORS.matcher(text.toLowerCase(Locale.ROOT)).replaceAll(" ").trim();
  }

  /**
   * The words, each without a plural ending, so {@code pet profiles} starts {@code pet_profile}.
   */
  private static String singular(String text) {
    return Stream.of(words(text).split(" "))
        .map(
            word ->
                word.endsWith("ies") && word.length() > 4
                    ? word.substring(0, word.length() - 3) + "y"
                    : word.endsWith("s") && !word.endsWith("ss") && word.length() > 3
                        ? word.substring(0, word.length() - 1)
                        : word)
        .collect(Collectors.joining(" "));
  }

  private static String describe(String query, List<RankedSearchHit> page) {
    String[] kinds = {"exact", "prefix", "name", "other"};
    return page.stream()
        .map(
            hit ->
                hit.getUrn()
                    + " ["
                    + (columnOnly(hit) ? "column-only" : kinds[kind(hit, query)])
                    + "] "
                    + hit.getMatchedFields())
        .collect(Collectors.joining(" ; "));
  }
}
