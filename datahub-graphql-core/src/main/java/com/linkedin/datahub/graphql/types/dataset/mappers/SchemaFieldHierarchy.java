package com.linkedin.datahub.graphql.types.dataset.mappers;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Derives the nested-field tree of a schema from its field paths (field path spec v2).
 *
 * <p>Ports getParentPath, getDottedNameParentPath, groupByFieldPath and countSchemaFields from
 * datahub-web-react/src/app/entityV2/dataset/profile/schema/utils/utils.ts so the API and the
 * schema table agree. Change both together.
 */
public final class SchemaFieldHierarchy {

  /** Splits on '.' but never inside a bracket annotation such as [version=2.0]. */
  private static final Pattern TOKEN = Pattern.compile("\\[[^\\]]*\\]|[^.]+");

  private static final String UNION_TOKEN = "[type=union]";
  private static final String KEY_SCHEMA_PREFIX = "[key=True].";

  /**
   * @param parentFieldPath the nearest parent present in the schema, null for a top-level field
   * @param depth 0 for a top-level field, parent's depth + 1 otherwise
   * @param name the field's own name, the last name token of its path
   */
  public record Entry(@Nullable String parentFieldPath, int depth, @Nonnull String name) {}

  /**
   * @param entries keyed by field path
   * @param topLevelFieldCount top-level fields of the value schema, or of the key schema when there
   *     is no value schema (as the schema table shows by default)
   */
  public record Result(@Nonnull Map<String, Entry> entries, int topLevelFieldCount) {}

  private SchemaFieldHierarchy() {}

  /**
   * @param fieldPaths non-empty paths in schema order; a parent must come before its children to be
   *     linked, as in the schema table. With duplicate paths the first one wins.
   */
  @Nonnull
  public static Result compute(@Nonnull List<String> fieldPaths) {
    final boolean hasValueSchema =
        fieldPaths.stream().anyMatch(path -> !path.contains(KEY_SCHEMA_PREFIX));
    final Map<String, Entry> entries = new HashMap<>();
    int topLevelFieldCount = 0;
    for (String path : fieldPaths) {
      if (entries.containsKey(path)) {
        continue;
      }
      final List<String> tokens = tokenize(path);
      String parentPath = getParentPath(tokens);
      Entry parent = parentPath == null ? null : entries.get(parentPath);
      String name = getName(tokens, path);
      final int nameStart = lastNameRunStart(tokens);
      if (parent == null && nameStart > 0 && nameStart < tokens.size()) {
        // A v2 name can itself contain dots (`a.b`): its name is every token after the last
        // [type=...] token, and its parent is the path before that run of type tokens.
        name = String.join(".", tokens.subList(nameStart, tokens.size()));
        int typeStart = nameStart;
        while (typeStart > 0 && tokens.get(typeStart - 1).startsWith("[")) {
          typeStart--;
        }
        parentPath = typeStart == 0 ? null : String.join(".", tokens.subList(0, typeStart));
        parent = parentPath == null ? null : entries.get(parentPath);
      }
      final Entry entry =
          parent == null
              ? new Entry(null, 0, name)
              : new Entry(parentPath, parent.depth() + 1, name);
      entries.put(path, entry);
      final boolean shown = path.contains(KEY_SCHEMA_PREFIX) != hasValueSchema;
      if (entry.parentFieldPath() == null && shown) {
        topLevelFieldCount++;
      }
    }
    return new Result(entries, topLevelFieldCount);
  }

  @Nullable
  static String getParentPath(@Nonnull String fieldPath) {
    return getParentPath(tokenize(fieldPath));
  }

  @Nullable
  private static String getParentPath(@Nonnull List<String> tokens) {
    final int n = tokens.size();
    if (n >= 3 && UNION_TOKEN.equals(tokens.get(n - 3))) {
      // A union variant's parent drops the variant label (the penultimate token).
      final List<String> parentTokens = new ArrayList<>(tokens);
      parentTokens.remove(n - 2);
      return String.join(".", parentTokens);
    }
    // For structs, arrays and maps: the rightmost name token to the left of the leaf.
    for (int i = n - 2; i >= 0; i--) {
      if (!tokens.get(i).startsWith("[")) {
        return String.join(".", tokens.subList(0, i + 1));
      }
    }
    return null;
  }

  /** Index after the last bracket token, or 0 when the path has none (a v1 path). */
  private static int lastNameRunStart(@Nonnull List<String> tokens) {
    for (int i = tokens.size() - 1; i >= 0; i--) {
      if (tokens.get(i).startsWith("[")) {
        return i + 1;
      }
    }
    return 0;
  }

  @Nonnull
  private static String getName(@Nonnull List<String> tokens, @Nonnull String fieldPath) {
    for (int i = tokens.size() - 1; i >= 0; i--) {
      if (!tokens.get(i).startsWith("[")) {
        return tokens.get(i);
      }
    }
    return fieldPath;
  }

  @Nonnull
  private static List<String> tokenize(@Nonnull String fieldPath) {
    final List<String> tokens = new ArrayList<>();
    final Matcher matcher = TOKEN.matcher(fieldPath);
    while (matcher.find()) {
      tokens.add(matcher.group());
    }
    return tokens;
  }
}
