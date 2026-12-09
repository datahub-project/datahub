package com.linkedin.metadata.entity.versioning.snapshot;

import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Finds and replaces URN references in an aspect, following its schema: only values typed as a
 * {@code *Urn} typeref count (including the plain {@code Urn} typeref, whose name also ends in
 * "Urn"), so free text that happens to look like a URN (custom properties, descriptions) is never
 * touched. Every field of every record, array, map value and union member is visited, not only
 * those annotated as relationships. Array items a rewrite made equal are collapsed. Only values are
 * rewritten: a URN used as a map key is left as it is.
 */
final class UrnReferenceRewriter {

  private UrnReferenceRewriter() {}

  /**
   * Adds every URN the value references to {@code out}.
   *
   * @param value an aspect's data, or any value inside it
   * @param schema the value's schema
   * @param out receives the referenced URNs, as strings
   */
  static void collect(
      @Nullable Object value, @Nonnull DataSchema schema, @Nonnull Set<String> out) {
    walk(value, schema, out, null);
  }

  /**
   * Replaces, in place, every URN reference that is a key of {@code rewrites}.
   *
   * @param value an aspect's data, or any value inside it; changed in place
   * @param schema the value's schema
   * @param rewrites old URN string to new URN string
   */
  static void rewrite(
      @Nullable Object value, @Nonnull DataSchema schema, @Nonnull Map<String, String> rewrites) {
    walk(value, schema, null, rewrites);
  }

  /**
   * Returns the replacement for {@code value} when it is a URN to rewrite, else null. Containers
   * are walked in place.
   */
  @Nullable
  private static Object walk(
      @Nullable Object value,
      @Nonnull DataSchema schema,
      @Nullable Set<String> collect,
      @Nullable Map<String, String> rewrites) {
    if (value == null) {
      return null;
    }
    if (schema instanceof TyperefDataSchema typeref) {
      if (typeref.getName().endsWith("Urn") && value instanceof String urn) {
        if (collect != null) {
          collect.add(urn);
        }
        return rewrites != null ? rewrites.get(urn) : null;
      }
      return walk(value, typeref.getRef(), collect, rewrites);
    }
    if (schema instanceof RecordDataSchema record && value instanceof DataMap map) {
      for (RecordDataSchema.Field field : record.getFields()) {
        Object replacement = walk(map.get(field.getName()), field.getType(), collect, rewrites);
        if (replacement != null) {
          map.put(field.getName(), replacement);
        }
      }
      return null;
    }
    if (schema instanceof ArrayDataSchema array && value instanceof DataList list) {
      final Map<Integer, Object> replaced = new HashMap<>();
      for (int i = 0; i < list.size(); i++) {
        final Object original = list.get(i);
        Object replacement = walk(original, array.getItems(), collect, rewrites);
        if (replacement != null) {
          list.set(i, replacement);
          replaced.put(i, original);
        }
      }
      if (!replaced.isEmpty()) {
        dropRewrittenDuplicates(list, replaced);
      }
      return null;
    }
    if (schema instanceof MapDataSchema mapSchema && value instanceof DataMap map) {
      for (String key : new ArrayList<>(map.keySet())) {
        Object replacement = walk(map.get(key), mapSchema.getValues(), collect, rewrites);
        if (replacement != null) {
          map.put(key, replacement);
        }
      }
      return null;
    }
    if (schema instanceof UnionDataSchema union && value instanceof DataMap member) {
      for (String key : new ArrayList<>(member.keySet())) {
        DataSchema memberSchema = union.getTypeByMemberKey(key);
        if (memberSchema == null) {
          continue;
        }
        Object replacement = walk(member.get(key), memberSchema, collect, rewrites);
        if (replacement != null) {
          member.put(key, replacement);
        }
      }
    }
    return null;
  }

  /**
   * Two references may now name the same snapshot (e.g. a column of HEAD and of its snapshot).
   * Drops a rewritten item equal to an item that was not rewritten, or to an earlier rewritten one
   * that came from a different original; duplicates the aspect already had are kept as they were,
   * so {@code [A, A]} with {@code A -> B} stays {@code [B, B]}.
   *
   * @param replaced index of each rewritten item to its value before the rewrite
   */
  private static void dropRewrittenDuplicates(
      @Nonnull DataList list, @Nonnull Map<Integer, Object> replaced) {
    final Set<Object> untouched = new HashSet<>();
    for (int i = 0; i < list.size(); i++) {
      if (!replaced.containsKey(i)) {
        untouched.add(list.get(i));
      }
    }
    final Map<Object, Object> keptRewriteOrigins = new HashMap<>();
    final List<Object> kept = new ArrayList<>(list.size());
    for (int i = 0; i < list.size(); i++) {
      final Object item = list.get(i);
      if (!replaced.containsKey(i)) {
        kept.add(item);
        continue;
      }
      if (untouched.contains(item)) {
        continue;
      }
      final Object original = replaced.get(i);
      final Object firstOrigin = keptRewriteOrigins.putIfAbsent(item, original);
      if (firstOrigin == null || firstOrigin.equals(original)) {
        kept.add(item);
      }
    }
    if (kept.size() != list.size()) {
      list.clear();
      list.addAll(kept);
    }
  }
}
