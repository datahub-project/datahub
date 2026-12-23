package com.linkedin.metadata.utils;

import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import com.linkedin.data.template.RecordTemplate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Keeps the fields of a stored aspect that this version's schema doesn't define when the aspect is
 * written.
 *
 * <p>After a rollback, a write validates the aspect against this version's schema, which drops the
 * fields only a newer version defines: a patch or a read-modify-write would delete them, though the
 * client never saw them. Instead, a write puts back each such field it lacks, where the stored
 * aspect held it. Only fields the schema doesn't define come back, so a client can still change or
 * clear anything it can see; clearing a record that held such fields clears them too. A newer
 * client can't change or clear those fields through this version: its values for them are dropped
 * like any field the schema doesn't define, and the stored values stay.
 *
 * <p>An element of an array is matched to a stored element by the fields this version defines; it
 * gets the stored element's unknown fields back only if those are equal. An element the write
 * changed loses them, since positions shift when elements are added or removed. Among stored
 * elements equal to it, the one at its own position is taken first, then the first in stored order.
 *
 * <p>An audit or time stamp, or a metadata attribution, describes one event, so it keeps the stored
 * one's unknown fields only if it is the same: a write that sets a new one keeps none of the old
 * one's.
 */
public final class UnknownFieldMerger {

  private static final Set<String> STAMPS =
      Set.of(
          "com.linkedin.common.AuditStamp",
          "com.linkedin.common.TimeStamp",
          "com.linkedin.common.MetadataAttribution");

  private UnknownFieldMerger() {}

  /**
   * Puts the fields of {@code stored} that the schema doesn't define, and that {@code request}
   * lacks, into {@code request}, in place.
   *
   * <p>Validation drops such fields from what a client sends, so any the request holds were put
   * back by an earlier merge of the same request: a write retried after another writer stored a new
   * row. They are removed first, so the request gets the latest row's fields.
   *
   * @param stored the stored aspect as written, before validation dropped fields; null if none
   * @return how many fields were put back
   */
  public static int merge(
      @Nonnull final RecordTemplate request, @Nullable final RecordTemplate stored) {
    // Most writes have nothing to remove or keep: read-only walks instead of copies.
    if (holdsUnknownFields(request.data(), request.schema())) {
      removeUnknownFields(request.data(), request.schema());
    }
    if (stored == null || !holdsUnknownFields(stored.data(), request.schema())) {
      return 0;
    }
    return mergeValue(request.data(), stored.data(), request.schema());
  }

  /** Removes, in place and at any depth, the record fields {@code schema} doesn't define. */
  private static void removeUnknownFields(
      @Nullable final Object value, @Nonnull DataSchema schema) {
    schema = schema.getDereferencedDataSchema();
    if (schema instanceof RecordDataSchema record && value instanceof DataMap map) {
      final List<String> unknown = new ArrayList<>();
      for (String key : map.keySet()) {
        if (record.getField(key) == null) {
          unknown.add(key);
        }
      }
      unknown.forEach(map::remove);
      for (RecordDataSchema.Field field : record.getFields()) {
        removeUnknownFields(map.get(field.getName()), field.getType());
      }
    } else if (schema instanceof UnionDataSchema union && value instanceof DataMap member) {
      for (Map.Entry<String, Object> entry : member.entrySet()) {
        final DataSchema memberSchema = union.getTypeByMemberKey(entry.getKey());
        if (memberSchema != null) {
          removeUnknownFields(entry.getValue(), memberSchema);
        }
      }
    } else if (schema instanceof ArrayDataSchema array && value instanceof DataList list) {
      for (Object element : list) {
        removeUnknownFields(element, array.getItems());
      }
    } else if (schema instanceof MapDataSchema map && value instanceof DataMap values) {
      for (Object element : values.values()) {
        removeUnknownFields(element, map.getValues());
      }
    }
  }

  private static int mergeValue(
      @Nullable final Object request, @Nullable final Object stored, @Nonnull DataSchema schema) {
    schema = schema.getDereferencedDataSchema();
    if (schema instanceof RecordDataSchema record
        && request instanceof DataMap requestMap
        && stored instanceof DataMap storedMap) {
      if (STAMPS.contains(record.getFullName())
          && !UnknownReferenceMerger.sameValue(
              known(requestMap, record), known(storedMap, record))) {
        return 0;
      }
      return mergeRecord(requestMap, storedMap, record);
    }
    if (schema instanceof UnionDataSchema union
        && request instanceof DataMap requestMember
        && stored instanceof DataMap storedMember
        && requestMember.size() == 1
        && requestMember.keySet().equals(storedMember.keySet())) {
      final String key = requestMember.keySet().iterator().next();
      final DataSchema memberSchema = union.getTypeByMemberKey(key);
      return memberSchema == null
          ? 0
          : mergeValue(requestMember.get(key), storedMember.get(key), memberSchema);
    }
    if (schema instanceof ArrayDataSchema array
        && request instanceof DataList requestList
        && stored instanceof DataList storedList) {
      return mergeList(requestList, storedList, array.getItems());
    }
    if (schema instanceof MapDataSchema map
        && request instanceof DataMap requestMap
        && stored instanceof DataMap storedMap) {
      int kept = 0;
      for (Map.Entry<String, Object> entry : requestMap.entrySet()) {
        kept += mergeValue(entry.getValue(), storedMap.get(entry.getKey()), map.getValues());
      }
      return kept;
    }
    return 0;
  }

  private static int mergeRecord(
      @Nonnull final DataMap request,
      @Nonnull final DataMap stored,
      @Nonnull final RecordDataSchema schema) {
    int kept = 0;
    for (Map.Entry<String, Object> entry : stored.entrySet()) {
      if (schema.getField(entry.getKey()) == null && !request.containsKey(entry.getKey())) {
        request.put(entry.getKey(), UnknownEntityUrnStripper.copyOf(entry.getValue()));
        kept++;
      }
    }
    for (RecordDataSchema.Field field : schema.getFields()) {
      final Object requestField = request.get(field.getName());
      final Object storedField = stored.get(field.getName());
      if (requestField != null && storedField != null) {
        kept += mergeValue(requestField, storedField, field.getType());
      }
    }
    return kept;
  }

  private static int mergeList(
      @Nonnull final DataList request,
      @Nonnull final DataList stored,
      @Nonnull final DataSchema items) {
    if (!holdsFields(items)) {
      return 0;
    }
    // Only stored elements holding unknown fields have anything to give. Each gets a copy of its
    // known content; null marks an element with nothing to give, or one already matched.
    final Object[] candidates = new Object[stored.size()];
    int remaining = 0;
    for (int i = 0; i < stored.size(); i++) {
      if (holdsUnknownFields(stored.get(i), items)) {
        candidates[i] = known(stored.get(i), items);
        remaining++;
      }
    }
    // Built on the first element not found at its own position: candidates by the hash of their
    // known content, each hash's candidates chained in stored order.
    Map<Integer, Integer> firstByHash = null;
    int[] nextWithHash = null;
    int kept = 0;
    for (int i = 0; i < request.size() && remaining > 0; i++) {
      final Object element = request.get(i);
      final Object seen = known(element, items);
      int match = -1;
      if (i < candidates.length
          && candidates[i] != null
          && UnknownReferenceMerger.sameValue(seen, candidates[i])) {
        match = i;
      } else {
        if (firstByHash == null) {
          firstByHash = new HashMap<>((int) (remaining / 0.75f) + 1);
          nextWithHash = new int[candidates.length];
          for (int j = candidates.length - 1; j >= 0; j--) {
            if (candidates[j] != null) {
              final Integer next =
                  firstByHash.put(UnknownReferenceMerger.sameValueHash(candidates[j]), j);
              nextWithHash[j] = next == null ? -1 : next;
            }
          }
        }
        final Integer first = firstByHash.get(UnknownReferenceMerger.sameValueHash(seen));
        for (int j = first == null ? -1 : first; j >= 0; j = nextWithHash[j]) {
          if (candidates[j] != null && UnknownReferenceMerger.sameValue(seen, candidates[j])) {
            match = j;
            break;
          }
        }
      }
      if (match >= 0) {
        kept += mergeValue(element, stored.get(match), items);
        candidates[match] = null;
        remaining--;
      }
    }
    return kept;
  }

  /** Whether {@code value} holds, at any depth, a record field {@code schema} doesn't define. */
  private static boolean holdsUnknownFields(
      @Nullable final Object value, @Nonnull DataSchema schema) {
    schema = schema.getDereferencedDataSchema();
    if (schema instanceof RecordDataSchema record && value instanceof DataMap map) {
      for (Map.Entry<String, Object> entry : map.entrySet()) {
        final RecordDataSchema.Field field = record.getField(entry.getKey());
        if (field == null || holdsUnknownFields(entry.getValue(), field.getType())) {
          return true;
        }
      }
      return false;
    }
    if (schema instanceof UnionDataSchema union && value instanceof DataMap member) {
      for (Map.Entry<String, Object> entry : member.entrySet()) {
        final DataSchema memberSchema = union.getTypeByMemberKey(entry.getKey());
        if (memberSchema != null && holdsUnknownFields(entry.getValue(), memberSchema)) {
          return true;
        }
      }
      return false;
    }
    if (schema instanceof ArrayDataSchema array && value instanceof DataList list) {
      for (Object element : list) {
        if (holdsUnknownFields(element, array.getItems())) {
          return true;
        }
      }
      return false;
    }
    if (schema instanceof MapDataSchema map && value instanceof DataMap values) {
      for (Object element : values.values()) {
        if (holdsUnknownFields(element, map.getValues())) {
          return true;
        }
      }
    }
    return false;
  }

  /** Whether values of {@code schema} can hold record fields. */
  private static boolean holdsFields(@Nonnull final DataSchema schema) {
    final DataSchema.Type type = schema.getDereferencedType();
    return type == DataSchema.Type.RECORD
        || type == DataSchema.Type.UNION
        || type == DataSchema.Type.ARRAY
        || type == DataSchema.Type.MAP;
  }

  /** A copy of {@code value} holding only the fields {@code schema} defines. */
  @Nullable
  private static Object known(@Nullable final Object value, @Nonnull DataSchema schema) {
    schema = schema.getDereferencedDataSchema();
    if (schema instanceof RecordDataSchema record && value instanceof DataMap map) {
      final DataMap copy = new DataMap();
      for (RecordDataSchema.Field field : record.getFields()) {
        if (map.containsKey(field.getName())) {
          copy.put(field.getName(), known(map.get(field.getName()), field.getType()));
        }
      }
      return copy;
    }
    if (schema instanceof UnionDataSchema union && value instanceof DataMap member) {
      final DataMap copy = new DataMap();
      for (Map.Entry<String, Object> entry : member.entrySet()) {
        final DataSchema memberSchema = union.getTypeByMemberKey(entry.getKey());
        copy.put(
            entry.getKey(),
            memberSchema == null ? entry.getValue() : known(entry.getValue(), memberSchema));
      }
      return copy;
    }
    if (schema instanceof ArrayDataSchema array && value instanceof DataList list) {
      final DataList copy = new DataList();
      for (Object element : list) {
        copy.add(known(element, array.getItems()));
      }
      return copy;
    }
    if (schema instanceof MapDataSchema map && value instanceof DataMap values) {
      final DataMap copy = new DataMap();
      for (Map.Entry<String, Object> entry : values.entrySet()) {
        copy.put(entry.getKey(), known(entry.getValue(), map.getValues()));
      }
      return copy;
    }
    return value;
  }
}
