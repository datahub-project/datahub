package com.linkedin.metadata.utils;

import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.math.BigDecimal;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Keeps the stored references to entity types the registry doesn't know when an aspect is written.
 *
 * <p>After a rollback, reads drop references to entity types only a newer version registered, so a
 * client that writes back what it read would delete them. Instead, a write keeps every stored
 * reference to such a type that it couldn't have seen, at its stored position, and a client can't
 * delete one: one the request no longer holds is put back, even when the client cleared the list or
 * field that held it. Clearing a field readers did see (e.g. a record shown without its unknown
 * urn) stands, and deletes the references inside it with it. A reference to such a type that the
 * stored aspect doesn't hold is an addition, which the caller rejects; typos stay client errors.
 * Because kept references go back where they were stored, writing back what was read leaves the
 * aspect as stored.
 *
 * <p>A trusted caller that read the aspect as stored can name entity types whose references its
 * write may remove (the retired ones, for the cleanup that deletes them): a stored reference to one
 * of them that the request dropped is not put back. Adding one is still reported.
 */
public final class UnknownReferenceMerger {

  /** For {@link #merge}: a write can remove no stored reference readers didn't see. */
  public static final Predicate<String> NO_REMOVABLE_ENTITY_TYPE = entityType -> false;

  private UnknownReferenceMerger() {}

  /**
   * @param preserved the stored references put back into the request
   * @param added the urns of unknown entity types the request holds that the stored aspect doesn't
   */
  public record MergeResult(int preserved, @Nonnull Set<String> added) {
    public static final MergeResult NONE = new MergeResult(0, Set.of());
  }

  /**
   * Puts the stored references to unknown entity types that {@code request} lacks back into it, in
   * place. Nothing is put back when the request adds such a reference; the caller rejects it.
   *
   * @param stored the stored aspect as written, before any read dropped references; null if none
   * @param countsEntityType of the entity types the registry doesn't know, the ones whose
   *     references are kept and whose additions are reported; {@code entityType -> true} for every
   *     one (see {@link UnknownEntityUrnStripper})
   * @param removableEntityType of the counted entity types, the ones whose stored references the
   *     request may remove: one it dropped isn't put back, though adding one is still reported.
   *     {@link #NO_REMOVABLE_ENTITY_TYPE} unless the request was built from the aspect as stored.
   */
  @Nonnull
  public static MergeResult merge(
      @Nonnull final RecordTemplate request,
      @Nullable final RecordTemplate stored,
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final Predicate<String> countsEntityType,
      @Nonnull final Predicate<String> removableEntityType) {
    final Set<String> storedUnknown =
        stored == null
            ? Set.of()
            : UnknownEntityUrnStripper.unknownUrns(
                stored.data(), stored.schema(), entityRegistry, countsEntityType);
    final Set<String> added =
        new HashSet<>(
            UnknownEntityUrnStripper.unknownUrns(
                request.data(), request.schema(), entityRegistry, countsEntityType));
    added.removeAll(storedUnknown);
    if (!added.isEmpty()) {
      return new MergeResult(0, added);
    }
    if (storedUnknown.isEmpty()) {
      return MergeResult.NONE;
    }
    final Merge merge =
        new Merge(
            entityRegistry,
            countsEntityType.and(removableEntityType.negate()),
            countsEntityType.and(removableEntityType));
    merge.merge(request.data(), stored.data(), request.schema());
    return new MergeResult(merge.preserved, Set.of());
  }

  /**
   * The index of the first request element equal in value to {@code element}, or -1. The stored row
   * is parsed from JSON and the request may have been rebuilt (e.g. by a patch template), so the
   * same number can be an Integer on one side and a Long on the other; {@code equals} would treat
   * them as different and keep a hidden element twice.
   */
  private static int indexOfValue(@Nonnull final DataList request, @Nonnull final Object element) {
    for (int i = 0; i < request.size(); i++) {
      if (sameValue(request.get(i), element)) {
        return i;
      }
    }
    return -1;
  }

  static boolean sameValue(@Nullable final Object a, @Nullable final Object b) {
    if (a instanceof Number x && b instanceof Number y) {
      if (!Double.isFinite(x.doubleValue()) || !Double.isFinite(y.doubleValue())) {
        return Double.compare(x.doubleValue(), y.doubleValue()) == 0;
      }
      return new BigDecimal(x.toString()).compareTo(new BigDecimal(y.toString())) == 0;
    }
    if (a instanceof DataMap x && b instanceof DataMap y) {
      if (!x.keySet().equals(y.keySet())) {
        return false;
      }
      for (Map.Entry<String, Object> entry : x.entrySet()) {
        if (!sameValue(entry.getValue(), y.get(entry.getKey()))) {
          return false;
        }
      }
      return true;
    }
    if (a instanceof DataList x && b instanceof DataList y) {
      if (x.size() != y.size()) {
        return false;
      }
      for (int i = 0; i < x.size(); i++) {
        if (!sameValue(x.get(i), y.get(i))) {
          return false;
        }
      }
      return true;
    }
    return Objects.equals(a, b);
  }

  /**
   * A hash of {@code value} that agrees with {@link #sameValue}: values it finds equal hash equal.
   */
  static int sameValueHash(@Nullable final Object value) {
    if (value instanceof Number number) {
      if (!Double.isFinite(number.doubleValue())) {
        return Double.hashCode(number.doubleValue());
      }
      return new BigDecimal(number.toString()).stripTrailingZeros().hashCode();
    }
    if (value instanceof DataMap map) {
      int hash = 0;
      for (Map.Entry<String, Object> entry : map.entrySet()) {
        hash += entry.getKey().hashCode() ^ sameValueHash(entry.getValue());
      }
      return hash;
    }
    if (value instanceof DataList list) {
      int hash = 1;
      for (Object element : list) {
        hash = 31 * hash + sameValueHash(element);
      }
      return hash;
    }
    return Objects.hashCode(value);
  }

  private static final class Merge {
    private final EntityRegistry entityRegistry;

    /** The entity types whose stored references are put back. */
    private final Predicate<String> countsEntityType;

    /** The entity types whose stored references the request may remove. */
    private final Predicate<String> removableEntityType;

    private int preserved;

    private Merge(
        @Nonnull final EntityRegistry entityRegistry,
        @Nonnull final Predicate<String> countsEntityType,
        @Nonnull final Predicate<String> removableEntityType) {
      this.entityRegistry = entityRegistry;
      this.countsEntityType = countsEntityType;
      this.removableEntityType = removableEntityType;
    }

    /**
     * Puts the unknown references of {@code stored} that {@code request} lacks into it. Containers
     * are changed in place; the result is the value to hold where {@code request} was.
     */
    @Nullable
    private Object merge(
        @Nullable final Object request, @Nonnull final Object stored, @Nonnull DataSchema schema) {
      if (UnknownEntityUrnStripper.unknownUrns(stored, schema, entityRegistry, countsEntityType)
          .isEmpty()) {
        return request;
      }
      while (schema instanceof TyperefDataSchema typeref && !typeref.getName().endsWith("Urn")) {
        schema = typeref.getRef();
      }
      if (request == null) {
        // The client cleared what held them: keep only what it couldn't see. A list or map comes
        // back only if it held such elements, and anything else only if readers never saw it
        // (e.g. a record whose required urn is of an unknown type); clearing what they saw stands.
        if (schema instanceof ArrayDataSchema) {
          final DataList kept = (DataList) merge(new DataList(), stored, schema);
          return kept.isEmpty() ? null : kept;
        }
        if (schema instanceof MapDataSchema) {
          final DataMap kept = (DataMap) merge(new DataMap(), stored, schema);
          return kept.isEmpty() ? null : kept;
        }
        if (!UnknownEntityUrnStripper.wouldRemove(
            stored, schema, entityRegistry, countsEntityType)) {
          return null;
        }
        preserved++;
        return UnknownEntityUrnStripper.copyOf(stored);
      }
      if (schema instanceof RecordDataSchema record
          && request instanceof DataMap requestMap
          && stored instanceof DataMap storedMap) {
        for (RecordDataSchema.Field field : record.getFields()) {
          final Object storedField = storedMap.get(field.getName());
          if (storedField == null) {
            continue;
          }
          final Object requestField = requestMap.get(field.getName());
          final Object merged = merge(requestField, storedField, field.getType());
          if (merged != requestField) {
            requestMap.put(field.getName(), merged);
          }
        }
        return request;
      }
      if (schema instanceof ArrayDataSchema array
          && request instanceof DataList requestList
          && stored instanceof DataList storedList) {
        mergeList(requestList, storedList, array.getItems());
        return request;
      }
      if (schema instanceof MapDataSchema map
          && request instanceof DataMap requestMap
          && stored instanceof DataMap storedMap) {
        mergeMap(requestMap, storedMap, map.getValues());
        return request;
      }
      if (schema instanceof UnionDataSchema union
          && request instanceof DataMap requestMember
          && stored instanceof DataMap storedMember) {
        for (Map.Entry<String, Object> entry : storedMember.entrySet()) {
          final DataSchema memberSchema = union.getTypeByMemberKey(entry.getKey());
          if (memberSchema != null && requestMember.containsKey(entry.getKey())) {
            final Object merged =
                merge(requestMember.get(entry.getKey()), entry.getValue(), memberSchema);
            requestMember.put(entry.getKey(), merged);
          }
        }
      }
      // A value the client replaced (e.g. a required urn it could see) stays as the client set it.
      return request;
    }

    private void mergeList(
        @Nonnull final DataList request,
        @Nonnull final DataList stored,
        @Nonnull final DataSchema items) {
      for (int i = 0; i < stored.size(); i++) {
        final Object element = stored.get(i);
        if (UnknownEntityUrnStripper.unknownUrns(element, items, entityRegistry, countsEntityType)
            .isEmpty()) {
          continue;
        }
        if (UnknownEntityUrnStripper.wouldRemove(
            element, items, entityRegistry, countsEntityType)) {
          // Readers never saw it, so the client can't have meant to remove it: put it back at its
          // stored position.
          if (indexOfValue(request, element) < 0
              && !holdsWithoutRemovable(request, element, items)) {
            request.add(Math.min(i, request.size()), UnknownEntityUrnStripper.copyOf(element));
            preserved++;
          }
        } else {
          // Readers saw it without its unknown references; if the client kept it, keep them too.
          final Object seen =
              UnknownEntityUrnStripper.strippedCopy(
                  element, items, entityRegistry, countsEntityType);
          int index = indexOfValue(request, seen);
          if (index < 0) {
            // The client may have edited fields of the element it saw (e.g. an owner's type).
            index = indexBySeenUrns(request, stored, seen, items);
          }
          if (index >= 0) {
            request.set(index, merge(request.get(index), element, items));
          }
        }
      }
    }

    /**
     * Whether the request holds a stored element as it is without its references to removable
     * entity types: a caller that read the element as stored removed only those from it, so it is
     * the same element and putting the stored one back would hold it twice.
     */
    private boolean holdsWithoutRemovable(
        @Nonnull final DataList request,
        @Nonnull final Object element,
        @Nonnull final DataSchema items) {
      return !UnknownEntityUrnStripper.unknownUrns(
                  element, items, entityRegistry, removableEntityType)
              .isEmpty()
          && indexOfValue(
                  request,
                  UnknownEntityUrnStripper.strippedCopy(
                      element, items, entityRegistry, removableEntityType))
              >= 0;
    }

    /**
     * The index of the request element holding exactly the urns readers saw in a stored element, or
     * -1 unless that stored element and that request element are the only ones holding them.
     */
    private int indexBySeenUrns(
        @Nonnull final DataList request,
        @Nonnull final DataList stored,
        @Nonnull final Object seen,
        @Nonnull final DataSchema items) {
      final Set<String> seenUrns =
          UnknownEntityUrnStripper.urns(seen, items, entityRegistry, countsEntityType);
      if (seenUrns.isEmpty()) {
        return -1;
      }
      int storedHolding = 0;
      for (Object other : stored) {
        final Object otherSeen =
            UnknownEntityUrnStripper.strippedCopy(other, items, entityRegistry, countsEntityType);
        if (seenUrns.equals(
            UnknownEntityUrnStripper.urns(otherSeen, items, entityRegistry, countsEntityType))) {
          storedHolding++;
        }
      }
      if (storedHolding != 1) {
        return -1;
      }
      int index = -1;
      for (int i = 0; i < request.size(); i++) {
        if (seenUrns.equals(
            UnknownEntityUrnStripper.urns(
                request.get(i), items, entityRegistry, countsEntityType))) {
          if (index >= 0) {
            return -1;
          }
          index = i;
        }
      }
      return index;
    }

    private void mergeMap(
        @Nonnull final DataMap request,
        @Nonnull final DataMap stored,
        @Nonnull final DataSchema values) {
      for (Map.Entry<String, Object> entry : stored.entrySet()) {
        final Object value = entry.getValue();
        if (UnknownEntityUrnStripper.unknownUrns(value, values, entityRegistry, countsEntityType)
            .isEmpty()) {
          continue;
        }
        if (UnknownEntityUrnStripper.wouldRemove(value, values, entityRegistry, countsEntityType)) {
          if (!request.containsKey(entry.getKey())) {
            request.put(entry.getKey(), UnknownEntityUrnStripper.copyOf(value));
            preserved++;
          }
        } else if (request.containsKey(entry.getKey())) {
          request.put(entry.getKey(), merge(request.get(entry.getKey()), value, values));
        }
      }
    }
  }
}
