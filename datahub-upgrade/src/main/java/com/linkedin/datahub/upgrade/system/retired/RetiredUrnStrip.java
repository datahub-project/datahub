package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Removes the urns of a retired entity type from given paths of a stored aspect, the way a normal
 * hard delete removes a reference to the entity it deletes:
 *
 * <ul>
 *   <li>a urn in a list goes with its list element: the urn itself, or the record in the list that
 *       holds it in a required field, such as an owner;
 *   <li>a urn in an optional field unsets the field;
 *   <li>a urn in a required field goes with the nearest optional field or list element above it.
 * </ul>
 *
 * <p>Where the urn and every field above it are required, nothing in the aspect can go: only
 * deleting the aspect removes the reference. {@link #removalAt} tells these cases apart from the
 * schema alone, so a place can decide its level before it edits anything.
 *
 * <p>A urn is of the type when its entity type is the retired type, ignoring case. A value that
 * isn't a urn is left alone. A list may be left empty: the place decides, field by field, whether
 * an empty list there narrows the record or widens it.
 */
public final class RetiredUrnStrip {

  /** What removing a urn at a path takes out of the aspect. */
  public enum Removal {
    /** The list element, or map entry, that holds the urn. */
    ELEMENT,
    /** The nearest optional field at or above the urn. */
    OPTIONAL_FIELD,
    /** Nothing: the urn and every field above it are required. */
    NONE
  }

  private enum Signal {
    /** Nothing of the type was there. */
    NONE,
    /** Something below was removed. */
    CHANGED,
    /** This value must go, and its container decides how. */
    REMOVE
  }

  /** Why a place leaves a referrer that holds a urn nesting one of the type. */
  public static final String NESTED_REASON =
      "it holds a urn that nests a urn of the retired type, such as a schema field of it, which"
          + " the cleanup doesn't remove";

  private static final String URN_PREFIX = "urn:li:";

  private RetiredUrnStrip() {}

  /**
   * The edit that removes the urns of {@code entityType} at {@code paths}.
   *
   * @param paths path specs, as {@link PathSpec#toString()} writes them
   * @throws IllegalStateException from the edit, if a urn of the type sits at a path where only
   *     deleting the aspect could remove it ({@link Removal#NONE}); the aspect is left unchanged
   */
  @Nonnull
  public static RetiredReferenceRemover.Edit edit(
      @Nonnull final String entityType, @Nonnull final Collection<String> paths) {
    final List<List<String>> components = paths.stream().map(RetiredUrnStrip::components).toList();
    return stored -> {
      for (List<String> path : components) {
        if (removalAt(stored.schema(), path) == Removal.NONE
            && !urnsOfType(stored, path, entityType).isEmpty()) {
          throw new IllegalStateException(
              "A urn of "
                  + entityType
                  + " at "
                  + String.join("/", path)
                  + " can only go with the whole aspect");
        }
      }
      boolean changed = false;
      for (List<String> path : components) {
        changed |= strip(stored.data(), stored.schema(), path, 0, entityType) != Signal.NONE;
      }
      return changed;
    };
  }

  /** What removing a urn at {@code path} of an aspect with {@code schema} takes out. */
  @Nonnull
  public static Removal removalAt(
      @Nonnull final DataSchema schema, @Nonnull final List<String> path) {
    Removal deepest = Removal.NONE;
    DataSchema current = schema;
    for (String component : path) {
      final DataSchema dereferenced = current.getDereferencedDataSchema();
      if (PathSpec.WILDCARD.equals(component)) {
        if (dereferenced instanceof ArrayDataSchema array) {
          deepest = Removal.ELEMENT;
          current = array.getItems();
        } else if (dereferenced instanceof MapDataSchema map) {
          deepest = Removal.ELEMENT;
          current = map.getValues();
        } else {
          return Removal.NONE;
        }
      } else if (dereferenced instanceof RecordDataSchema record) {
        final RecordDataSchema.Field field = record.getField(component);
        if (field == null) {
          return Removal.NONE;
        }
        if (field.getOptional()) {
          deepest = Removal.OPTIONAL_FIELD;
        }
        current = field.getType();
      } else if (dereferenced instanceof UnionDataSchema union) {
        final DataSchema member = union.getTypeByMemberKey(component);
        if (member == null) {
          return Removal.NONE;
        }
        current = member;
      } else {
        return Removal.NONE;
      }
    }
    return deepest;
  }

  /** Each urn of {@code entityType} at {@code path} of {@code stored}, as stored. */
  @Nonnull
  public static List<String> urnsOfType(
      @Nonnull final RecordTemplate stored,
      @Nonnull final List<String> path,
      @Nonnull final String entityType) {
    final List<String> values = new ArrayList<>();
    collect(stored.data(), path, 0, values);
    return values.stream().filter(value -> isOfType(value, entityType)).toList();
  }

  /**
   * Each urn at {@code path} of {@code stored}, as stored, that isn't of {@code entityType} but
   * nests a urn of it in its key, such as {@code urn:li:schemaField:(urn:li:<type>:x,col)}.
   */
  @Nonnull
  public static List<String> urnsNesting(
      @Nonnull final EntityRegistry registry,
      @Nonnull final RecordTemplate stored,
      @Nonnull final List<String> path,
      @Nonnull final String entityType) {
    final List<String> values = new ArrayList<>();
    collect(stored.data(), path, 0, values);
    return values.stream().filter(value -> nestsUrnOf(registry, value, entityType)).toList();
  }

  /**
   * Whether {@code value} is a urn of another type whose key nests a urn of {@code entityType}, at
   * any depth. Writes reject such a urn as they reject a urn of the type, and this strip leaves it.
   */
  public static boolean nestsUrnOf(
      @Nonnull final EntityRegistry registry,
      @Nonnull final String value,
      @Nonnull final String entityType) {
    // Only a urn that holds a second urn can nest one; most values are left without parsing.
    if (!value.startsWith(URN_PREFIX) || value.indexOf(URN_PREFIX, URN_PREFIX.length()) < 0) {
      return false;
    }
    try {
      final Urn urn = Urn.createFromString(value);
      return !urn.getEntityType().equalsIgnoreCase(entityType)
          && RegistryKnowledge.nestedUnknownEntityType(
                  registry, urn, nested -> nested.equalsIgnoreCase(entityType))
              .isPresent();
    } catch (URISyntaxException | RuntimeException e) {
      return false;
    }
  }

  /** The components of a path spec as {@link PathSpec#toString()} writes it. */
  @Nonnull
  public static List<String> components(@Nonnull final String path) {
    return Arrays.stream(path.split("/")).filter(component -> !component.isEmpty()).toList();
  }

  /** Whether {@code value} is a urn whose entity type is {@code entityType}, ignoring case. */
  public static boolean isOfType(@Nonnull final String value, @Nonnull final String entityType) {
    try {
      return Urn.createFromString(value).getEntityType().equalsIgnoreCase(entityType);
    } catch (URISyntaxException | RuntimeException e) {
      return false;
    }
  }

  private static void collect(
      @Nullable final Object value,
      @Nonnull final List<String> path,
      final int index,
      @Nonnull final List<String> values) {
    if (index == path.size()) {
      if (value instanceof String string) {
        values.add(string);
      }
      return;
    }
    final String component = path.get(index);
    if (PathSpec.WILDCARD.equals(component)) {
      if (value instanceof DataList list) {
        list.forEach(element -> collect(element, path, index + 1, values));
      } else if (value instanceof DataMap map) {
        map.values().forEach(element -> collect(element, path, index + 1, values));
      }
    } else if (value instanceof DataMap map) {
      collect(map.get(component), path, index + 1, values);
    }
  }

  @Nonnull
  private static Signal strip(
      @Nullable final Object value,
      @Nonnull final DataSchema schema,
      @Nonnull final List<String> path,
      final int index,
      @Nonnull final String entityType) {
    if (index == path.size()) {
      return value instanceof String string && isOfType(string, entityType)
          ? Signal.REMOVE
          : Signal.NONE;
    }
    final DataSchema dereferenced = schema.getDereferencedDataSchema();
    final String component = path.get(index);
    if (PathSpec.WILDCARD.equals(component)) {
      if (dereferenced instanceof ArrayDataSchema array && value instanceof DataList list) {
        boolean changed = false;
        for (int i = list.size() - 1; i >= 0; i--) {
          final Signal signal = strip(list.get(i), array.getItems(), path, index + 1, entityType);
          if (signal == Signal.REMOVE) {
            list.remove(i);
          }
          changed |= signal != Signal.NONE;
        }
        return changed ? Signal.CHANGED : Signal.NONE;
      }
      if (dereferenced instanceof MapDataSchema mapSchema && value instanceof DataMap map) {
        boolean changed = false;
        for (String key : List.copyOf(map.keySet())) {
          final Signal signal =
              strip(map.get(key), mapSchema.getValues(), path, index + 1, entityType);
          if (signal == Signal.REMOVE) {
            map.remove(key);
          }
          changed |= signal != Signal.NONE;
        }
        return changed ? Signal.CHANGED : Signal.NONE;
      }
      return Signal.NONE;
    }
    if (!(value instanceof DataMap map) || !map.containsKey(component)) {
      return Signal.NONE;
    }
    if (dereferenced instanceof RecordDataSchema record) {
      final RecordDataSchema.Field field = record.getField(component);
      if (field == null) {
        return Signal.NONE;
      }
      final Signal signal = strip(map.get(component), field.getType(), path, index + 1, entityType);
      if (signal == Signal.REMOVE && field.getOptional()) {
        map.remove(component);
        return Signal.CHANGED;
      }
      return signal;
    }
    if (dereferenced instanceof UnionDataSchema union) {
      final DataSchema member = union.getTypeByMemberKey(component);
      // A union holds one member, so removing it takes the whole union value.
      return member == null
          ? Signal.NONE
          : strip(map.get(component), member, path, index + 1, entityType);
    }
    return Signal.NONE;
  }
}
