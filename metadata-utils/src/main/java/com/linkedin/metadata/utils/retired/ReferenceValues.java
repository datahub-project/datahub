package com.linkedin.metadata.utils.retired;

import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import com.linkedin.metadata.utils.UnknownEntityUrnStripper;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** Reads the values an aspect holds at a {@link ReferenceField} path. */
public final class ReferenceValues {

  private static final String ANY = "*";

  /** A Pegasus record field name. */
  private static final Pattern FIELD_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  private ReferenceValues() {}

  /**
   * A string an aspect holds at a catalog path.
   *
   * @param path where it is: the catalog path with each map value's {@code *} replaced by its key
   * @param value the string
   * @param holder the record that holds the last named field on the path, for example the criterion
   *     a {@code values} element is in
   */
  public record Value(@Nonnull String path, @Nonnull String value, @Nullable DataMap holder) {}

  /**
   * The strings {@code data} holds at {@code path}: every array element and map value for {@code
   * *}, every map key for {@code $key}, and every string below the record for {@code **}.
   */
  @Nonnull
  public static List<Value> read(@Nonnull final DataMap data, @Nonnull final String path) {
    final List<Value> values = new ArrayList<>();
    walk(data, path.substring(1).split("/"), 0, "", null, values);
    return values;
  }

  private static void walk(
      @Nullable final Object node,
      @Nonnull final String[] segments,
      final int index,
      @Nonnull final String at,
      @Nullable final DataMap holder,
      @Nonnull final List<Value> values) {
    if (node == null) {
      return;
    }
    if (index == segments.length) {
      if (node instanceof String string) {
        values.add(new Value(at, string, holder));
      }
      return;
    }
    final String segment = segments[index];
    switch (segment) {
      case ReferenceFieldScanner.RECURSION -> strings(node, at + "/" + segment, holder, values);
      case ReferenceFieldScanner.MAP_KEY -> {
        if (node instanceof DataMap map && index == segments.length - 1) {
          map.keySet().forEach(key -> values.add(new Value(at + "/" + segment, key, holder)));
        }
      }
      case ANY -> {
        if (node instanceof DataList list) {
          list.forEach(element -> walk(element, segments, index + 1, at + "/*", holder, values));
        } else if (node instanceof DataMap map) {
          for (Map.Entry<String, Object> entry : map.entrySet()) {
            walk(entry.getValue(), segments, index + 1, at + "/" + entry.getKey(), holder, values);
          }
        }
      }
      default -> {
        if (node instanceof DataMap map) {
          walk(map.get(segment), segments, index + 1, at + "/" + segment, map, values);
        }
      }
    }
  }

  private static void strings(
      @Nonnull final Object node,
      @Nonnull final String at,
      @Nullable final DataMap holder,
      @Nonnull final List<Value> values) {
    if (node instanceof String string) {
      values.add(new Value(at, string, holder));
    } else if (node instanceof DataList list) {
      list.forEach(element -> strings(element, at, holder, values));
    } else if (node instanceof DataMap map) {
      for (Map.Entry<String, Object> entry : map.entrySet()) {
        // Below a recursion cut there is no schema to tell a map from a record. A key that can't
        // be a field name, such as a urn, is a map key and is read as a value too.
        if (!FIELD_NAME.matcher(entry.getKey()).matches()) {
          values.add(new Value(at, entry.getKey(), holder));
        }
        strings(entry.getValue(), at, holder, values);
      }
    }
  }

  /**
   * Whether the schema types the field at {@code path} as a urn ({@link
   * UnknownEntityUrnStripper#isUrnTyperef}), rather than a plain string. Map keys and paths below a
   * recursion cut are never typed.
   */
  public static boolean isUrnTyped(
      @Nonnull final RecordDataSchema schema, @Nonnull final String path) {
    DataSchema current = schema;
    for (String segment : path.substring(1).split("/")) {
      if (ReferenceFieldScanner.RECURSION.equals(segment)
          || ReferenceFieldScanner.MAP_KEY.equals(segment)) {
        return false;
      }
      current = child(current.getDereferencedDataSchema(), segment);
      if (current == null) {
        return false;
      }
    }
    return current instanceof TyperefDataSchema typeref
        && UnknownEntityUrnStripper.isUrnTyperef(typeref);
  }

  @Nullable
  private static DataSchema child(@Nonnull final DataSchema schema, @Nonnull final String segment) {
    if (ANY.equals(segment)) {
      if (schema instanceof ArrayDataSchema array) {
        return array.getItems();
      }
      return schema instanceof MapDataSchema map ? map.getValues() : null;
    }
    if (schema instanceof RecordDataSchema record) {
      final RecordDataSchema.Field field = record.getField(segment);
      return field == null ? null : field.getType();
    }
    return schema instanceof UnionDataSchema union ? union.getTypeByMemberKey(segment) : null;
  }
}
