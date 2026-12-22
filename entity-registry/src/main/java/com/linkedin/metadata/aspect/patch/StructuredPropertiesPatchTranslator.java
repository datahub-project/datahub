package com.linkedin.metadata.aspect.patch;

import com.linkedin.metadata.aspect.patch.GenericJsonPatch.PatchOp;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import jakarta.json.Json;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Rewrites the structured property patches clients send into plain JSON Patch operations on {@code
 * /properties/<urn>/allAttributedValues/<source>/<value>}, which {@code
 * StructuredPropertiesTemplate} exposes. Clients keep sending the property-keyed form, which
 * servers without {@code allAttributedValues} also accept, so the rewritten paths stay internal to
 * the server.
 */
final class StructuredPropertiesPatchTranslator {

  /**
   * {@code /properties/<urn>}, optionally followed by {@code /}, {@code /<source>} or {@code
   * /<source>/<value>}. With a value, the operation adds or removes that value of the source;
   * without one, it replaces or removes all of them. An add has the source in its attribution, so
   * the one in its path is not read.
   */
  private static final Pattern CLIENT_PATH =
      Pattern.compile(
          "(?<property>/properties/[^/]+)(/((?<source>urn:[^/]+)(/(?<value>[^/]*))?)?)?");

  private static final Set<Map<String, List<String>>> CLIENT_KEYS =
      Set.of(
          Map.of(),
          Map.of("properties", List.of("propertyUrn")),
          Map.of("properties", List.of("propertyUrn", "attribution\u241fsource")));

  private StructuredPropertiesPatchTranslator() {}

  @Nonnull
  static GenericJsonPatch translate(@Nonnull GenericJsonPatch patch) {
    if (patch.isForceGenericPatch() || !CLIENT_KEYS.contains(patch.getArrayPrimaryKeys())) {
      return patch;
    }
    Set<String> replaced = new HashSet<>();
    return GenericJsonPatch.builder()
        .patch(
            patch.getPatch().stream()
                .map(op -> translate(op, replaced))
                .collect(Collectors.toList()))
        .build();
  }

  /**
   * @param replaced the properties that earlier operations without a source set or removed
   */
  private static PatchOp translate(PatchOp op, Set<String> replaced) {
    Matcher path = CLIENT_PATH.matcher(op.getPath());
    if (!path.matches()) {
      return op;
    }
    String property = path.group("property");
    boolean add = "add".equals(op.getOp());
    String source = add ? attributionSource(op.getValue()) : path.group("source");
    if (source == null) {
      replaced.add(property);
      return op(op, property, op.getValue());
    }
    if (add && replaced.contains(property)) {
      // Its allAttributedValues are gone, so there is no list to add this source to.
      return op(op, property, op.getValue());
    }
    String sourcePath = property + "/allAttributedValues/" + source;
    String value = path.group("value");
    if (!add) {
      return op(op, value == null ? sourcePath : sourcePath + "/" + value, op.getValue());
    }
    Map<String, Object> items = attributedValues((Map<?, ?>) op.getValue());
    if (value == null) {
      return op(op, sourcePath, items);
    }
    if (items.size() != 1) {
      throw new IllegalArgumentException(
          "Adding a value to a structured property takes exactly one value: " + op.getPath());
    }
    Map.Entry<String, Object> item = items.entrySet().iterator().next();
    return op(op, sourcePath + "/" + Json.encodePointer(item.getKey()), item.getValue());
  }

  /** The source of the attribution in {@code value}, encoded for a path. */
  @Nullable
  private static String attributionSource(@Nullable Object value) {
    return value instanceof Map<?, ?> assignment
            && assignment.get("attribution") instanceof Map<?, ?> attribution
            && attribution.get("source") instanceof String source
        ? Json.encodePointer(source)
        : null;
  }

  /** An item for each value in {@code assignment}, keyed as the template keys them. */
  private static Map<String, Object> attributedValues(Map<?, ?> assignment) {
    Map<String, Object> items = new LinkedHashMap<>();
    if (assignment.get("values") instanceof List<?> values) {
      for (Object value : values) {
        // A value is a union: {"string": ...} or {"double": ...}.
        Object member =
            value instanceof Map<?, ?> union && union.size() == 1
                ? union.values().iterator().next()
                : value;
        items.put(
            StructuredPropertyUtils.getValueKey(member),
            Map.of("value", value, "attribution", assignment.get("attribution")));
      }
    }
    return items;
  }

  private static PatchOp op(PatchOp original, String path, @Nullable Object value) {
    PatchOp op = new PatchOp();
    op.setOp(original.getOp());
    op.setPath(path);
    op.setValue(value);
    return op;
  }
}
