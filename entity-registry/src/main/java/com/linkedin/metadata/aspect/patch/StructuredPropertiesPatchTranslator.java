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
 * Rewrites the structured property patches that servers without {@code allAttributedValues} also
 * accept into plain JSON Patch operations on {@code
 * /properties/<urn>/allAttributedValues/<source>}, which {@code StructuredPropertiesTemplate}
 * exposes. Operations already on {@code allAttributedValues} are left as they are.
 */
final class StructuredPropertiesPatchTranslator {

  /**
   * {@code /properties/<urn>}, optionally followed by {@code /} or {@code /<source>}. An add has
   * the source in its attribution, so the one in its path is not read.
   */
  private static final Pattern CLIENT_PATH =
      Pattern.compile("(?<property>/properties/[^/]+)(/(?<source>urn:[^/]+)?)?");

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
    return op(
        op,
        property + "/allAttributedValues/" + source,
        add ? attributedValues((Map<?, ?>) op.getValue()) : op.getValue());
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
