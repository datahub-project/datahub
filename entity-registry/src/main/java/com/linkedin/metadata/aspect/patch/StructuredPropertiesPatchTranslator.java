package com.linkedin.metadata.aspect.patch;

import com.linkedin.metadata.aspect.patch.GenericJsonPatch.PatchOp;
import jakarta.json.Json;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Rewrites the structured property patches clients send into plain JSON Patch operations on {@code
 * /properties/<urn>/allAttributedValues/<source>}, which {@code StructuredPropertiesTemplate}
 * exposes. Clients keep sending the property-keyed form, which servers without {@code
 * allAttributedValues} also accept, so the rewritten paths stay internal to the server.
 */
final class StructuredPropertiesPatchTranslator {

  /**
   * {@code /properties/<urn>}, {@code /properties/<urn>/} or {@code /properties/<urn>/<source>}.
   * The source only matters for a remove: an add has it in its attribution.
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

  private static List<Map<String, Object>> attributedValues(Map<?, ?> assignment) {
    Stream<?> values =
        assignment.get("values") instanceof List<?> sent ? sent.stream() : Stream.empty();
    return values
        .distinct()
        .map(value -> Map.of("value", value, "attribution", assignment.get("attribution")))
        .collect(Collectors.toList());
  }

  private static PatchOp op(PatchOp original, String path, @Nullable Object value) {
    PatchOp op = new PatchOp();
    op.setOp(original.getOp());
    op.setPath(path);
    op.setValue(value);
    return op;
  }
}
