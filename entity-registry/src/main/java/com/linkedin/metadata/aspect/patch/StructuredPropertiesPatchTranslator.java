package com.linkedin.metadata.aspect.patch;

import com.linkedin.metadata.aspect.patch.GenericJsonPatch.PatchOp;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import jakarta.json.Json;
import jakarta.json.JsonValue;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Supports the structured property patch patterns of older SDKs, including the ones current SDKs
 * still send so that they also work on servers without {@code allAttributedValues}. Rewrites them
 * into plain JSON Patch on the paths {@code StructuredPropertiesTemplate} exposes.
 *
 * <p>Sent by current SDKs, and by older ones where noted. The Python SDK sends the two with a
 * source only when it doesn't know that the server stores {@code allAttributedValues}:
 *
 * <ul>
 *   <li>{@code add /properties/<urn>}, no source (also before v1.6.0): sets the property to exactly
 *       these values. They are stored without a source, and {@code StructuredPropertiesSyncMutator}
 *       drops the other values that applied to a multi-valued property.
 *   <li>{@code add /properties/<urn>}, source in the value's attribution: sets all of that source's
 *       values. An older server replaces the property instead.
 *   <li>{@code remove /properties/<urn>} (also from older SDKs): removes every source's values.
 *   <li>{@code remove /properties/<urn>/<source>} (also from v1.6.0): removes all of that source's
 *       values.
 * </ul>
 *
 * <p>Sent only by older SDKs, from v1.6.0:
 *
 * <ul>
 *   <li>{@code add /properties/<urn>/}, no source: the same as without the trailing slash.
 *   <li>{@code add /properties/<urn>/<source>}, with an attribution: sets all of that source's
 *       values.
 *   <li>{@code add /properties/<urn>/<source>}, without an attribution: the source is ignored, as
 *       nothing says who wrote the value or when, and the write counts as having no source.
 * </ul>
 *
 * <p>New patches should use {@code /properties/<urn>/allAttributedValues/<source>}, or {@code
 * .../<source>/<value>} for a single value. They need no translation and are left as they are. Once
 * servers without that field are no longer supported, SDKs should send only these for a source.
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
    return GenericJsonPatch.builder()
        .patch(
            patch.getPatch().stream()
                .flatMap(StructuredPropertiesPatchTranslator::translate)
                .collect(Collectors.toList()))
        .build();
  }

  private static Stream<PatchOp> translate(PatchOp op) {
    Matcher path = CLIENT_PATH.matcher(op.getPath());
    if (!path.matches()) {
      return Stream.of(op);
    }
    String property = path.group("property");
    String bySource = property + "/allAttributedValues";
    if ("add".equals(op.getOp()) && op.getValue() instanceof Map<?, ?> assignment) {
      String source = attributionSource(assignment);
      PatchOp items =
          op("add", bySource + "/" + (source == null ? "" : source), attributedValues(assignment));
      return source == null
          ? Stream.concat(Stream.of(items), setFields(property, assignment))
          : Stream.of(items);
    }
    if ("remove".equals(op.getOp())) {
      // Emptied, not removed, so that a later operation on the property still has a parent.
      return path.group("source") == null
          ? Stream.of(op("add", bySource, Map.of()), op("add", property + "/values", List.of()))
          : Stream.of(op("remove", bySource + "/" + path.group("source"), op.getValue()));
    }
    return Stream.of(op);
  }

  /** Sets the entry's own fields to those of {@code assignment}. */
  private static Stream<PatchOp> setFields(String property, Map<?, ?> assignment) {
    // Null clears the stored one, which is of an earlier write.
    Object lastModified =
        Objects.requireNonNullElse(assignment.get("lastModified"), JsonValue.NULL);
    return Stream.concat(
        Stream.of("values", "created")
            .filter(field -> assignment.get(field) != null)
            .map(field -> op("add", property + "/" + field, assignment.get(field))),
        Stream.of(
            op("add", property + "/lastModified", lastModified),
            op("add", property + "/attribution", JsonValue.NULL)));
  }

  /** The source of the attribution in {@code assignment}, encoded for a path. */
  @Nullable
  private static String attributionSource(Map<?, ?> assignment) {
    return assignment.get("attribution") instanceof Map<?, ?> attribution
            && attribution.get("source") instanceof String source
        ? Json.encodePointer(source)
        : null;
  }

  /** An item for each value in {@code assignment}, keyed as the template keys them. */
  private static Map<String, Object> attributedValues(Map<?, ?> assignment) {
    Map<String, Object> items = new LinkedHashMap<>();
    Object attribution = assignment.get("attribution");
    if (assignment.get("values") instanceof List<?> values) {
      for (Object value : values) {
        // A value is a union: {"string": ...} or {"double": ...}.
        Object member =
            value instanceof Map<?, ?> union && union.size() == 1
                ? union.values().iterator().next()
                : value;
        if (member == null) {
          throw new IllegalArgumentException(
              "Null value in a patch of structured property " + assignment.get("propertyUrn"));
        }
        items.put(
            StructuredPropertyUtils.getValueKey(member),
            attribution == null
                ? Map.of("value", value)
                : Map.of("value", value, "attribution", attribution));
      }
    }
    return items;
  }

  private static PatchOp op(String operation, String path, @Nullable Object value) {
    PatchOp op = new PatchOp();
    op.setOp(operation);
    op.setPath(path);
    op.setValue(value);
    return op;
  }
}
