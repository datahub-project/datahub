package com.linkedin.metadata.aspect.patch;

import static com.linkedin.metadata.models.StructuredPropertyUtils.UNSET_ATTRIBUTION_ACTOR;
import static com.linkedin.metadata.models.StructuredPropertyUtils.UNSET_ATTRIBUTION_TIME;

import com.linkedin.metadata.aspect.patch.GenericJsonPatch.PatchOp;
import jakarta.json.Json;
import java.util.HashMap;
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

  /** {@code /properties/<urn>}, {@code /properties/<urn>/} or {@code /properties/<urn>/<source>} */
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
    String source = path.group("source");
    if (!"add".equals(op.getOp()) || !(op.getValue() instanceof Map<?, ?> assignment)) {
      if (source == null) {
        replaced.add(property);
      }
      return op(op, source == null ? property : sourcePath(property, source), op.getValue());
    }

    Map<Object, Object> attribution = attribution(assignment, source);
    if (attribution == null) {
      replaced.add(property);
      return op(op, property, assignment);
    }
    if (replaced.contains(property)) {
      // Its allAttributedValues are gone, so there is no list to add this source to.
      Map<Object, Object> attributed = new HashMap<>(assignment);
      attributed.put("attribution", attribution);
      return op(op, property, attributed);
    }
    return op(
        op,
        sourcePath(property, Json.encodePointer(attribution.get("source").toString())),
        items(assignment, attribution));
  }

  /** The attribution of an add, or null when it has no source. */
  @Nullable
  private static Map<Object, Object> attribution(
      Map<?, ?> assignment, @Nullable String encodedSource) {
    Map<Object, Object> attribution = new HashMap<>();
    attribution.put("actor", UNSET_ATTRIBUTION_ACTOR);
    attribution.put("time", UNSET_ATTRIBUTION_TIME);
    if (assignment.get("attribution") instanceof Map<?, ?> sent) {
      attribution.putAll(sent);
    }
    if (encodedSource != null) {
      attribution.put("source", Json.decodePointer(encodedSource));
    }
    return attribution.get("source") != null ? attribution : null;
  }

  private static List<Map<String, Object>> items(
      Map<?, ?> assignment, Map<Object, Object> attribution) {
    Stream<?> values =
        assignment.get("values") instanceof List<?> sent ? sent.stream() : Stream.empty();
    return values
        .distinct()
        .map(value -> Map.of("value", value, "attribution", attribution))
        .collect(Collectors.toList());
  }

  private static String sourcePath(String property, String encodedSource) {
    return property + "/allAttributedValues/" + encodedSource;
  }

  private static PatchOp op(PatchOp original, String path, @Nullable Object value) {
    PatchOp op = new PatchOp();
    op.setOp(original.getOp());
    op.setPath(path);
    op.setValue(value);
    return op;
  }
}
