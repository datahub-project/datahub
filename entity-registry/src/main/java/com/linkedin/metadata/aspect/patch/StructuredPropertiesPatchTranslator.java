package com.linkedin.metadata.aspect.patch;

import com.linkedin.common.AuditStamp;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

  private static final String URN_PREFIX = "urn:";
  private static final Set<Map<String, List<String>>> CLIENT_KEYS =
      Set.of(
          Map.of(),
          Map.of("properties", List.of("propertyUrn")),
          Map.of("properties", List.of("propertyUrn", "attribution\u241fsource")));

  private StructuredPropertiesPatchTranslator() {}

  @Nonnull
  static GenericJsonPatch translate(
      @Nonnull GenericJsonPatch patch, @Nullable AuditStamp auditStamp) {
    if (patch.isForceGenericPatch() || !CLIENT_KEYS.contains(patch.getArrayPrimaryKeys())) {
      return patch;
    }
    // Properties an earlier operation without a source replaced or removed.
    Set<String> replaced = new HashSet<>();
    return GenericJsonPatch.builder()
        .patch(
            patch.getPatch().stream()
                .map(op -> translate(op, replaced, auditStamp))
                .collect(Collectors.toList()))
        .build();
  }

  private static GenericJsonPatch.PatchOp translate(
      GenericJsonPatch.PatchOp op, Set<String> replaced, @Nullable AuditStamp auditStamp) {
    // ["", "properties", <urn>] or ["", "properties", <urn>, <source or empty>]
    String[] path = op.getPath().split("/", -1);
    if (path.length < 3
        || path.length > 4
        || !"properties".equals(path[1])
        || (path.length == 4 && !path[3].isEmpty() && !path[3].startsWith(URN_PREFIX))) {
      return op;
    }
    boolean add = "add".equals(op.getOp());
    String source = path.length == 4 && !path[3].isEmpty() ? unescape(path[3]) : null;
    if (source == null && add) {
      source = attributionSource(op.getValue());
    }
    GenericJsonPatch.PatchOp translated = new GenericJsonPatch.PatchOp();
    translated.setOp(op.getOp());
    translated.setPath("/properties/" + path[2]);
    translated.setValue(op.getValue());
    if (source == null) {
      replaced.add(path[2]);
      return translated;
    }
    Map<Object, Object> attribution =
        add ? attribution((Map<?, ?>) op.getValue(), source, auditStamp) : null;
    if (add && replaced.contains(path[2])) {
      // The stored list is no longer there to add to: send the entry as this source's write.
      Map<Object, Object> assignment = new HashMap<>((Map<?, ?>) op.getValue());
      assignment.put("attribution", attribution);
      translated.setValue(assignment);
      return translated;
    }
    translated.setPath(translated.getPath() + "/allAttributedValues/" + escape(source));
    if (add) {
      translated.setValue(allAttributedValues((Map<?, ?>) op.getValue(), attribution));
    }
    return translated;
  }

  private static Map<Object, Object> attribution(
      Map<?, ?> assignment, String source, @Nullable AuditStamp auditStamp) {
    Map<Object, Object> attribution = new HashMap<>();
    if (auditStamp != null) {
      attribution.put("actor", auditStamp.getActor().toString());
      attribution.put("time", auditStamp.getTime());
    }
    if (assignment.get("attribution") instanceof Map<?, ?> sent) {
      attribution.putAll(sent);
    }
    attribution.put("source", source);
    return attribution;
  }

  private static List<Map<String, Object>> allAttributedValues(
      Map<?, ?> assignment, Map<Object, Object> attribution) {
    Stream<?> values =
        assignment.get("values") instanceof List<?> sent ? sent.stream() : Stream.empty();
    return values
        .distinct()
        .map(value -> Map.of("value", value, "attribution", attribution))
        .collect(Collectors.toList());
  }

  @Nullable
  private static String attributionSource(@Nullable Object value) {
    return value instanceof Map<?, ?> assignment
            && assignment.get("attribution") instanceof Map<?, ?> attribution
            && attribution.get("source") instanceof String source
        ? source
        : null;
  }

  private static String escape(String segment) {
    return segment.replace("~", "~0").replace("/", "~1");
  }

  private static String unescape(String segment) {
    return segment.replace("~1", "/").replace("~0", "~");
  }
}
