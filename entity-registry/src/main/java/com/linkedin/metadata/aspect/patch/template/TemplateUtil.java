package com.linkedin.metadata.aspect.patch.template;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.INGESTION_MAX_SERIALIZED_NAME_LENGTH;
import static com.linkedin.metadata.Constants.INGESTION_MAX_SERIALIZED_STRING_LENGTH;
import static com.linkedin.metadata.Constants.MAX_JACKSON_NAME_LENGTH;
import static com.linkedin.metadata.Constants.MAX_JACKSON_STRING_SIZE;

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.util.Pair;
import jakarta.json.JsonObject;
import jakarta.json.JsonPatch;
import jakarta.json.JsonValue;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;

public class TemplateUtil {

  private TemplateUtil() {}

  public static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  static {
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    int maxNameLength =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_NAME_LENGTH, MAX_JACKSON_NAME_LENGTH));
    OBJECT_MAPPER
        .getFactory()
        .setStreamReadConstraints(
            StreamReadConstraints.builder()
                .maxStringLength(maxSize)
                .maxNameLength(maxNameLength)
                .build());
  }

  public static List<Pair<PatchOperationType, String>> getPaths(JsonPatch jsonPatch) {
    List<Pair<PatchOperationType, String>> paths = new ArrayList<>();
    jsonPatch.toJsonArray().stream()
        .map(JsonValue::asJsonObject)
        .forEach(
            node ->
                paths.add(
                    Pair.of(
                        PatchOperationType.valueOf(node.getString("op").toUpperCase()),
                        node.getString("path"))));
    return paths;
  }

  public static void validatePatch(JsonPatch jsonPatch) {
    // ensure supported patch operations
    jsonPatch.toJsonArray().stream()
        .map(JsonValue::asJsonObject)
        .forEach(
            jsonObject -> {
              try {
                PatchOperationType.valueOf(jsonObject.getString("op").toUpperCase());
              } catch (Exception e) {
                throw new RuntimeException(
                    String.format(
                        "Unsupported PATCH operation: `%s` Operation `%s`",
                        jsonObject.getString("op"), jsonObject),
                    e);
              }
            });
  }

  /**
   * Necessary step for templates with compound keys due to JsonPatch not allowing non-existent
   * paths to be specified
   *
   * @param transformedNode transformed node to have keys populated
   * @return transformed node that has top level keys populated
   */
  public static JsonNode populateTopLevelKeys(JsonNode transformedNode, JsonPatch jsonPatch) {
    return populateTopLevelKeys(transformedNode, jsonPatch, null, Set.of());
  }

  /**
   * Like {@link #populateTopLevelKeys(JsonNode, JsonPatch)}, but a missing parent that {@code
   * schema} declares as an array is created as {@code []}, so {@code add /items/-} works on an
   * aspect that has no {@code items} yet. Keyed arrays are created as objects, as the template
   * turns them into maps.
   *
   * @param schema the aspect schema, or null to create every missing parent as an object
   * @param keyedArrays top-level array fields addressed by key (see {@link ArrayMergingTemplate})
   */
  public static JsonNode populateTopLevelKeys(
      JsonNode transformedNode,
      JsonPatch jsonPatch,
      @Nullable RecordDataSchema schema,
      Set<String> keyedArrays) {
    JsonNode transformedNodeClone = transformedNode.deepCopy();
    List<Pair<PatchOperationType, String>> paths = getPaths(jsonPatch);
    for (Pair<PatchOperationType, String> operationPath : paths) {
      // Negative limit preserves trailing empty strings for paths ending with "/"
      // e.g. unattributed operations
      String[] keys = operationPath.getSecond().split("/", -1);
      JsonNode parent = transformedNodeClone;
      DataSchema parentSchema = schema;

      // if not remove, skip last key as we only need to populate top level — except for
      // trailing-empty tokens (e.g. /tags/<urn>/), which Parsson rejects unless the parent
      // already exposes the empty key.
      boolean trailingEmpty = keys[keys.length - 1].isEmpty();
      int endIdx =
          PatchOperationType.REMOVE.equals(operationPath.getFirst()) || trailingEmpty
              ? keys.length
              : keys.length - 1;
      // Skip first as it will always be blank due to path starting with /
      for (int i = 1; i < endIdx; i++) {
        String decodedKey = decodeValue(keys[i]);
        DataSchema childSchema = childSchema(parentSchema, decodedKey);
        if (parent instanceof ArrayNode) {
          // Enter an existing element (e.g. /items/0/tags/-) so its missing children are created;
          // "-" or an out-of-range index has no element, and the patch then reports the path.
          JsonNode element =
              decodedKey.matches("\\d{1,9}") ? parent.get(Integer.parseInt(decodedKey)) : null;
          if (element == null) {
            break;
          }
          parent = element;
          parentSchema = childSchema;
          continue;
        }
        if (!(parent instanceof ObjectNode)) {
          break;
        }
        if (parent.get(decodedKey) == null) {
          boolean array =
              childSchema != null
                  && childSchema.getDereferencedDataSchema() instanceof ArrayDataSchema
                  && !(i == 1 && keyedArrays.contains(decodedKey));
          ((ObjectNode) parent)
              .set(decodedKey, array ? instance.arrayNode() : instance.objectNode());
        }
        parent = parent.get(decodedKey);
        parentSchema = childSchema;
      }
    }

    return transformedNodeClone;
  }

  /** The schema of {@code key} under {@code schema}, or null if unknown. */
  @Nullable
  private static DataSchema childSchema(@Nullable DataSchema schema, String key) {
    if (schema == null) {
      return null;
    }
    DataSchema deref = schema.getDereferencedDataSchema();
    if (deref instanceof RecordDataSchema) {
      RecordDataSchema.Field field = ((RecordDataSchema) deref).getField(key);
      return field == null ? null : field.getType();
    }
    if (deref instanceof MapDataSchema) {
      return ((MapDataSchema) deref).getValues();
    }
    if (deref instanceof UnionDataSchema) {
      return ((UnionDataSchema) deref).getTypeByMemberKey(key);
    }
    if (deref instanceof ArrayDataSchema) {
      return ((ArrayDataSchema) deref).getItems();
    }
    return null;
  }

  /** Simply decode a JSON-patch encoded value * */
  private static String decodeValue(String value) {
    return value.replace("~1", "/").replace("~0", "~");
  }

  /**
   * The paths (and move/copy sources) in {@code jsonPatch} that do not resolve to a field of {@code
   * schema}. Validation trims unknown fields, so without this check a patch to a misspelled or
   * unsupported path would be dropped silently while the write succeeds.
   *
   * @param arrayPrimaryKeys top-level array fields addressed by key (see {@link
   *     ArrayMergingTemplate}); each key takes one path segment, a value-keyed array one
   */
  public static List<String> unknownPaths(
      JsonPatch jsonPatch, RecordDataSchema schema, Map<String, List<String>> arrayPrimaryKeys) {
    return jsonPatch.toJsonArray().stream()
        .map(JsonValue::asJsonObject)
        .flatMap(op -> Stream.of(op.getString("path", null), fromOf(op)))
        .filter(path -> path != null && !resolves(path, schema, arrayPrimaryKeys))
        .distinct()
        .collect(Collectors.toList());
  }

  private static String fromOf(JsonObject op) {
    return op.containsKey("from") ? op.getString("from", null) : null;
  }

  private static boolean resolves(
      String path, RecordDataSchema schema, Map<String, List<String>> arrayPrimaryKeys) {
    String[] segments = path.split("/", -1);
    DataSchema current = schema;
    for (int i = 1; i < segments.length; i++) {
      String segment = decodeValue(segments[i]);
      DataSchema deref = current.getDereferencedDataSchema();
      switch (deref.getType()) {
        case RECORD:
          RecordDataSchema.Field field = ((RecordDataSchema) deref).getField(segment);
          if (field == null) {
            return false;
          }
          current = field.getType();
          if (i == 1 && arrayPrimaryKeys.containsKey(segment)) {
            DataSchema fieldSchema = current.getDereferencedDataSchema();
            if (fieldSchema instanceof ArrayDataSchema) {
              // Keyed array: the key segments stand in for the index.
              i += Math.max(1, arrayPrimaryKeys.get(segment).size());
              if (i >= segments.length) {
                return true;
              }
              current = ((ArrayDataSchema) fieldSchema).getItems();
            }
          }
          break;
        case MAP:
          current = ((MapDataSchema) deref).getValues();
          break;
        case ARRAY:
          current = ((ArrayDataSchema) deref).getItems();
          break;
        case UNION:
          DataSchema member = ((UnionDataSchema) deref).getTypeByMemberKey(segment);
          if (member == null) {
            return false;
          }
          current = member;
          break;
        default:
          // A primitive, enum or fixed value has no children.
          return false;
      }
    }
    return true;
  }
}
