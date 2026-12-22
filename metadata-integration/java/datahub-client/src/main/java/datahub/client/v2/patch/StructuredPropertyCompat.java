package datahub.client.v2.patch;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.data.ByteString;
import com.linkedin.data.DataMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.patch.builder.StructuredPropertiesPatchBuilder;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import datahub.client.v2.entity.HasTags;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;

/**
 * Structured property patches for servers that store one value list per property.
 *
 * <p>{@link StructuredPropertiesPatchBuilder} addresses the values of one source directly, at
 * {@code /properties/<urn>/allAttributedValues/<source>}. Servers without that field accept only
 * operations on the whole property. {@code DataHubClientV2} rewrites the patches it sends to them;
 * {@code RestEmitter} and {@code KafkaEmitter} don't know the server's version, so their callers
 * can use this class.
 */
public final class StructuredPropertyCompat {

  private static final String ITEMS_FIELD = "allAttributedValues";
  private static final JsonNode PROPERTY_KEYS = keys("propertyUrn");

  /** Matches an entry only if the source wrote it. */
  private static final JsonNode SOURCE_KEYS = keys("propertyUrn", "attribution\u241fsource");

  private StructuredPropertyCompat() {}

  public static boolean isPatchBySource(@Nonnull MetadataChangeProposal mcp) {
    return "structuredProperties".equals(mcp.getAspectName())
        && mcp.getChangeType() == ChangeType.PATCH
        && mcp.hasAspect()
        && mcp.getAspect()
            .getValue()
            .asString(StandardCharsets.UTF_8)
            .contains("/" + ITEMS_FIELD + "/");
  }

  /**
   * Rewrites a patch for a server without per-source values.
   *
   * <p>Sets and adds replace the property's value, as they did in earlier SDKs. A remove of a
   * source's values removes the property if that source wrote it. The result is several proposals,
   * to send in order, when the operations need different {@code arrayPrimaryKeys}.
   *
   * @throws UnsupportedOperationException if the patch removes a single value, which such a server
   *     can't do
   */
  @Nonnull
  public static List<MetadataChangeProposal> toWholePropertyPatches(
      @Nonnull MetadataChangeProposal mcp) throws IOException {
    JsonNode payload =
        HasTags.OBJECT_MAPPER.readTree(mcp.getAspect().getValue().asString(StandardCharsets.UTF_8));
    JsonNode ops = payload.isArray() ? payload : payload.path("patch");
    JsonNode originalKeys = payload.path("arrayPrimaryKeys");
    if (originalKeys.isEmpty()) {
      originalKeys = PROPERTY_KEYS;
    }

    List<JsonNode> groupKeys = new ArrayList<>();
    List<ArrayNode> groups = new ArrayList<>();
    // What this patch has set each property to, so that adds extend it.
    Map<String, ObjectNode> written = new HashMap<>();
    for (JsonNode op : ops) {
      String[] path = op.path("path").asText().split("/", -1);
      String property = path[2];
      boolean isAdd = "add".equals(op.path("op").asText());
      JsonNode keys = originalKeys;
      ObjectNode converted = op.deepCopy();

      if (path.length < 5 || !ITEMS_FIELD.equals(path[3])) {
        if (isAdd && path.length == 3) {
          written.put(property, (ObjectNode) converted.get("value"));
        } else {
          written.remove(property);
        }
      } else if (!isAdd) {
        if (path.length > 5) {
          throw new UnsupportedOperationException(
              "Removing one value of a structured property needs a newer DataHub server: "
                  + unescape(property)
                  + " on "
                  + mcp.getEntityUrn());
        }
        written.remove(property);
        keys = SOURCE_KEYS;
        converted.put("path", "/properties/" + property + "/" + path[4]);
      } else {
        boolean addsOneValue = path.length > 5;
        ObjectNode entry = addsOneValue ? written.get(property) : null;
        boolean extendsEarlierOp = entry != null;
        if (!extendsEarlierOp) {
          entry = instance.objectNode().put("propertyUrn", unescape(property));
          entry.putArray("values");
          written.put(property, entry);
        }
        if (addsOneValue) {
          addItem(entry, op.get("value"));
        } else {
          for (JsonNode item : op.get("value")) {
            addItem(entry, item);
          }
        }
        if (extendsEarlierOp) {
          continue;
        }
        keys = PROPERTY_KEYS;
        converted.put("path", "/properties/" + property).set("value", entry);
      }

      if (groups.isEmpty() || !groupKeys.get(groups.size() - 1).equals(keys)) {
        groupKeys.add(keys);
        groups.add(instance.arrayNode());
      }
      groups.get(groups.size() - 1).add(converted);
    }

    List<MetadataChangeProposal> result = new ArrayList<>();
    for (int i = 0; i < groups.size(); i++) {
      ObjectNode envelope = instance.objectNode();
      envelope.set("arrayPrimaryKeys", groupKeys.get(i));
      envelope.set("patch", groups.get(i));
      GenericAspect aspect = new GenericAspect();
      aspect.setContentType(mcp.getAspect().getContentType());
      aspect.setValue(ByteString.copyString(envelope.toString(), StandardCharsets.UTF_8));
      result.add(new MetadataChangeProposal(new DataMap(mcp.data())).setAspect(aspect));
    }
    return result;
  }

  private static void addItem(ObjectNode entry, JsonNode item) {
    ArrayNode values = (ArrayNode) entry.get("values");
    boolean present = false;
    for (JsonNode value : values) {
      present |= value.equals(item.get("value"));
    }
    if (!present) {
      values.add(item.get("value"));
    }
    // An entry has room for one attribution: that of the last write.
    if (item.hasNonNull("attribution")) {
      entry.set("attribution", item.get("attribution"));
    } else {
      entry.remove("attribution");
    }
  }

  private static String unescape(String segment) {
    return segment.replace("~1", "/").replace("~0", "~");
  }

  private static JsonNode keys(String... fields) {
    ObjectNode keys = instance.objectNode();
    ArrayNode properties = keys.putArray("properties");
    for (String field : fields) {
      properties.add(field);
    }
    return keys;
  }
}
