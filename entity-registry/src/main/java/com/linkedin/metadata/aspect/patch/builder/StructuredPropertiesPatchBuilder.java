package com.linkedin.metadata.aspect.patch.builder;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.ImmutableTriple;

public class StructuredPropertiesPatchBuilder
    extends AbstractMultiFieldPatchBuilder<StructuredPropertiesPatchBuilder> {

  private static final String BASE_PATH = "/properties";
  private static final String URN_KEY = "propertyUrn";
  private static final String VALUES_KEY = "values";
  private static final String CREATED_KEY = "created";
  private static final String LAST_MODIFIED_KEY = "lastModified";
  private static final String TIME_KEY = "time";
  private static final String ACTOR_KEY = "actor";
  private static final String ATTRIBUTION_SOURCE_KEY = "attribution\u241fsource";

  /**
   * Every set is keyed on the property urn alone, including one with an attribution source, which
   * goes in the value: a server that keeps one entry per property rejects a second one.
   */
  private static final Map<String, List<String>> PROPERTY_APK =
      Collections.singletonMap("properties", Collections.singletonList(URN_KEY));

  /** A remove of all a source's values keys on the source too, to match only what it assigned. */
  private static final Map<String, List<String>> SOURCE_APK =
      Collections.singletonMap(
          "properties",
          Collections.unmodifiableList(Arrays.asList(URN_KEY, ATTRIBUTION_SOURCE_KEY)));

  /**
   * A set with an attribution source, and an add or remove of one value, send no keys, so that they
   * are a separate request from the operations without a source. Servers key such a patch on the
   * property urn too.
   */
  private static final Map<String, List<String>> SOURCE_VALUES_APK = Collections.emptyMap();

  /** The keys of the source-scoped ops in {@link #pathValues}; the others use PROPERTY_APK. */
  private final Map<ImmutableTriple<String, String, JsonNode>, Map<String, List<String>>>
      sourceScopedKeys = new IdentityHashMap<>();

  /**
   * Removes the property: every source's values. If the property doesn't exist, this is a no-op.
   */
  public StructuredPropertiesPatchBuilder removeProperty(Urn propertyUrn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.REMOVE.getValue(), BASE_PATH + "/" + propertyUrn, null));
    return this;
  }

  /**
   * Removes all the values {@code attributionSource} assigns to the property.
   *
   * <p>This needs a different {@code arrayPrimaryKeys} from the other operations, so {@link
   * #build()} rejects a builder given both; use {@link #buildAll()}, which sends them as separate
   * MCPs in call order.
   */
  public StructuredPropertiesPatchBuilder removeProperty(
      @Nonnull Urn propertyUrn, @Nonnull Urn attributionSource) {
    ImmutableTriple<String, String, JsonNode> op =
        ImmutableTriple.of(
            PatchOperationType.REMOVE.getValue(),
            BASE_PATH
                + "/"
                + encodeValueUrn(propertyUrn)
                + "/"
                + encodeValue(attributionSource.toString()),
            null);
    pathValues.add(op);
    sourceScopedKeys.put(op, SOURCE_APK);
    return this;
  }

  /**
   * Adds a value to the ones {@code attributionSource}, or writers without a source when null,
   * assigned to the property, and keeps every other value. On a single-valued property only one
   * value applies; a source's others are stored as backups. Needs a server with per-source values.
   */
  public StructuredPropertiesPatchBuilder addPropertyValue(
      @Nonnull Urn propertyUrn,
      @Nonnull PrimitivePropertyValue value,
      @Nullable Urn attributionSource) {
    ObjectNode item = instance.objectNode();
    item.set("value", toNode(value));
    if (attributionSource != null) {
      item.set("attribution", attributionNode(attributionSource));
    }
    return addValueOp(
        PatchOperationType.ADD, valuePath(propertyUrn, attributionSource, value), item);
  }

  /**
   * Removes one of the values {@code attributionSource}, or writers without a source when null,
   * assigned to the property. Needs a server with per-source values.
   */
  public StructuredPropertiesPatchBuilder removePropertyValue(
      @Nonnull Urn propertyUrn,
      @Nonnull PrimitivePropertyValue value,
      @Nullable Urn attributionSource) {
    return addValueOp(
        PatchOperationType.REMOVE, valuePath(propertyUrn, attributionSource, value), null);
  }

  /**
   * Removes the values {@code attributionSource}, or writers without a source when null, assigned
   * to the property, and keeps every other value. Without a source, needs a server with per-source
   * values.
   */
  public StructuredPropertiesPatchBuilder removePropertyValues(
      @Nonnull Urn propertyUrn, @Nullable Urn attributionSource) {
    return attributionSource != null
        ? removeProperty(propertyUrn, attributionSource)
        : addValueOp(PatchOperationType.REMOVE, sourcePath(propertyUrn, null), null);
  }

  /**
   * Records an edit of the property in the UI. On a multi-valued property only the difference from
   * the values that apply is recorded: added values as set in the UI, and removed ones leave every
   * source.
   */
  public StructuredPropertiesPatchBuilder setPropertyFromUi(
      @Nonnull Urn propertyUrn,
      @Nonnull PrimitivePropertyValueArray values,
      @Nonnull AuditStamp auditStamp) {
    return setPropertyFromUi(propertyUrn, values, null, auditStamp);
  }

  public StructuredPropertiesPatchBuilder setPropertyFromUi(
      @Nonnull Urn propertyUrn,
      @Nonnull PrimitivePropertyValueArray values,
      @Nullable AuditStamp created,
      @Nonnull AuditStamp lastModified) {
    ArrayNode valuesNode = instance.arrayNode();
    values.forEach(value -> valuesNode.add(toNode(value)));
    ObjectNode attribution =
        toNode(lastModified).put("source", StructuredPropertyUtils.UI_SOURCE_URN.toString());
    String entry = BASE_PATH + "/" + encodeValueUrn(propertyUrn) + "/";
    addValueOp(PatchOperationType.ADD, entry + VALUES_KEY, valuesNode);
    addValueOp(PatchOperationType.ADD, entry + "attribution", attribution);
    if (created != null) {
      addValueOp(PatchOperationType.ADD, entry + CREATED_KEY, toNode(created));
    }
    return addValueOp(PatchOperationType.ADD, entry + LAST_MODIFIED_KEY, toNode(lastModified));
  }

  private StructuredPropertiesPatchBuilder addValueOp(
      PatchOperationType operation, String path, @Nullable JsonNode value) {
    ImmutableTriple<String, String, JsonNode> op =
        ImmutableTriple.of(operation.getValue(), path, value);
    pathValues.add(op);
    sourceScopedKeys.put(op, SOURCE_VALUES_APK);
    return this;
  }

  private static String sourcePath(Urn propertyUrn, @Nullable Urn source) {
    return String.join(
        "/",
        BASE_PATH,
        encodeValueUrn(propertyUrn),
        "allAttributedValues",
        source == null ? "" : encodeValueUrn(source));
  }

  private static String valuePath(
      Urn propertyUrn, @Nullable Urn source, PrimitivePropertyValue value) {
    Object member = value.isString() ? value.getString() : value.getDouble();
    return sourcePath(propertyUrn, source)
        + "/"
        + encodeValue(StructuredPropertyUtils.getValueKey(member));
  }

  private static ObjectNode toNode(PrimitivePropertyValue value) {
    ObjectNode node = instance.objectNode();
    return value.isString()
        ? node.put("string", value.getString())
        : node.put("double", value.getDouble());
  }

  private static ObjectNode attributionNode(Urn source) {
    return instance
        .objectNode()
        .put("source", source.toString())
        .put(ACTOR_KEY, SYSTEM_ACTOR)
        .put(TIME_KEY, System.currentTimeMillis());
  }

  /**
   * Sets the value {@code attributionSource} assigns to the property and keeps the values other
   * sources assigned. A value set in the UI takes precedence over it on a single-valued property;
   * it is then stored as a backup.
   */
  public StructuredPropertiesPatchBuilder setStringProperty(
      @Nonnull Urn propertyUrn, @Nullable String propertyValue, @Nonnull Urn attributionSource) {
    ObjectNode newProperty = instance.objectNode();
    newProperty.put(URN_KEY, propertyUrn.toString());

    ArrayNode valuesNode = instance.arrayNode();
    ObjectNode propertyValueNode = instance.objectNode();
    propertyValueNode.set("string", instance.textNode(propertyValue));
    valuesNode.add(propertyValueNode);
    newProperty.set(VALUES_KEY, valuesNode);

    newProperty.set("attribution", attributionNode(attributionSource));

    ImmutableTriple<String, String, JsonNode> op =
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + "/" + encodeValueUrn(propertyUrn),
            newProperty);
    pathValues.add(op);
    sourceScopedKeys.put(op, SOURCE_VALUES_APK);
    return this;
  }

  public StructuredPropertiesPatchBuilder setNumberProperty(
      @Nonnull Urn propertyUrn, @Nullable Integer propertyValue) {
    ObjectNode newProperty = instance.objectNode();
    newProperty.put(URN_KEY, propertyUrn.toString());

    ArrayNode valuesNode = instance.arrayNode();
    ObjectNode propertyValueNode = instance.objectNode();
    propertyValueNode.set("double", instance.numberNode(propertyValue));
    valuesNode.add(propertyValueNode);
    newProperty.set(VALUES_KEY, valuesNode);

    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + "/" + encodeValueUrn(propertyUrn),
            newProperty));
    return this;
  }

  public StructuredPropertiesPatchBuilder setNumberProperty(
      @Nonnull Urn propertyUrn, @Nonnull List<Integer> propertyValues) {
    ObjectNode newProperty = instance.objectNode();
    newProperty.put(URN_KEY, propertyUrn.toString());

    ArrayNode valuesNode = instance.arrayNode();
    propertyValues.forEach(
        propertyValue -> {
          ObjectNode propertyValueNode = instance.objectNode();
          propertyValueNode.set("double", instance.numberNode(propertyValue));
          valuesNode.add(propertyValueNode);
        });
    newProperty.set(VALUES_KEY, valuesNode);

    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + "/" + encodeValueUrn(propertyUrn),
            newProperty));
    return this;
  }

  public StructuredPropertiesPatchBuilder setStringProperty(
      @Nonnull Urn propertyUrn, @Nullable String propertyValue) {
    ObjectNode newProperty = instance.objectNode();
    newProperty.put(URN_KEY, propertyUrn.toString());

    ArrayNode valuesNode = instance.arrayNode();
    ObjectNode propertyValueNode = instance.objectNode();
    propertyValueNode.set("string", instance.textNode(propertyValue));
    valuesNode.add(propertyValueNode);
    newProperty.set(VALUES_KEY, valuesNode);

    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + "/" + encodeValueUrn(propertyUrn),
            newProperty));
    return this;
  }

  public StructuredPropertiesPatchBuilder setStringProperty(
      @Nonnull Urn propertyUrn, @Nonnull List<String> propertyValues) {
    ObjectNode newProperty = instance.objectNode();
    newProperty.put(URN_KEY, propertyUrn.toString());

    ArrayNode valuesNode = instance.arrayNode();
    propertyValues.forEach(
        propertyValue -> {
          ObjectNode propertyValueNode = instance.objectNode();
          propertyValueNode.set("string", instance.textNode(propertyValue));
          valuesNode.add(propertyValueNode);
        });
    newProperty.set(VALUES_KEY, valuesNode);

    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + "/" + encodeValueUrn(propertyUrn),
            newProperty));
    return this;
  }

  public StructuredPropertiesPatchBuilder setProperty(
      @Nonnull Urn propertyUrn,
      @Nonnull PrimitivePropertyValueArray propertyValues,
      @Nonnull AuditStamp lastModified) {
    return setProperty(propertyUrn, propertyValues, null, lastModified);
  }

  public StructuredPropertiesPatchBuilder setProperty(
      @Nonnull Urn propertyUrn,
      @Nonnull PrimitivePropertyValueArray propertyValues,
      @Nullable AuditStamp created,
      @Nonnull AuditStamp lastModified) {
    ObjectNode newProperty = instance.objectNode();
    newProperty.put(URN_KEY, propertyUrn.toString());

    ArrayNode valuesNode = instance.arrayNode();
    propertyValues.forEach(
        propertyValue -> {
          valuesNode.add(toNode(propertyValue));
        });
    newProperty.set(VALUES_KEY, valuesNode);

    if (created != null) {
      newProperty.set(CREATED_KEY, toNode(created));
    }
    newProperty.set(LAST_MODIFIED_KEY, toNode(lastModified));

    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + "/" + encodeValueUrn(propertyUrn),
            newProperty));
    return this;
  }

  private static ObjectNode toNode(AuditStamp stamp) {
    return instance
        .objectNode()
        .put(TIME_KEY, stamp.getTime())
        .put(ACTOR_KEY, stamp.getActor().toString());
  }

  /**
   * Builds a single patch MCP.
   *
   * @throws IllegalStateException if source-scoped operations are mixed with others; use {@link
   *     #buildAll()} then
   */
  @Override
  public MetadataChangeProposal build() {
    return withSingleRun(super::build);
  }

  /**
   * Builds one MCP per {@code arrayPrimaryKeys}: the operations without a source in one, the sets
   * and one-value operations of a source in another and the removes of a source in a third.
   * Operations on different properties commute, so each joins the earliest MCP with its key that
   * keeps it after every earlier operation on the same property; an extra MCP is only needed when
   * one property alternates between the kinds.
   */
  @Override
  public List<MetadataChangeProposal> buildAll() {
    if (pathValues.isEmpty()) {
      throw new IllegalArgumentException("No patches specified.");
    }
    List<List<ImmutableTriple<String, String, JsonNode>>> groups = new ArrayList<>();
    List<Map<String, List<String>>> groupKeys = new ArrayList<>();
    Map<String, Integer> lastGroupForProperty = new HashMap<>();
    for (ImmutableTriple<String, String, JsonNode> op : pathValues) {
      Map<String, List<String>> keys = keysOf(op);
      String property = propertySegment(op.getMiddle());
      int target = -1;
      for (int i = lastGroupForProperty.getOrDefault(property, 0); i < groups.size(); i++) {
        if (groupKeys.get(i).equals(keys)) {
          target = i;
          break;
        }
      }
      if (target < 0) {
        groups.add(new ArrayList<>());
        groupKeys.add(keys);
        target = groups.size() - 1;
      }
      groups.get(target).add(op);
      lastGroupForProperty.put(property, target);
    }

    List<MetadataChangeProposal> result = new ArrayList<>();
    List<ImmutableTriple<String, String, JsonNode>> allOps = pathValues;
    try {
      for (int i = 0; i < groups.size(); i++) {
        pathValues = groups.get(i);
        arrayPrimaryKeysOverride = groupKeys.get(i);
        result.add(super.build());
      }
    } finally {
      pathValues = allOps;
      arrayPrimaryKeysOverride = null;
    }
    return result;
  }

  private Map<String, List<String>> keysOf(ImmutableTriple<String, String, JsonNode> op) {
    return sourceScopedKeys.getOrDefault(op, PROPERTY_APK);
  }

  // The encoded property urn in /properties/<urn>[/...].
  private static String propertySegment(String path) {
    return path.split("/", -1)[2];
  }

  @Override
  public GenericJsonPatch getJsonPatch() {
    return withSingleRun(super::getJsonPatch);
  }

  // Runs a single-envelope build with the key that matches the ops; mixed ops need buildAll().
  private <R> R withSingleRun(Supplier<R> buildEnvelope) {
    Set<Map<String, List<String>>> keys =
        pathValues.stream().map(this::keysOf).collect(Collectors.toSet());
    if (keys.size() > 1) {
      throw new IllegalStateException(
          "Cannot build a single patch that mixes source-scoped operations with other structured "
              + "property operations; they need different arrayPrimaryKeys. Use buildAll().");
    }
    arrayPrimaryKeysOverride = keys.isEmpty() ? null : keys.iterator().next();
    try {
      return buildEnvelope.get();
    } finally {
      arrayPrimaryKeysOverride = null;
    }
  }

  @Override
  protected Map<String, List<String>> getArrayPrimaryKeys() {
    return PROPERTY_APK;
  }

  @Override
  protected String getAspectName() {
    return STRUCTURED_PROPERTIES_ASPECT_NAME;
  }

  @Override
  protected String getEntityType() {
    if (this.targetEntityUrn == null) {
      throw new IllegalStateException(
          "Target Entity Urn must be set to determine entity type before building Patch.");
    }
    return this.targetEntityUrn.getEntityType();
  }
}
