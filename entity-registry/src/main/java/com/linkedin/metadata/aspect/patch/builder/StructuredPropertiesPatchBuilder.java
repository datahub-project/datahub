package com.linkedin.metadata.aspect.patch.builder;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.ImmutableTriple;

/**
 * Patches structured properties. Operations that name a source, or add or remove single values,
 * need a server with per-source values; {@code DataHubClientV2} rewrites them for older ones.
 */
public class StructuredPropertiesPatchBuilder
    extends AbstractMultiFieldPatchBuilder<StructuredPropertiesPatchBuilder> {

  private static final String BASE_PATH = "/properties";
  private static final String URN_KEY = "propertyUrn";
  private static final String VALUES_KEY = "values";
  private static final String LAST_MODIFIED_KEY = "lastModified";
  private static final String TIME_KEY = "time";
  private static final String ACTOR_KEY = "actor";

  /**
   * Removes the property: every source's values. If the property doesn't exist, this is a no-op.
   */
  public StructuredPropertiesPatchBuilder removeProperty(Urn propertyUrn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.REMOVE.getValue(), BASE_PATH + "/" + propertyUrn, null));
    return this;
  }

  /** Removes all the values {@code attributionSource} assigns to the property. */
  public StructuredPropertiesPatchBuilder removeProperty(
      @Nonnull Urn propertyUrn, @Nonnull Urn attributionSource) {
    return addOp(PatchOperationType.REMOVE, sourcePath(propertyUrn, attributionSource), null);
  }

  /**
   * Adds a value to the ones {@code attributionSource}, or writers without a source when null,
   * assigned to the property, and keeps every other value. On a single-valued property only one
   * value applies; a source's others are stored as backups.
   */
  public StructuredPropertiesPatchBuilder addPropertyValue(
      @Nonnull Urn propertyUrn,
      @Nonnull PrimitivePropertyValue value,
      @Nullable Urn attributionSource) {
    return addOp(
        PatchOperationType.ADD,
        valuePath(propertyUrn, attributionSource, value),
        itemNode(value, attributionSource));
  }

  /**
   * Removes one of the values {@code attributionSource}, or writers without a source when null,
   * assigned to the property.
   */
  public StructuredPropertiesPatchBuilder removePropertyValue(
      @Nonnull Urn propertyUrn,
      @Nonnull PrimitivePropertyValue value,
      @Nullable Urn attributionSource) {
    return addOp(PatchOperationType.REMOVE, valuePath(propertyUrn, attributionSource, value), null);
  }

  /**
   * Removes the values {@code attributionSource}, or writers without a source when null, assigned
   * to the property, and keeps every other value.
   */
  public StructuredPropertiesPatchBuilder removePropertyValues(
      @Nonnull Urn propertyUrn, @Nullable Urn attributionSource) {
    return addOp(PatchOperationType.REMOVE, sourcePath(propertyUrn, attributionSource), null);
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
    ArrayNode valuesNode = instance.arrayNode();
    values.forEach(value -> valuesNode.add(toNode(value)));
    ObjectNode stamp =
        instance
            .objectNode()
            .put(TIME_KEY, auditStamp.getTime())
            .put(ACTOR_KEY, auditStamp.getActor().toString());
    ObjectNode attribution =
        stamp.deepCopy().put("source", StructuredPropertyUtils.UI_SOURCE_URN.toString());
    String entry = BASE_PATH + "/" + encodeValueUrn(propertyUrn) + "/";
    addOp(PatchOperationType.ADD, entry + VALUES_KEY, valuesNode);
    addOp(PatchOperationType.ADD, entry + "attribution", attribution);
    return addOp(PatchOperationType.ADD, entry + LAST_MODIFIED_KEY, stamp);
  }

  private StructuredPropertiesPatchBuilder addOp(
      PatchOperationType operation, String path, @Nullable JsonNode value) {
    ImmutableTriple<String, String, JsonNode> op =
        ImmutableTriple.of(operation.getValue(), path, value);
    pathValues.add(op);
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
    return sourcePath(propertyUrn, source) + "/" + encodeValue(valueKey(value));
  }

  private static String valueKey(PrimitivePropertyValue value) {
    Object member = value.isString() ? value.getString() : value.getDouble();
    return StructuredPropertyUtils.getValueKey(member);
  }

  private static ObjectNode itemNode(PrimitivePropertyValue value, @Nullable Urn source) {
    ObjectNode item = instance.objectNode();
    item.set("value", toNode(value));
    if (source != null) {
      item.set("attribution", attributionNode(source));
    }
    return item;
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
      @Nonnull Urn propertyUrn, @Nonnull String propertyValue, @Nonnull Urn attributionSource) {
    PrimitivePropertyValue value = PrimitivePropertyValue.create(propertyValue);
    ObjectNode items = instance.objectNode();
    items.set(valueKey(value), itemNode(value, attributionSource));
    return addOp(PatchOperationType.ADD, sourcePath(propertyUrn, attributionSource), items);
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
    ObjectNode newProperty = instance.objectNode();
    newProperty.put(URN_KEY, propertyUrn.toString());

    ArrayNode valuesNode = instance.arrayNode();
    propertyValues.forEach(
        propertyValue -> {
          valuesNode.add(toNode(propertyValue));
        });
    newProperty.set(VALUES_KEY, valuesNode);

    ObjectNode lastModifiedValue = instance.objectNode();
    lastModifiedValue.put(TIME_KEY, lastModified.getTime());
    lastModifiedValue.put(ACTOR_KEY, lastModified.getActor().toString());
    newProperty.set(LAST_MODIFIED_KEY, lastModifiedValue);

    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + "/" + encodeValueUrn(propertyUrn),
            newProperty));
    return this;
  }

  @Override
  protected Map<String, List<String>> getArrayPrimaryKeys() {
    return Collections.singletonMap("properties", Collections.singletonList(URN_KEY));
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
