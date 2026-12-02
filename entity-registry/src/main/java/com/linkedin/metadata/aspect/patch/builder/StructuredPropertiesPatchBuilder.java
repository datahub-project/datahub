package com.linkedin.metadata.aspect.patch.builder;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.structured.PrimitivePropertyValueArray;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.ImmutableTriple;

public class StructuredPropertiesPatchBuilder
    extends AbstractMultiFieldPatchBuilder<StructuredPropertiesPatchBuilder> {

  private static final String BASE_PATH = "/properties";
  private static final String URN_KEY = "propertyUrn";
  private static final String VALUES_KEY = "values";
  private static final String LAST_MODIFIED_KEY = "lastModified";
  private static final String TIME_KEY = "time";
  private static final String ACTOR_KEY = "actor";
  private static final String ATTRIBUTION_SOURCE_KEY = "attribution\u241fsource";

  /**
   * The server keeps at most one entry per property, so sets and whole-property removes are keyed
   * on the property urn alone: a set replaces the existing entry whoever wrote it.
   */
  private static final Map<String, List<String>> PROPERTY_APK =
      Collections.singletonMap("properties", Collections.singletonList(URN_KEY));

  /** A source-scoped remove keys on the source too, so it only matches that source's entry. */
  private static final Map<String, List<String>> SOURCE_REMOVE_APK =
      Collections.singletonMap(
          "properties",
          Collections.unmodifiableList(Arrays.asList(URN_KEY, ATTRIBUTION_SOURCE_KEY)));

  /** The source-scoped removes in {@link #pathValues}, which otherwise keeps every op in order. */
  private final Set<ImmutableTriple<String, String, JsonNode>> sourceRemoveOps =
      Collections.newSetFromMap(new IdentityHashMap<>());

  /**
   * Remove a property from a structured properties aspect. If the property doesn't exist, this is a
   * no-op.
   *
   * @param propertyUrn
   * @return
   */
  public StructuredPropertiesPatchBuilder removeProperty(Urn propertyUrn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.REMOVE.getValue(), BASE_PATH + "/" + propertyUrn, null));
    return this;
  }

  /**
   * Removes the property only if {@code attributionSource} wrote it.
   *
   * <p>This needs a different {@code arrayPrimaryKeys} from the other operations, so {@link
   * #build()} rejects a builder that mixes them; use {@link #buildAll()}, which sends them as
   * separate MCPs in call order.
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
    sourceRemoveOps.add(op);
    return this;
  }

  /**
   * @deprecated the attribution source is not recorded on the stored value, so this behaves like
   *     {@link #setStringProperty(Urn, String)}.
   */
  @Deprecated
  public StructuredPropertiesPatchBuilder setStringProperty(
      @Nonnull Urn propertyUrn, @Nullable String propertyValue, @Nonnull Urn attributionSource) {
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
          ObjectNode propertyValueNode = instance.objectNode();
          if (propertyValue.isString()) {
            propertyValueNode.set("string", instance.textNode(propertyValue.getString()));
          } else {
            propertyValueNode.set("double", instance.numberNode(propertyValue.getDouble()));
          }
          valuesNode.add(propertyValueNode);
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

  /**
   * Builds a single patch MCP.
   *
   * @throws IllegalStateException if source-scoped removes are mixed with other operations; use
   *     {@link #buildAll()} then
   */
  @Override
  public MetadataChangeProposal build() {
    return withSingleRun(super::build);
  }

  /**
   * Builds one MCP per run of consecutive operations that share an {@code arrayPrimaryKeys}, so the
   * MCPs apply in call order.
   */
  @Override
  public List<MetadataChangeProposal> buildAll() {
    if (pathValues.isEmpty()) {
      throw new IllegalArgumentException("No patches specified.");
    }
    List<MetadataChangeProposal> result = new ArrayList<>();
    List<ImmutableTriple<String, String, JsonNode>> allOps = pathValues;
    try {
      int start = 0;
      while (start < allOps.size()) {
        boolean sourceScoped = sourceRemoveOps.contains(allOps.get(start));
        int end = start + 1;
        while (end < allOps.size() && sourceRemoveOps.contains(allOps.get(end)) == sourceScoped) {
          end++;
        }
        pathValues = new ArrayList<>(allOps.subList(start, end));
        arrayPrimaryKeysOverride = sourceScoped ? SOURCE_REMOVE_APK : null;
        result.add(super.build());
        start = end;
      }
    } finally {
      pathValues = allOps;
      arrayPrimaryKeysOverride = null;
    }
    return result;
  }

  @Override
  public GenericJsonPatch getJsonPatch() {
    return withSingleRun(super::getJsonPatch);
  }

  // Runs a single-envelope build with the key that matches the ops; mixed ops need buildAll().
  private <R> R withSingleRun(Supplier<R> buildEnvelope) {
    if (sourceRemoveOps.isEmpty()) {
      return buildEnvelope.get();
    }
    if (sourceRemoveOps.size() != pathValues.size()) {
      throw new IllegalStateException(
          "Cannot build a single patch that mixes source-scoped removes with other structured "
              + "property operations; they need different arrayPrimaryKeys. Use buildAll().");
    }
    arrayPrimaryKeysOverride = SOURCE_REMOVE_APK;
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
