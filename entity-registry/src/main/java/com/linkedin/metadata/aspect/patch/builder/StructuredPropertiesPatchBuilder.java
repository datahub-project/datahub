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
import com.linkedin.mxe.MetadataChangeProposal;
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
  private static final String ATTRIBUTION_KEY = "attribution";
  private static final String SOURCE_KEY = "source";
  private static final String ATTRIBUTION_SOURCE_KEY = "attribution\u241fsource";

  /**
   * Sets and whole-property removes are keyed on the property urn alone: they address the
   * property's applied values, whichever source assigned them.
   */
  private static final Map<String, List<String>> PROPERTY_APK =
      Collections.singletonMap("properties", Collections.singletonList(URN_KEY));

  /** Source-scoped operations key on the source too: they address what that source assigned. */
  private static final Map<String, List<String>> SOURCE_APK =
      Collections.singletonMap(
          "properties",
          Collections.unmodifiableList(Arrays.asList(URN_KEY, ATTRIBUTION_SOURCE_KEY)));

  /** The source-scoped ops in {@link #pathValues}, which otherwise keeps every op in order. */
  private final Set<ImmutableTriple<String, String, JsonNode>> sourceScopedOps =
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
   * Removes the values {@code attributionSource} assigned to the property. If they applied, the
   * values another source assigned, if any, apply instead.
   *
   * <p>This needs a different {@code arrayPrimaryKeys} from the operations without a source, so
   * {@link #build()} rejects a builder given both; use {@link #buildAll()}, which sends them as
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
    sourceScopedOps.add(op);
    return this;
  }

  /**
   * Sets the value {@code attributionSource} assigns to the property. Values another source
   * assigned are kept; whether this value applies depends on the property's cardinality and on
   * which source takes precedence. A value set without a source, for example in the UI, takes
   * precedence over it on a single-valued property.
   *
   * <p>This needs a different {@code arrayPrimaryKeys} from the operations without a source, so
   * {@link #build()} rejects a builder given both; use {@link #buildAll()}.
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

    ObjectNode attribution = instance.objectNode();
    attribution.put(SOURCE_KEY, attributionSource.toString());
    attribution.put(ACTOR_KEY, SYSTEM_ACTOR);
    attribution.put(TIME_KEY, System.currentTimeMillis());
    newProperty.set(ATTRIBUTION_KEY, attribution);

    ImmutableTriple<String, String, JsonNode> op =
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH
                + "/"
                + encodeValueUrn(propertyUrn)
                + "/"
                + encodeValue(attributionSource.toString()),
            newProperty);
    pathValues.add(op);
    sourceScopedOps.add(op);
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
   * @throws IllegalStateException if source-scoped operations are mixed with other operations; use
   *     {@link #buildAll()} then
   */
  @Override
  public MetadataChangeProposal build() {
    return withSingleRun(super::build);
  }

  /**
   * Builds one MCP per {@code arrayPrimaryKeys}: the operations without a source in one, the
   * source-scoped ones in another. Operations on different properties commute, so each joins the
   * earliest MCP with its key that keeps it after every earlier operation on the same property; an
   * extra MCP is only needed when one property alternates between the two kinds.
   */
  @Override
  public List<MetadataChangeProposal> buildAll() {
    if (pathValues.isEmpty()) {
      throw new IllegalArgumentException("No patches specified.");
    }
    List<List<ImmutableTriple<String, String, JsonNode>>> groups = new ArrayList<>();
    List<Boolean> groupIsSourceScoped = new ArrayList<>();
    Map<String, Integer> lastGroupForProperty = new HashMap<>();
    for (ImmutableTriple<String, String, JsonNode> op : pathValues) {
      boolean sourceScoped = sourceScopedOps.contains(op);
      String property = propertySegment(op.getMiddle());
      int target = -1;
      for (int i = lastGroupForProperty.getOrDefault(property, 0); i < groups.size(); i++) {
        if (groupIsSourceScoped.get(i) == sourceScoped) {
          target = i;
          break;
        }
      }
      if (target < 0) {
        groups.add(new ArrayList<>());
        groupIsSourceScoped.add(sourceScoped);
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
        arrayPrimaryKeysOverride = groupIsSourceScoped.get(i) ? SOURCE_APK : null;
        result.add(super.build());
      }
    } finally {
      pathValues = allOps;
      arrayPrimaryKeysOverride = null;
    }
    return result;
  }

  // The encoded property urn in /properties/<urn>[/<source>].
  private static String propertySegment(String path) {
    return path.split("/", -1)[2];
  }

  @Override
  public GenericJsonPatch getJsonPatch() {
    return withSingleRun(super::getJsonPatch);
  }

  // Runs a single-envelope build with the key that matches the ops; mixed ops need buildAll().
  private <R> R withSingleRun(Supplier<R> buildEnvelope) {
    if (sourceScopedOps.isEmpty()) {
      return buildEnvelope.get();
    }
    if (sourceScopedOps.size() != pathValues.size()) {
      throw new IllegalStateException(
          "Cannot build a single patch that mixes source-scoped operations with other structured "
              + "property operations; they need different arrayPrimaryKeys. Use buildAll().");
    }
    arrayPrimaryKeysOverride = SOURCE_APK;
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
