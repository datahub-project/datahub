package com.linkedin.metadata.aspect.patch.template.common;

import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.aspect.patch.template.ArrayMergingTemplate;
import com.linkedin.metadata.aspect.patch.template.TemplateUtil;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.AttributedPropertyValueArray;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import jakarta.json.Json;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonPatch;
import jakarta.json.JsonValue;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Patches the {@code structuredProperties} aspect. Besides plain JSON patch, it understands:
 *
 * <ul>
 *   <li>{@code add /properties/<urn>} (also with an empty last segment): sets the property's
 *       applied values, keeping what each source assigned.
 *   <li>{@code add /properties/<urn>/<source>}: replaces every value {@code <source>} assigned,
 *       applied or not.
 *   <li>{@code remove /properties/<urn>/<source>}: drops every value {@code <source>} assigned.
 *   <li>{@code remove /properties/<urn>}: removes the property.
 * </ul>
 *
 * <p>{@code StructuredPropertiesSyncMutator} then derives the applied values from what each source
 * assigned, or the other way around.
 */
public class StructuredPropertiesTemplate implements ArrayMergingTemplate<StructuredProperties> {

  private static final String PROPERTIES_FIELD_NAME = "properties";
  private static final String URN_FIELD_NAME = "propertyUrn";
  private static final String VALUES_FIELD_NAME = "values";
  private static final String ATTRIBUTION_FIELD_NAME = "attribution";
  private static final String ATTRIBUTION_SOURCE_KEY =
      ATTRIBUTION_FIELD_NAME + UNIT_SEPARATOR_DELIMITER + "source";

  private static final Set<Map<String, List<String>>> CLAIMED_ARRAY_PRIMARY_KEYS =
      Set.of(
          Map.of(PROPERTIES_FIELD_NAME, List.of(URN_FIELD_NAME)),
          Map.of(PROPERTIES_FIELD_NAME, List.of(URN_FIELD_NAME, ATTRIBUTION_SOURCE_KEY)));

  @Override
  public StructuredProperties getSubtype(RecordTemplate recordTemplate) throws ClassCastException {
    if (recordTemplate instanceof StructuredProperties) {
      return (StructuredProperties) recordTemplate;
    }
    throw new ClassCastException("Unable to cast RecordTemplate to StructuredProperties");
  }

  @Override
  public Class<StructuredProperties> getTemplateType() {
    return StructuredProperties.class;
  }

  @Nonnull
  @Override
  public StructuredProperties getDefault() {
    StructuredProperties structuredProperties = new StructuredProperties();
    structuredProperties.setProperties(new StructuredPropertyValueAssignmentArray());
    return structuredProperties;
  }

  @Override
  public boolean appliesArrayPrimaryKeys(@Nonnull Map<String, List<String>> arrayPrimaryKeys) {
    return CLAIMED_ARRAY_PRIMARY_KEYS.contains(arrayPrimaryKeys);
  }

  @Override
  public StructuredProperties applyPatch(RecordTemplate recordTemplate, JsonPatch jsonPatch)
      throws JsonProcessingException {
    TemplateUtil.validatePatch(jsonPatch);
    StructuredProperties current = copy(getSubtype(recordTemplate));
    JsonArrayBuilder pending = Json.createArrayBuilder();
    boolean hasPending = false;
    for (JsonValue value : jsonPatch.toJsonArray()) {
      JsonObject op = value.asJsonObject();
      PropertyPath path = PropertyPath.parse(op.getString("path", ""));
      String opName = op.getString("op", "");
      boolean add = PatchOperationType.ADD.getValue().equals(opName);
      boolean remove = PatchOperationType.REMOVE.getValue().equals(opName);
      boolean objectValue =
          op.containsKey("value") && op.get("value").getValueType() == JsonValue.ValueType.OBJECT;
      if (path == null || !(add || remove) || (add && !objectValue)) {
        pending.add(op);
        hasPending = true;
        continue;
      }
      if (hasPending) {
        current = applyJsonPatch(current, pending);
        pending = Json.createArrayBuilder();
        hasPending = false;
      }
      if (path.source() == null) {
        if (add) {
          setApplied(current, path.propertyUrn(), op.get("value"));
        } else {
          removeProperty(current, path.propertyUrn());
        }
      } else if (add) {
        setSourceValues(current, path.propertyUrn(), path.source(), op.get("value"));
      } else {
        removeSourceValues(current, path.propertyUrn(), path.source());
      }
    }
    return hasPending ? applyJsonPatch(current, pending) : current;
  }

  private StructuredProperties applyJsonPatch(
      StructuredProperties current, JsonArrayBuilder operations) throws JsonProcessingException {
    return ArrayMergingTemplate.super.applyPatch(current, Json.createPatch(operations.build()));
  }

  @Nonnull
  @Override
  public JsonNode transformFields(JsonNode baseNode) {
    return arrayFieldToMap(
        baseNode, PROPERTIES_FIELD_NAME, Collections.singletonList(URN_FIELD_NAME));
  }

  @Nonnull
  @Override
  public JsonNode rebaseFields(JsonNode patched) {
    return transformedMapToArray(
        patched, PROPERTIES_FIELD_NAME, Collections.singletonList(URN_FIELD_NAME));
  }

  /**
   * Replaces the entry, but keeps the stored {@code attributedValues} unless the new entry carries
   * its own, so the change reads as a change to the applied values.
   */
  private static void setApplied(
      StructuredProperties aspect, Urn propertyUrn, @Nullable JsonValue value) {
    StructuredPropertyValueAssignment entry =
        RecordUtils.toRecordTemplate(
            StructuredPropertyValueAssignment.class, requireObject(value).toString());
    entry.setPropertyUrn(propertyUrn);
    if (!entry.hasValues()) {
      entry.setValues(new PrimitivePropertyValueArray());
    }
    StructuredPropertyValueAssignment stored = find(aspect, propertyUrn);
    if (stored != null && stored.hasAttributedValues() && !entry.hasAttributedValues()) {
      entry.setAttributedValues(stored.getAttributedValues());
    }
    List<StructuredPropertyValueAssignment> entries = new ArrayList<>(aspect.getProperties());
    int index = entries.indexOf(stored);
    if (index >= 0) {
      entries.set(index, entry);
    } else {
      entries.add(entry);
    }
    aspect.setProperties(new StructuredPropertyValueAssignmentArray(entries));
  }

  private static void removeProperty(StructuredProperties aspect, Urn propertyUrn) {
    List<StructuredPropertyValueAssignment> entries = new ArrayList<>(aspect.getProperties());
    entries.removeIf(entry -> propertyUrn.equals(entry.getPropertyUrn()));
    aspect.setProperties(new StructuredPropertyValueAssignmentArray(entries));
  }

  /**
   * Replaces every value {@code source} assigned with one item per value in the assignment-shaped
   * {@code value}, each carrying its attribution.
   */
  private static void setSourceValues(
      StructuredProperties aspect, Urn propertyUrn, Urn source, @Nullable JsonValue value) {
    JsonObject object = requireObject(value);
    JsonObjectBuilder assignmentJson =
        Json.createObjectBuilder()
            .add(URN_FIELD_NAME, propertyUrn.toString())
            .add(
                VALUES_FIELD_NAME,
                object.containsKey(VALUES_FIELD_NAME)
                    ? object.get(VALUES_FIELD_NAME)
                    : Json.createArrayBuilder().build());
    if (object.containsKey(ATTRIBUTION_FIELD_NAME)
        && object.get(ATTRIBUTION_FIELD_NAME).getValueType() == JsonValue.ValueType.OBJECT) {
      assignmentJson.add(ATTRIBUTION_FIELD_NAME, object.get(ATTRIBUTION_FIELD_NAME));
    }
    StructuredPropertyValueAssignment assignment =
        RecordUtils.toRecordTemplate(
            StructuredPropertyValueAssignment.class, assignmentJson.build().toString());
    // Clients older than per-source values send the source only in the path.
    MetadataAttribution attribution =
        assignment.hasAttribution() ? assignment.getAttribution() : new MetadataAttribution();
    attribution.setSource(source);
    if (!attribution.hasActor()) {
      attribution.setActor(UrnUtils.getUrn(SYSTEM_ACTOR));
    }
    if (!attribution.hasTime()) {
      attribution.setTime(System.currentTimeMillis());
    }

    StructuredPropertyValueAssignment entry = findOrCreate(aspect, propertyUrn);
    List<AttributedPropertyValue> items = StructuredPropertyUtils.getAttributedValues(entry);
    items.removeIf(existing -> source.equals(StructuredPropertyUtils.getSource(existing)));
    new LinkedHashSet<>(assignment.getValues())
        .forEach(
            assigned ->
                items.add(
                    new AttributedPropertyValue()
                        .setValue(assigned)
                        .setAttribution(StructuredPropertyUtils.copy(attribution))));
    entry.setAttributedValues(new AttributedPropertyValueArray(items));
  }

  private static void removeSourceValues(StructuredProperties aspect, Urn propertyUrn, Urn source) {
    StructuredPropertyValueAssignment entry = find(aspect, propertyUrn);
    if (entry == null) {
      return;
    }
    List<AttributedPropertyValue> items = StructuredPropertyUtils.getAttributedValues(entry);
    if (items.removeIf(existing -> source.equals(StructuredPropertyUtils.getSource(existing)))) {
      entry.setAttributedValues(new AttributedPropertyValueArray(items));
    }
  }

  @Nullable
  private static StructuredPropertyValueAssignment find(
      StructuredProperties aspect, Urn propertyUrn) {
    return aspect.getProperties().stream()
        .filter(entry -> propertyUrn.equals(entry.getPropertyUrn()))
        .findFirst()
        .orElse(null);
  }

  /** A new entry starts without applied values; the sync mutator fills them in. */
  private static StructuredPropertyValueAssignment findOrCreate(
      StructuredProperties aspect, Urn propertyUrn) {
    StructuredPropertyValueAssignment entry = find(aspect, propertyUrn);
    if (entry != null) {
      return entry;
    }
    StructuredPropertyValueAssignment created =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(propertyUrn)
            .setValues(new PrimitivePropertyValueArray());
    List<StructuredPropertyValueAssignment> entries = new ArrayList<>(aspect.getProperties());
    entries.add(created);
    aspect.setProperties(new StructuredPropertyValueAssignmentArray(entries));
    return find(aspect, propertyUrn);
  }

  private static JsonObject requireObject(@Nullable JsonValue value) {
    if (value == null || value.getValueType() != JsonValue.ValueType.OBJECT) {
      throw new IllegalArgumentException(
          "A structured property patch must add an object, found: " + value);
    }
    return value.asJsonObject();
  }

  /** Copies the aspect, keeping one entry per property as the keyed JSON patch does. */
  private static StructuredProperties copy(StructuredProperties aspect) {
    try {
      StructuredProperties copy = aspect.copy();
      Map<Urn, StructuredPropertyValueAssignment> entries = new LinkedHashMap<>();
      if (copy.hasProperties()) {
        copy.getProperties().forEach(entry -> entries.put(entry.getPropertyUrn(), entry));
      }
      copy.setProperties(new StructuredPropertyValueAssignmentArray(entries.values()));
      return copy;
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * A path {@code /properties/<urn>} or {@code /properties/<urn>/<source>}; an empty last segment
   * means no source.
   */
  private record PropertyPath(Urn propertyUrn, @Nullable Urn source) {
    private static final String URN_PREFIX = "urn:";

    @Nullable
    static PropertyPath parse(String path) {
      String[] segments = path.split("/", -1);
      if (segments.length < 3
          || segments.length > 4
          || !segments[0].isEmpty()
          || !PROPERTIES_FIELD_NAME.equals(segments[1])
          || !unescape(segments[2]).startsWith(URN_PREFIX)) {
        return null;
      }
      Urn propertyUrn = UrnUtils.getUrn(unescape(segments[2]));
      String source = segments.length == 4 ? unescape(segments[3]) : "";
      if (!source.isEmpty() && !source.startsWith(URN_PREFIX)) {
        return null;
      }
      return new PropertyPath(
          Objects.requireNonNull(propertyUrn), source.isEmpty() ? null : UrnUtils.getUrn(source));
    }

    private static String unescape(String segment) {
      return segment.replace("~1", "/").replace("~0", "~");
    }
  }
}
