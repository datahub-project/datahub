package com.linkedin.metadata.aspect.patch.template.common;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.metadata.aspect.patch.template.ArrayMergingTemplate;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Keys {@code properties} by property urn and each entry's {@code allAttributedValues} by source
 * and value, so {@code /properties/<urn>/allAttributedValues/<source>/<value>} is one item. Items
 * without a source are under the empty key.
 */
public class StructuredPropertiesTemplate implements ArrayMergingTemplate<StructuredProperties> {

  private static final String PROPERTIES_FIELD_NAME = "properties";
  private static final String URN_FIELD_NAME = "propertyUrn";
  private static final String VALUES_FIELD_NAME = "values";
  private static final String ATTRIBUTION_FIELD_NAME = "attribution";
  private static final String LAST_MODIFIED_FIELD_NAME = "lastModified";
  private static final String ALL_ATTRIBUTED_VALUES_FIELD_NAME = "allAttributedValues";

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

  @Nonnull
  @Override
  public JsonNode transformFields(JsonNode baseNode) {
    JsonNode transformed =
        arrayFieldToMap(baseNode, PROPERTIES_FIELD_NAME, Collections.singletonList(URN_FIELD_NAME));
    for (JsonNode entry : transformed.get(PROPERTIES_FIELD_NAME)) {
      ObjectNode bySource = instance.objectNode();
      for (JsonNode item : allAttributedValues(entry)) {
        bySource
            .withObjectProperty(item.path(ATTRIBUTION_FIELD_NAME).path("source").asText(""))
            .set(valueKey(item.path("value")), item);
      }
      ((ObjectNode) entry).set(ALL_ATTRIBUTED_VALUES_FIELD_NAME, bySource);
    }
    return transformed;
  }

  @Nonnull
  @Override
  public JsonNode rebaseFields(JsonNode patched) {
    JsonNode rebased = patched.deepCopy();
    Iterator<JsonNode> entries = rebased.path(PROPERTIES_FIELD_NAME).elements();
    while (entries.hasNext()) {
      JsonNode entry = entries.next();
      if (!(entry instanceof ObjectNode fields)) {
        continue;
      }
      for (String field : List.of(LAST_MODIFIED_FIELD_NAME, ATTRIBUTION_FIELD_NAME)) {
        if (fields.path(field).isNull()) {
          fields.remove(field);
        }
      }
      ArrayNode items = instance.arrayNode();
      JsonNode bySource = fields.path(ALL_ATTRIBUTED_VALUES_FIELD_NAME);
      bySource.forEach(sourceItems -> sourceItems.forEach(items::add));
      if (items.isEmpty() && fields.path(VALUES_FIELD_NAME).isEmpty()) {
        // Emptied by a remove, or a remove for a property the aspect doesn't have.
        entries.remove();
        continue;
      }
      if (!bySource.isObject()) {
        continue;
      }
      fields.set(ALL_ATTRIBUTED_VALUES_FIELD_NAME, items);
      fields.withArrayProperty(VALUES_FIELD_NAME);
    }
    return transformedMapToArray(
        rebased, PROPERTIES_FIELD_NAME, Collections.singletonList(URN_FIELD_NAME));
  }

  private static String valueKey(JsonNode value) {
    return StructuredPropertyUtils.getValueKey(
        value.has("double") ? value.get("double").numberValue() : value.path("string").asText());
  }

  /** The entry's items or, for one stored before the field existed, one per value. */
  private static ArrayNode allAttributedValues(JsonNode entry) {
    if (entry.get(ALL_ATTRIBUTED_VALUES_FIELD_NAME) instanceof ArrayNode items) {
      return items;
    }
    ArrayNode items = instance.arrayNode();
    for (JsonNode value : entry.path(VALUES_FIELD_NAME)) {
      ObjectNode item = items.addObject();
      item.set("value", value);
      if (entry.path(ATTRIBUTION_FIELD_NAME).hasNonNull("source")) {
        item.set(ATTRIBUTION_FIELD_NAME, entry.get(ATTRIBUTION_FIELD_NAME));
      }
    }
    return items;
  }
}
