package com.linkedin.metadata.timeline.data.entity;

import static io.datahubproject.metadata.context.ObjectMapperContext.defaultMapper;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableMap;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.timeline.data.ChangeCategory;
import com.linkedin.metadata.timeline.data.ChangeEvent;
import com.linkedin.metadata.timeline.data.ChangeOperation;
import com.linkedin.metadata.timeline.data.SemanticChangeType;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.PrimitivePropertyValue;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Value;
import lombok.experimental.NonFinal;

/**
 * A change to one structured property on an entity: to its applied values, or to what any
 * attribution source assigned to it, applied or not.
 */
@EqualsAndHashCode(callSuper = true)
@Value
@NonFinal
@Getter
public class StructuredPropertyAssignmentChangeEvent extends ChangeEvent {
  @Builder(builderMethodName = "entityStructuredPropertyAssignmentChangeEventBuilder")
  public StructuredPropertyAssignmentChangeEvent(
      String entityUrn,
      ChangeCategory category,
      ChangeOperation operation,
      String modifier,
      AuditStamp auditStamp,
      SemanticChangeType semVerChange,
      String description,
      Urn propertyUrn,
      List<PrimitivePropertyValue> propertyValues,
      List<AttributedValueChange> attributedValueChanges) {
    super(
        entityUrn,
        category,
        operation,
        modifier,
        buildParameters(propertyUrn, propertyValues, attributedValueChanges),
        auditStamp,
        semVerChange,
        description);
  }

  /**
   * One value an attribution source assigns to the property.
   *
   * @param item the value and its attribution, after the change, or before it when {@code
   *     operation} is REMOVE
   * @param operation ADD or REMOVE when the change added or removed this item, otherwise null
   */
  public record AttributedValueChange(
      @Nonnull AttributedPropertyValue item, @Nullable ChangeOperation operation) {}

  private static ImmutableMap<String, Object> buildParameters(
      Urn propertyUrn,
      List<PrimitivePropertyValue> propertyValues,
      List<AttributedValueChange> attributedValueChanges) {
    ArrayNode allAttributedValues = defaultMapper.createArrayNode();
    for (AttributedValueChange change : attributedValueChanges) {
      AttributedPropertyValue item = change.item();
      Urn source = StructuredPropertyUtils.getSource(item);
      ObjectNode attributed = allAttributedValues.addObject();
      attributed.put("source", source == null ? null : source.toString());
      attributed.set("value", toJson(item.getValue()));
      if (change.operation() != null) {
        attributed.put("operation", change.operation().toString());
      }
      if (item.hasAttribution()
          && item.getAttribution().hasSourceDetail()
          && !item.getAttribution().getSourceDetail().isEmpty()) {
        attributed.set(
            "sourceDetails", defaultMapper.valueToTree(item.getAttribution().getSourceDetail()));
      }
    }

    List<AttributedValueChange> changed =
        attributedValueChanges.stream().filter(change -> change.operation() != null).toList();
    boolean oneSourceChanged =
        changed.stream()
                .map(
                    change -> Optional.ofNullable(StructuredPropertyUtils.getSource(change.item())))
                .distinct()
                .count()
            == 1;
    MetadataAttribution changedAttribution =
        oneSourceChanged
            ? changed.stream()
                .map(AttributedValueChange::item)
                .filter(AttributedPropertyValue::hasAttribution)
                .map(AttributedPropertyValue::getAttribution)
                .findFirst()
                .orElse(null)
            : null;

    return new ImmutableMap.Builder<String, Object>()
        .put("propertyUrn", propertyUrn.toString())
        .put("propertyValues", toJson(propertyValues).toString())
        // Consumers that read one set of source details per event get those of the source that
        // changed. A change to several sources at once has no single answer.
        .put("sourceDetails", ChangeEventParameterUtils.serializeSourceDetail(changedAttribution))
        .put("allAttributedValues", allAttributedValues.toString())
        .build();
  }

  private static ArrayNode toJson(Collection<PrimitivePropertyValue> values) {
    ArrayNode arrayNode = defaultMapper.createArrayNode();
    values.forEach(value -> arrayNode.add(toJson(value)));
    return arrayNode;
  }

  private static JsonNode toJson(PrimitivePropertyValue value) {
    if (value == null) {
      throw new IllegalArgumentException("StructuredPropertyValueAssignment values cannot be null");
    }
    if (value.isString()) {
      return JsonNodeFactory.instance.textNode(value.getString());
    } else if (value.isDouble()) {
      return JsonNodeFactory.instance.numberNode(value.getDouble());
    } else if (value.isNull()) {
      return JsonNodeFactory.instance.nullNode();
    }
    throw new RuntimeException("Unsupported structured property value type: " + value);
  }
}
