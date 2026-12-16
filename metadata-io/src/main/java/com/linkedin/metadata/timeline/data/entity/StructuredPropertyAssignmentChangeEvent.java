package com.linkedin.metadata.timeline.data.entity;

import static io.datahubproject.metadata.context.ObjectMapperContext.defaultMapper;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ImmutableMap;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.timeline.data.ChangeCategory;
import com.linkedin.metadata.timeline.data.ChangeEvent;
import com.linkedin.metadata.timeline.data.ChangeOperation;
import com.linkedin.metadata.timeline.data.SemanticChangeType;
import com.linkedin.structured.AttributedPropertyValues;
import com.linkedin.structured.PrimitivePropertyValue;
import java.util.Collection;
import java.util.List;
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
      List<SourceChange> sourceChanges) {
    super(
        entityUrn,
        category,
        operation,
        modifier,
        buildParameters(propertyUrn, propertyValues, sourceChanges),
        auditStamp,
        semVerChange,
        description);
  }

  /**
   * What one attribution source assigned to the property.
   *
   * @param values the source's values after the change, or before it when {@code operation} is
   *     REMOVE
   * @param operation how the change affected this source, or null when it left the source alone
   */
  public record SourceChange(
      @Nonnull AttributedPropertyValues values, @Nullable ChangeOperation operation) {}

  private static ImmutableMap<String, Object> buildParameters(
      Urn propertyUrn,
      List<PrimitivePropertyValue> propertyValues,
      List<SourceChange> sourceChanges) {
    ArrayNode attributedValues = defaultMapper.createArrayNode();
    for (SourceChange sourceChange : sourceChanges) {
      Urn source = StructuredPropertyUtils.getSource(sourceChange.values());
      ObjectNode attributed = attributedValues.addObject();
      attributed.put("source", source == null ? null : source.toString());
      if (sourceChange.operation() != null) {
        attributed.put("operation", sourceChange.operation().toString());
      }
      attributed.set("values", toJson(sourceChange.values().getValues()));
    }

    List<SourceChange> changed =
        sourceChanges.stream().filter(sourceChange -> sourceChange.operation() != null).toList();
    AttributedPropertyValues soleChange = changed.size() == 1 ? changed.get(0).values() : null;

    return new ImmutableMap.Builder<String, Object>()
        .put("propertyUrn", propertyUrn.toString())
        .put("propertyValues", toJson(propertyValues).toString())
        // Consumers that read one set of source details per event get those of the source that
        // changed. A change to several sources at once has no single answer.
        .put(
            "sourceDetails",
            ChangeEventParameterUtils.serializeSourceDetail(
                soleChange != null && soleChange.hasAttribution()
                    ? soleChange.getAttribution()
                    : null))
        .put("attributedValues", attributedValues.toString())
        .build();
  }

  private static ArrayNode toJson(Collection<PrimitivePropertyValue> values) {
    ArrayNode arrayNode = defaultMapper.createArrayNode();
    for (PrimitivePropertyValue value : values) {
      if (value == null) {
        throw new IllegalArgumentException(
            "StructuredPropertyValueAssignment values cannot be null");
      }
      if (value.isString()) {
        arrayNode.add(value.getString());
      } else if (value.isDouble()) {
        arrayNode.add(value.getDouble());
      } else if (value.isNull()) {
        arrayNode.addNull();
      } else {
        throw new RuntimeException("Unsupported structured property value type: " + value);
      }
    }
    return arrayNode;
  }
}
