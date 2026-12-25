package com.linkedin.metadata.timeline.data.entity;

import static io.datahubproject.metadata.context.ObjectMapperContext.defaultMapper;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.google.common.collect.ImmutableMap;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.timeline.data.ChangeCategory;
import com.linkedin.metadata.timeline.data.ChangeEvent;
import com.linkedin.metadata.timeline.data.ChangeOperation;
import com.linkedin.metadata.timeline.data.SemanticChangeType;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import java.util.List;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Value;
import lombok.experimental.NonFinal;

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
      StructuredPropertyValueAssignment structuredPropertyValueAssignment,
      @Nullable Urn attributionSource,
      @Nullable List<PrimitivePropertyValue> removedPropertyValues) {
    super(
        entityUrn,
        category,
        operation,
        modifier,
        buildParameters(
            structuredPropertyValueAssignment, attributionSource, removedPropertyValues),
        auditStamp,
        semVerChange,
        description);
  }

  private static ImmutableMap<String, Object> buildParameters(
      StructuredPropertyValueAssignment structuredPropertyValueAssignment,
      @Nullable Urn attributionSource,
      @Nullable List<PrimitivePropertyValue> removedPropertyValues) {
    ImmutableMap.Builder<String, Object> parameters = new ImmutableMap.Builder<>();
    parameters
        .put("propertyUrn", structuredPropertyValueAssignment.getPropertyUrn().toString())
        .put("propertyValues", toJson(structuredPropertyValueAssignment.getValues()))
        .put(
            "sourceDetails",
            ChangeEventParameterUtils.serializeSourceDetail(
                structuredPropertyValueAssignment.getAttribution()));
    if (attributionSource != null) {
      parameters.put("attributionSource", attributionSource.toString());
    }
    if (removedPropertyValues != null) {
      parameters.put("removedPropertyValues", toJson(removedPropertyValues));
    }
    return parameters.build();
  }

  private static String toJson(List<PrimitivePropertyValue> values) {
    ArrayNode arrayNode = defaultMapper.createArrayNode();
    values.forEach(
        value -> {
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
        });
    return arrayNode.toString();
  }
}
