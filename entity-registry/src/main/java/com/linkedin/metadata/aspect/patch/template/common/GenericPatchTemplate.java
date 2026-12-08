package com.linkedin.metadata.aspect.patch.template.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.template.ArrayMergingTemplate;
import com.linkedin.metadata.aspect.patch.template.TemplateUtil;
import jakarta.json.JsonPatch;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import lombok.Builder;

@Builder
public class GenericPatchTemplate<T extends RecordTemplate> implements ArrayMergingTemplate<T> {

  @Nonnull private final GenericJsonPatch genericJsonPatch;
  @Nonnull private final Class<T> templateType;
  @Nonnull private final T templateDefault;

  @Nonnull
  @Override
  public Class<T> getTemplateType() {
    return templateType;
  }

  @Nonnull
  @Override
  public T getDefault() {
    return templateDefault;
  }

  @Nonnull
  @Override
  public JsonNode transformFields(final JsonNode baseNode) {
    JsonNode transformedNode = baseNode;
    for (Map.Entry<String, List<String>> composite :
        genericJsonPatch.getArrayPrimaryKeys().entrySet()) {
      transformedNode = arrayFieldToMap(transformedNode, composite.getKey(), composite.getValue());
    }
    return transformedNode;
  }

  @Nonnull
  @Override
  public JsonNode rebaseFields(JsonNode patched) {
    JsonNode transformedNode = patched;
    for (Map.Entry<String, List<String>> composite :
        genericJsonPatch.getArrayPrimaryKeys().entrySet()) {
      transformedNode =
          transformedMapToArray(transformedNode, composite.getKey(), composite.getValue());
    }
    return transformedNode;
  }

  /**
   * Without a template that knows the aspect's arrays, a missing parent is created from the schema,
   * so the first {@code add /items/-} on an aspect without {@code items} appends to a new array.
   */
  @Override
  public JsonNode populateParents(JsonNode transformed, JsonPatch jsonPatch) {
    return TemplateUtil.populateTopLevelKeys(
        transformed,
        jsonPatch,
        templateDefault.schema(),
        genericJsonPatch.getArrayPrimaryKeys().keySet());
  }

  public T applyPatch(RecordTemplate recordTemplate) throws IOException {
    return applyPatch(recordTemplate, genericJsonPatch.getJsonPatch());
  }
}
