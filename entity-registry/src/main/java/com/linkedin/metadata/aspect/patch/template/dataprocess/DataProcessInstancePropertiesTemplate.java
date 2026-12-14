package com.linkedin.metadata.aspect.patch.template.dataprocess;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataprocess.DataProcessInstanceProperties;
import com.linkedin.metadata.aspect.patch.template.Template;
import javax.annotation.Nonnull;

/**
 * The default lacks the required {@code name} and {@code created}, so a patch that creates the
 * aspect has to set both or the result fails validation.
 */
public class DataProcessInstancePropertiesTemplate
    implements Template<DataProcessInstanceProperties> {

  @Override
  public DataProcessInstanceProperties getSubtype(RecordTemplate recordTemplate)
      throws ClassCastException {
    if (recordTemplate instanceof DataProcessInstanceProperties) {
      return (DataProcessInstanceProperties) recordTemplate;
    }
    throw new ClassCastException("Unable to cast RecordTemplate to DataProcessInstanceProperties");
  }

  @Override
  public Class<DataProcessInstanceProperties> getTemplateType() {
    return DataProcessInstanceProperties.class;
  }

  @Nonnull
  @Override
  public DataProcessInstanceProperties getDefault() {
    DataProcessInstanceProperties properties = new DataProcessInstanceProperties();
    properties.setCustomProperties(new StringMap());
    return properties;
  }

  @Nonnull
  @Override
  public JsonNode transformFields(JsonNode baseNode) {
    return baseNode;
  }

  @Nonnull
  @Override
  public JsonNode rebaseFields(JsonNode patched) {
    return patched;
  }
}
