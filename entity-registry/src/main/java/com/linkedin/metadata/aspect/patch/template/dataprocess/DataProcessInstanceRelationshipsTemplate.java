package com.linkedin.metadata.aspect.patch.template.dataprocess;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.UrnArray;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataprocess.DataProcessInstanceRelationships;
import com.linkedin.metadata.aspect.patch.template.ArrayMergingTemplate;
import java.util.Collections;
import javax.annotation.Nonnull;

/**
 * Lets a writer set a run's parent template or parent instance without clearing the other, and add
 * upstream instances by URN.
 */
public class DataProcessInstanceRelationshipsTemplate
    implements ArrayMergingTemplate<DataProcessInstanceRelationships> {

  private static final String UPSTREAM_INSTANCES_FIELD_NAME = "upstreamInstances";

  @Override
  public DataProcessInstanceRelationships getSubtype(RecordTemplate recordTemplate)
      throws ClassCastException {
    if (recordTemplate instanceof DataProcessInstanceRelationships) {
      return (DataProcessInstanceRelationships) recordTemplate;
    }
    throw new ClassCastException(
        "Unable to cast RecordTemplate to DataProcessInstanceRelationships");
  }

  @Override
  public Class<DataProcessInstanceRelationships> getTemplateType() {
    return DataProcessInstanceRelationships.class;
  }

  @Nonnull
  @Override
  public DataProcessInstanceRelationships getDefault() {
    DataProcessInstanceRelationships relationships = new DataProcessInstanceRelationships();
    relationships.setUpstreamInstances(new UrnArray());
    return relationships;
  }

  @Nonnull
  @Override
  public JsonNode transformFields(JsonNode baseNode) {
    return arrayFieldToMap(baseNode, UPSTREAM_INSTANCES_FIELD_NAME, Collections.emptyList());
  }

  @Nonnull
  @Override
  public JsonNode rebaseFields(JsonNode patched) {
    return transformedMapToArray(patched, UPSTREAM_INSTANCES_FIELD_NAME, Collections.emptyList());
  }
}
