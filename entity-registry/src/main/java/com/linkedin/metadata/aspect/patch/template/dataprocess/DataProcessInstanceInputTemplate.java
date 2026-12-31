package com.linkedin.metadata.aspect.patch.template.dataprocess;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.EdgeArray;
import com.linkedin.common.UrnArray;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataprocess.DataProcessInstanceInput;
import com.linkedin.metadata.aspect.patch.template.ArrayMergingTemplate;
import java.util.Collections;
import javax.annotation.Nonnull;

/**
 * Lets a writer add inputs to a run without replacing the ones an earlier write set: {@code inputs}
 * is merged by URN and {@code inputEdges} by destination URN.
 */
public class DataProcessInstanceInputTemplate
    implements ArrayMergingTemplate<DataProcessInstanceInput> {

  private static final String URNS_FIELD_NAME = "inputs";
  private static final String EDGES_FIELD_NAME = "inputEdges";
  private static final String DESTINATION_URN_FIELD_NAME = "destinationUrn";

  @Override
  public DataProcessInstanceInput getSubtype(RecordTemplate recordTemplate)
      throws ClassCastException {
    if (recordTemplate instanceof DataProcessInstanceInput) {
      return (DataProcessInstanceInput) recordTemplate;
    }
    throw new ClassCastException("Unable to cast RecordTemplate to DataProcessInstanceInput");
  }

  @Override
  public Class<DataProcessInstanceInput> getTemplateType() {
    return DataProcessInstanceInput.class;
  }

  @Nonnull
  @Override
  public DataProcessInstanceInput getDefault() {
    DataProcessInstanceInput aspect = new DataProcessInstanceInput();
    aspect.setInputs(new UrnArray());
    aspect.setInputEdges(new EdgeArray());
    return aspect;
  }

  @Nonnull
  @Override
  public JsonNode transformFields(JsonNode baseNode) {
    JsonNode transformed = arrayFieldToMap(baseNode, URNS_FIELD_NAME, Collections.emptyList());
    return arrayFieldToMap(
        transformed, EDGES_FIELD_NAME, Collections.singletonList(DESTINATION_URN_FIELD_NAME));
  }

  @Nonnull
  @Override
  public JsonNode rebaseFields(JsonNode patched) {
    JsonNode rebased = transformedMapToArray(patched, URNS_FIELD_NAME, Collections.emptyList());
    return transformedMapToArray(
        rebased, EDGES_FIELD_NAME, Collections.singletonList(DESTINATION_URN_FIELD_NAME));
  }
}
