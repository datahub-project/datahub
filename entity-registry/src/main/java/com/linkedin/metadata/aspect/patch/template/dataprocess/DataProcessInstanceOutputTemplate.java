package com.linkedin.metadata.aspect.patch.template.dataprocess;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.EdgeArray;
import com.linkedin.common.UrnArray;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataprocess.DataProcessInstanceOutput;
import com.linkedin.metadata.aspect.patch.template.ArrayMergingTemplate;
import java.util.Collections;
import javax.annotation.Nonnull;

/**
 * Lets a writer add outputs to a run without replacing the ones an earlier write set: {@code
 * outputs} is merged by URN and {@code outputEdges} by destination URN.
 */
public class DataProcessInstanceOutputTemplate
    implements ArrayMergingTemplate<DataProcessInstanceOutput> {

  private static final String URNS_FIELD_NAME = "outputs";
  private static final String EDGES_FIELD_NAME = "outputEdges";
  private static final String DESTINATION_URN_FIELD_NAME = "destinationUrn";

  @Override
  public DataProcessInstanceOutput getSubtype(RecordTemplate recordTemplate)
      throws ClassCastException {
    if (recordTemplate instanceof DataProcessInstanceOutput) {
      return (DataProcessInstanceOutput) recordTemplate;
    }
    throw new ClassCastException("Unable to cast RecordTemplate to DataProcessInstanceOutput");
  }

  @Override
  public Class<DataProcessInstanceOutput> getTemplateType() {
    return DataProcessInstanceOutput.class;
  }

  @Nonnull
  @Override
  public DataProcessInstanceOutput getDefault() {
    DataProcessInstanceOutput aspect = new DataProcessInstanceOutput();
    aspect.setOutputs(new UrnArray());
    aspect.setOutputEdges(new EdgeArray());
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
