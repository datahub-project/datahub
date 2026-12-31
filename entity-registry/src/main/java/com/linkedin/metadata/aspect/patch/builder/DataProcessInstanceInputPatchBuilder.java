package com.linkedin.metadata.aspect.patch.builder;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_INPUT_ASPECT_NAME;
import static com.linkedin.metadata.aspect.patch.builder.PatchUtil.createEdgeValue;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import javax.annotation.Nonnull;
import org.apache.commons.lang3.tuple.ImmutableTriple;

/** Builds patches that add to or remove from a run's {@code inputs} and {@code inputEdges}. */
public class DataProcessInstanceInputPatchBuilder
    extends AbstractMultiFieldPatchBuilder<DataProcessInstanceInputPatchBuilder> {

  private static final String INPUTS_PATH_START = "/inputs/";
  private static final String INPUT_EDGES_PATH_START = "/inputEdges/";

  public DataProcessInstanceInputPatchBuilder addInput(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            INPUTS_PATH_START + encodeValue(urn.toString()),
            instance.textNode(urn.toString())));
    return this;
  }

  public DataProcessInstanceInputPatchBuilder removeInput(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.REMOVE.getValue(),
            INPUTS_PATH_START + encodeValue(urn.toString()),
            null));
    return this;
  }

  /** Adds an edge to {@code inputEdges}, keyed by its destination URN. */
  public DataProcessInstanceInputPatchBuilder addInputEdge(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            INPUT_EDGES_PATH_START + encodeValue(urn.toString()),
            createEdgeValue(urn)));
    return this;
  }

  public DataProcessInstanceInputPatchBuilder removeInputEdge(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.REMOVE.getValue(),
            INPUT_EDGES_PATH_START + encodeValue(urn.toString()),
            null));
    return this;
  }

  @Override
  protected String getAspectName() {
    return DATA_PROCESS_INSTANCE_INPUT_ASPECT_NAME;
  }

  @Override
  protected String getEntityType() {
    return DATA_PROCESS_INSTANCE_ENTITY_NAME;
  }
}
