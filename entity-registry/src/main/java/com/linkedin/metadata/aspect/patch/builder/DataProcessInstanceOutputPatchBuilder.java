package com.linkedin.metadata.aspect.patch.builder;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_OUTPUT_ASPECT_NAME;
import static com.linkedin.metadata.aspect.patch.builder.PatchUtil.createEdgeValue;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import javax.annotation.Nonnull;
import org.apache.commons.lang3.tuple.ImmutableTriple;

/** Builds patches that add to or remove from a run's {@code outputs} and {@code outputEdges}. */
public class DataProcessInstanceOutputPatchBuilder
    extends AbstractMultiFieldPatchBuilder<DataProcessInstanceOutputPatchBuilder> {

  private static final String OUTPUTS_PATH_START = "/outputs/";
  private static final String OUTPUT_EDGES_PATH_START = "/outputEdges/";

  public DataProcessInstanceOutputPatchBuilder addOutput(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            OUTPUTS_PATH_START + encodeValue(urn.toString()),
            instance.textNode(urn.toString())));
    return this;
  }

  public DataProcessInstanceOutputPatchBuilder removeOutput(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.REMOVE.getValue(),
            OUTPUTS_PATH_START + encodeValue(urn.toString()),
            null));
    return this;
  }

  /** Adds an edge to {@code outputEdges}, keyed by its destination URN. */
  public DataProcessInstanceOutputPatchBuilder addOutputEdge(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            OUTPUT_EDGES_PATH_START + encodeValue(urn.toString()),
            createEdgeValue(urn)));
    return this;
  }

  public DataProcessInstanceOutputPatchBuilder removeOutputEdge(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.REMOVE.getValue(),
            OUTPUT_EDGES_PATH_START + encodeValue(urn.toString()),
            null));
    return this;
  }

  @Override
  protected String getAspectName() {
    return DATA_PROCESS_INSTANCE_OUTPUT_ASPECT_NAME;
  }

  @Override
  protected String getEntityType() {
    return DATA_PROCESS_INSTANCE_ENTITY_NAME;
  }
}
