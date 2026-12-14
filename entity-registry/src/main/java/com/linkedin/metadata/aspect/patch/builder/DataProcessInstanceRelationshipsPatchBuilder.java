package com.linkedin.metadata.aspect.patch.builder;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_RELATIONSHIPS_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import javax.annotation.Nonnull;
import org.apache.commons.lang3.tuple.ImmutableTriple;

/**
 * Builds patches for {@code dataProcessInstanceRelationships}, so a writer that knows only the
 * parent template does not clear a parent instance an earlier write set.
 */
public class DataProcessInstanceRelationshipsPatchBuilder
    extends AbstractMultiFieldPatchBuilder<DataProcessInstanceRelationshipsPatchBuilder> {

  private static final String PARENT_TEMPLATE_PATH = "/parentTemplate";
  private static final String PARENT_INSTANCE_PATH = "/parentInstance";
  private static final String UPSTREAM_INSTANCES_PATH_START = "/upstreamInstances/";

  public DataProcessInstanceRelationshipsPatchBuilder setParentTemplate(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            PARENT_TEMPLATE_PATH,
            instance.textNode(urn.toString())));
    return this;
  }

  public DataProcessInstanceRelationshipsPatchBuilder setParentInstance(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            PARENT_INSTANCE_PATH,
            instance.textNode(urn.toString())));
    return this;
  }

  public DataProcessInstanceRelationshipsPatchBuilder addUpstreamInstance(@Nonnull Urn urn) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            UPSTREAM_INSTANCES_PATH_START + encodeValue(urn.toString()),
            instance.textNode(urn.toString())));
    return this;
  }

  @Override
  protected String getAspectName() {
    return DATA_PROCESS_INSTANCE_RELATIONSHIPS_ASPECT_NAME;
  }

  @Override
  protected String getEntityType() {
    return DATA_PROCESS_INSTANCE_ENTITY_NAME;
  }
}
