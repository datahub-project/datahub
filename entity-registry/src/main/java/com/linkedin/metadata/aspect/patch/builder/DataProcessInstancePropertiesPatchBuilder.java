package com.linkedin.metadata.aspect.patch.builder;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PROCESS_INSTANCE_PROPERTIES_ASPECT_NAME;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.dataprocess.DataProcessType;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.aspect.patch.builder.subtypesupport.CustomPropertiesPatchBuilderSupport;
import java.util.Map;
import javax.annotation.Nonnull;
import org.apache.commons.lang3.tuple.ImmutableTriple;

/**
 * Builds patches for {@code dataProcessInstanceProperties}. {@code name} and {@code created} are
 * required, so a patch that may create the aspect must set both.
 */
public class DataProcessInstancePropertiesPatchBuilder
    extends AbstractMultiFieldPatchBuilder<DataProcessInstancePropertiesPatchBuilder>
    implements CustomPropertiesPatchBuilderSupport<DataProcessInstancePropertiesPatchBuilder> {

  private static final String BASE_PATH = "/";
  private static final String NAME_KEY = "name";
  private static final String TYPE_KEY = "type";
  private static final String CREATED_KEY = "created";
  private static final String EXTERNAL_URL_KEY = "externalUrl";
  private static final String TIME_KEY = "time";
  private static final String ACTOR_KEY = "actor";
  private static final String IMPERSONATOR_KEY = "impersonator";

  private final CustomPropertiesPatchBuilder<DataProcessInstancePropertiesPatchBuilder>
      customPropertiesPatchBuilder = new CustomPropertiesPatchBuilder<>(this);

  public DataProcessInstancePropertiesPatchBuilder setName(@Nonnull String name) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(), BASE_PATH + NAME_KEY, instance.textNode(name)));
    return this;
  }

  public DataProcessInstancePropertiesPatchBuilder setType(@Nonnull DataProcessType type) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + TYPE_KEY,
            instance.textNode(type.name())));
    return this;
  }

  public DataProcessInstancePropertiesPatchBuilder setCreated(@Nonnull AuditStamp created) {
    ObjectNode createdNode = instance.objectNode();
    createdNode.put(TIME_KEY, created.getTime());
    createdNode.put(ACTOR_KEY, created.getActor().toString());
    if (created.getImpersonator() != null) {
      createdNode.put(IMPERSONATOR_KEY, created.getImpersonator().toString());
    }
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(), BASE_PATH + CREATED_KEY, createdNode));
    return this;
  }

  public DataProcessInstancePropertiesPatchBuilder setExternalUrl(@Nonnull String externalUrl) {
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + EXTERNAL_URL_KEY,
            instance.textNode(externalUrl)));
    return this;
  }

  @Override
  public DataProcessInstancePropertiesPatchBuilder addCustomProperty(
      @Nonnull String key, @Nonnull String value) {
    customPropertiesPatchBuilder.addProperty(key, value);
    return this;
  }

  @Override
  public DataProcessInstancePropertiesPatchBuilder removeCustomProperty(@Nonnull String key) {
    customPropertiesPatchBuilder.removeProperty(key);
    return this;
  }

  @Override
  public DataProcessInstancePropertiesPatchBuilder setCustomProperties(
      Map<String, String> properties) {
    customPropertiesPatchBuilder.setProperties(properties);
    return this;
  }

  @Override
  protected String getAspectName() {
    return DATA_PROCESS_INSTANCE_PROPERTIES_ASPECT_NAME;
  }

  @Override
  protected String getEntityType() {
    return DATA_PROCESS_INSTANCE_ENTITY_NAME;
  }
}
