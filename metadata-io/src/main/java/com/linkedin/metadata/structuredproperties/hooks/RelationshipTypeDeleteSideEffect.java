package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_KEY_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.DeleteItemImpl;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.structuredproperties.util.RelationshipProperties;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.SystemMetadata;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Deleting a relationshipType deletes the structured property that stores its values, the same way:
 * soft-deleting the type soft-deletes the property, restoring it restores the property, and
 * hard-deleting it hard-deletes the property, which removes its assignments and graph edges. A
 * structured property can only be hard-deleted once it is soft-deleted, so a type is soft-deleted
 * first (see RelationshipTypeDeleteValidator).
 */
@Getter
@Setter
@Accessors(chain = true)
public class RelationshipTypeDeleteSideEffect extends MCPSideEffect {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<ChangeMCP> applyMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    return changeMCPS.stream()
        .filter(item -> RELATIONSHIP_TYPE_ENTITY_NAME.equals(item.getUrn().getEntityType()))
        .filter(item -> STATUS_ASPECT_NAME.equals(item.getAspectName()))
        .filter(item -> !ChangeType.DELETE.equals(item.getChangeType()))
        .flatMap(item -> mirrorStatus(operationContext, item, retrieverContext));
  }

  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    return mclItems.stream()
        .filter(item -> ChangeType.DELETE.equals(item.getChangeType()))
        .filter(item -> RELATIONSHIP_TYPE_KEY_ASPECT_NAME.equals(item.getAspectName()))
        .flatMap(item -> deleteBackingProperties(operationContext, item, retrieverContext));
  }

  /**
   * A soft-deleted type soft-deletes its property every time, so repeating the soft delete repairs
   * a property it missed. Restoring the type restores the property, even one that was soft-deleted
   * on its own before the type was.
   */
  private static Stream<ChangeMCP> mirrorStatus(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull ChangeMCP typeStatus,
      @Nonnull RetrieverContext retrieverContext) {
    final boolean removed = isRemoved(typeStatus.getAspect(Status.class));
    if (!removed && !isRemoved(typeStatus.getPreviousAspect(Status.class))) {
      return Stream.empty();
    }
    final Set<Urn> properties =
        RelationshipProperties.pointingAt(operationContext, typeStatus.getUrn(), retrieverContext);
    if (properties.isEmpty()) {
      return Stream.empty();
    }
    final AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    final Map<Urn, Map<String, Aspect>> stored =
        aspectRetriever.getLatestAspectObjects(
            operationContext, properties, Set.of(STATUS_ASPECT_NAME));
    return properties.stream()
        .filter(property -> isRemoved(storedStatus(stored, property)) != removed)
        .map(
            property ->
                ChangeItemImpl.builder()
                    .urn(property)
                    .changeType(ChangeType.UPSERT)
                    .aspectName(STATUS_ASPECT_NAME)
                    .recordTemplate(new Status().setRemoved(removed))
                    .auditStamp(typeStatus.getAuditStamp())
                    .systemMetadata(
                        GenericRecordUtils.copy(
                            typeStatus.getSystemMetadata(), SystemMetadata.class))
                    .build(aspectRetriever));
  }

  private static Stream<MCPItem> deleteBackingProperties(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull MCLItem relationshipTypeDelete,
      @Nonnull RetrieverContext retrieverContext) {
    final AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    final EntitySpec propertySpec =
        aspectRetriever.getEntityRegistry().getEntitySpec(STRUCTURED_PROPERTY_ENTITY_NAME);
    return RelationshipProperties.pointingAt(
            operationContext, relationshipTypeDelete.getUrn(), retrieverContext)
        .stream()
        .map(
            propertyUrn ->
                DeleteItemImpl.builder()
                    .urn(propertyUrn)
                    .aspectName(STRUCTURED_PROPERTY_KEY_ASPECT_NAME)
                    .auditStamp(relationshipTypeDelete.getAuditStamp())
                    .entitySpec(propertySpec)
                    .aspectSpec(propertySpec.getKeyAspectSpec())
                    .build(aspectRetriever));
  }

  @Nullable
  private static Status storedStatus(
      @Nonnull Map<Urn, Map<String, Aspect>> stored, @Nonnull Urn property) {
    final Aspect aspect = stored.getOrDefault(property, Map.of()).get(STATUS_ASPECT_NAME);
    return aspect == null ? null : new Status(aspect.data());
  }

  private static boolean isRemoved(@Nullable Status status) {
    return status != null && status.isRemoved();
  }
}
