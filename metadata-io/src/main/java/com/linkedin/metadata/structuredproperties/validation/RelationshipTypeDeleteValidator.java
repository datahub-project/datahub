package com.linkedin.metadata.structuredproperties.validation;

import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.structuredproperties.util.RelationshipProperties;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Refuses hard-deleting a relationshipType while the structured property that stores its values is
 * live. Hard-deleting the type hard-deletes that property, which is only allowed once the property
 * is soft-deleted; soft-deleting the type does that. Rollback and system sessions are exempt, as
 * they are from the structured property's own check.
 */
@Getter
@Setter
@Accessors(chain = true)
public class RelationshipTypeDeleteValidator extends AspectPayloadValidator {

  public static final String LIVE_PROPERTY_MESSAGE =
      "relationshipType %s still has live structured properties: %s. Soft-delete the"
          + " relationshipType first, which soft-deletes them too, then hard-delete it.";

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    if (isExempt(operationContext)) {
      return Stream.empty();
    }
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (BatchItem item : mcpItems) {
      if (!ChangeType.DELETE.equals(item.getChangeType())
          || !RELATIONSHIP_TYPE_KEY_ASPECT_NAME.equals(item.getAspectName())) {
        continue;
      }
      final List<Urn> live = liveProperties(operationContext, item.getUrn(), retrieverContext);
      if (!live.isEmpty()) {
        exceptions.addException(item, String.format(LIVE_PROPERTY_MESSAGE, item.getUrn(), live));
      }
    }
    return exceptions.streamAllExceptions();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  private static List<Urn> liveProperties(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Urn relationshipType,
      @Nonnull RetrieverContext retrieverContext) {
    final Set<Urn> properties =
        RelationshipProperties.pointingAt(operationContext, relationshipType, retrieverContext);
    if (properties.isEmpty()) {
      return List.of();
    }
    final Map<Urn, Map<String, Aspect>> stored =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObjects(operationContext, properties, Set.of(STATUS_ASPECT_NAME));
    return properties.stream()
        .filter(
            property -> {
              final Aspect status = stored.getOrDefault(property, Map.of()).get(STATUS_ASPECT_NAME);
              return status == null || !new Status(status.data()).isRemoved();
            })
        .collect(Collectors.toList());
  }

  private static boolean isExempt(@Nonnull OperationFingerprint operationContext) {
    if (!(operationContext instanceof OperationContext)) {
      return false;
    }
    final OperationContext opContext = (OperationContext) operationContext;
    return opContext.isSystemAuth()
        || (opContext.getValidationContext() != null
            && opContext.getValidationContext().isRollbackDeletion());
  }
}
