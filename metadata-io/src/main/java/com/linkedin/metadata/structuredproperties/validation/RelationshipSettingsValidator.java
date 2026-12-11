package com.linkedin.metadata.structuredproperties.validation;

import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.structured.StructuredPropertySettings;
import java.util.Collection;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Requires {@code structuredPropertySettings} with {@code isRelationship=true} to carry a {@code
 * relationshipType} pointer: graph edges are keyed by the pointer, so a relationship property
 * without one silently materializes no edges.
 *
 * <p>Also gates <em>defining</em> new relationships on {@code
 * featureFlags.structuredPropertyGraphEdgesEnabled}. The flag gates edge materialization in the MCL
 * consumer, so without this a relationship could be declared through any API and then quietly
 * materialize nothing. Only transitions into relationship-ness are rejected — properties already
 * flagged stay editable, so unrelated display-setting edits don't start failing when the flag is
 * off.
 */
@Setter
@Getter
@Slf4j
@Accessors(chain = true)
public class RelationshipSettingsValidator extends AspectPayloadValidator {

  @VisibleForTesting
  public static final String MISSING_POINTER_MESSAGE =
      "structuredPropertySettings with isRelationship=true must set relationshipType to the"
          + " urn:li:relationshipType:* entity that carries the relationship's predicate identity."
          + " Edges are keyed by that urn, so a relationship property without it materializes no"
          + " graph edges. Create the relationshipType entity and point at it.";

  @VisibleForTesting
  public static final String INVALID_POINTER_MESSAGE =
      "structuredPropertySettings.relationshipType must be a urn:li:relationshipType:* urn.";

  @VisibleForTesting
  public static final String RELATIONSHIP_DISABLED_MESSAGE =
      "structuredPropertySettings cannot set isRelationship=true while relationship structured"
          + " properties are disabled. Graph edges are only materialized when"
          + " STRUCTURED_PROPERTY_GRAPH_EDGES_ENABLED is true, so the property would declare a"
          + " relationship that never appears in the graph.";

  @VisibleForTesting
  public static final String RELATIONSHIP_TYPE_DISABLED_MESSAGE =
      "relationshipType entities cannot be created while relationship structured properties are"
          + " disabled. Set STRUCTURED_PROPERTY_GRAPH_EDGES_ENABLED to true to define new"
          + " relationship types.";

  @Nonnull private AspectPluginConfig config;

  private boolean graphEdgesEnabled = false;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return validateSettingsUpserts(
        mcpItems.stream()
            .filter(i -> STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME.equals(i.getAspectName()))
            .collect(Collectors.toList()));
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    if (graphEdgesEnabled) {
      return Stream.empty();
    }
    return validateRelationshipsDisabled(changeMCPs);
  }

  /**
   * Rejects the two writes that define a new relationship: flipping {@code isRelationship} on, and
   * creating a {@code relationshipType} entity. Both need the previous aspect to tell a new
   * declaration from an edit of an existing one, so they run pre-commit rather than on the
   * proposal.
   */
  @VisibleForTesting
  public static Stream<AspectValidationException> validateRelationshipsDisabled(
      @Nonnull Collection<ChangeMCP> changeMCPs) {
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (ChangeMCP item : changeMCPs) {
      if (STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME.equals(item.getAspectName())) {
        final StructuredPropertySettings settings =
            item.getAspect(StructuredPropertySettings.class);
        if (settings != null && settings.isIsRelationship() && !wasRelationship(item)) {
          exceptions.addException(item, RELATIONSHIP_DISABLED_MESSAGE);
        }
      } else if (RELATIONSHIP_TYPE_INFO_ASPECT_NAME.equals(item.getAspectName())
          && item.getPreviousSystemAspect() == null) {
        exceptions.addException(item, RELATIONSHIP_TYPE_DISABLED_MESSAGE);
      }
    }
    return exceptions.streamAllExceptions();
  }

  private static boolean wasRelationship(@Nonnull final ChangeMCP item) {
    final StructuredPropertySettings previous =
        item.getPreviousAspect(StructuredPropertySettings.class);
    return previous != null && previous.isIsRelationship();
  }

  @VisibleForTesting
  public static Stream<AspectValidationException> validateSettingsUpserts(
      @Nonnull Collection<? extends BatchItem> mcpItems) {
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (BatchItem item : mcpItems) {
      StructuredPropertySettings settings = item.getAspect(StructuredPropertySettings.class);
      if (settings == null) {
        continue;
      }
      final Urn pointer = settings.getRelationshipType();
      if (pointer != null && !RELATIONSHIP_TYPE_ENTITY_NAME.equals(pointer.getEntityType())) {
        exceptions.addException(item, INVALID_POINTER_MESSAGE);
      } else if (settings.isIsRelationship() && pointer == null) {
        exceptions.addException(item, MISSING_POINTER_MESSAGE);
      }
    }
    return exceptions.streamAllExceptions();
  }
}
