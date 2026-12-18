package com.linkedin.metadata.structuredproperties.validation;

import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.structuredproperties.util.EntityWithPropertyIterator;
import com.linkedin.metadata.structuredproperties.util.RelationshipProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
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
 * <p>{@code isRelationship} and {@code relationshipType} can't change once a property has settings:
 * a relationship property's edges are only written as its assignments change, so changing either
 * would leave the graph out of step with the assignments already stored. For the same reason a
 * property's first settings can't declare a relationship once the property has values. That check
 * reads the search index, so a value assigned moments earlier can slip through; restoring indices
 * writes its edges.
 *
 * <p>A relationship property must point at a relationshipType that exists and isn't soft-deleted. A
 * type written in the same batch counts as existing, but its stored status is still checked.
 *
 * <p>Also keeps relationship properties and relationship types one-to-one: a property can't claim a
 * {@code relationshipType} another relationship property already points at, since their edges would
 * merge under one type. Only a new claim is checked, so if two properties do end up sharing a type
 * (the search index lags behind concurrent writes), both stay editable and deleting either one
 * restores the invariant.
 *
 * <p>Also gates <em>defining</em> new relationships on {@code
 * featureFlags.structuredPropertyGraphEdgesEnabled}, which is treated as off on Neo4j. The flag
 * gates edge materialization in the MCL consumer, so without this a relationship could be declared
 * through any API and then quietly materialize nothing. Only transitions into relationship-ness are
 * rejected — properties already flagged stay editable, so unrelated display-setting edits don't
 * start failing when the flag is off.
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
          + " properties are disabled: STRUCTURED_PROPERTY_GRAPH_EDGES_ENABLED is false, or the"
          + " graph service is Neo4j, which doesn't support them. The property would declare a"
          + " relationship that never appears in the graph.";

  @VisibleForTesting
  public static final String RELATIONSHIP_TYPE_DISABLED_MESSAGE =
      "relationshipType entities cannot be created while relationship structured properties are"
          + " disabled: STRUCTURED_PROPERTY_GRAPH_EDGES_ENABLED is false, or the graph service is"
          + " Neo4j, which doesn't support them.";

  @VisibleForTesting
  public static final String IMMUTABLE_IS_RELATIONSHIP_MESSAGE =
      "structuredPropertySettings.isRelationship cannot be changed once set. Create a new"
          + " structured property instead.";

  @VisibleForTesting
  public static final String IMMUTABLE_RELATIONSHIP_TYPE_MESSAGE =
      "structuredPropertySettings.relationshipType cannot be changed once set. Create a new"
          + " structured property instead.";

  @VisibleForTesting
  public static final String SHARED_RELATIONSHIP_TYPE_MESSAGE =
      "relationshipType %s already backs another relationship structured property: %s. Each"
          + " relationship type belongs to one structured property, so their edges don't merge.";

  @VisibleForTesting
  public static final String ALREADY_ASSIGNED_MESSAGE =
      "structuredPropertySettings cannot declare isRelationship=true for a property that already"
          + " has values: edges are only written as values change, so the existing values would"
          + " have none. Create a new structured property instead.";

  @VisibleForTesting
  public static final String MISSING_RELATIONSHIP_TYPE_MESSAGE =
      "relationshipType %s does not exist or is deleted. Create it before pointing a structured"
          + " property at it.";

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
            .filter(i -> !ChangeType.PATCH.equals(i.getChangeType()))
            .collect(Collectors.toList()));
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    final List<ChangeMCP> settingsChanges =
        changeMCPs.stream()
            .filter(i -> STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME.equals(i.getAspectName()))
            .collect(Collectors.toList());
    // A PATCH has no merged aspect when proposed, so its pointer is checked here.
    final Stream<AspectValidationException> patchedSettings =
        validateSettingsUpserts(
            settingsChanges.stream()
                .filter(PatchOperationUtils::isAppliedPatch)
                .collect(Collectors.toList()));
    final Stream<AspectValidationException> settingsExceptions =
        Stream.of(
                patchedSettings,
                validateImmutableRelationship(settingsChanges),
                validateNotYetAssigned(operationContext, settingsChanges, retrieverContext),
                validateRelationshipTypeExists(
                    operationContext, settingsChanges, changeMCPs, retrieverContext),
                validateOneRelationshipPerType(operationContext, settingsChanges, retrieverContext))
            .flatMap(s -> s);
    if (graphEdgesEnabled) {
      return settingsExceptions;
    }
    return Stream.concat(settingsExceptions, validateRelationshipsDisabled(changeMCPs));
  }

  @VisibleForTesting
  public static Stream<AspectValidationException> validateImmutableRelationship(
      @Nonnull Collection<ChangeMCP> settingsChanges) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (ChangeMCP item : settingsChanges) {
      final StructuredPropertySettings settings = item.getAspect(StructuredPropertySettings.class);
      final StructuredPropertySettings previous =
          item.getPreviousAspect(StructuredPropertySettings.class);
      if (settings == null || previous == null) {
        continue;
      }
      if (settings.isIsRelationship() != previous.isIsRelationship()) {
        exceptions.addException(item, IMMUTABLE_IS_RELATIONSHIP_MESSAGE);
      }
      if (!Objects.equals(settings.getRelationshipType(), previous.getRelationshipType())) {
        exceptions.addException(item, IMMUTABLE_RELATIONSHIP_TYPE_MESSAGE);
      }
    }
    return exceptions.streamAllExceptions();
  }

  /** Rejects first settings that declare a relationship on a property that already has values. */
  @VisibleForTesting
  public static Stream<AspectValidationException> validateNotYetAssigned(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> settingsChanges,
      @Nonnull RetrieverContext retrieverContext) {
    final List<ChangeMCP> declarations =
        settingsChanges.stream()
            .filter(item -> item.getPreviousAspect(StructuredPropertySettings.class) == null)
            .filter(
                item -> {
                  final StructuredPropertySettings settings =
                      item.getAspect(StructuredPropertySettings.class);
                  return settings != null && settings.isIsRelationship();
                })
            .collect(Collectors.toList());
    if (declarations.isEmpty()) {
      return Stream.empty();
    }
    final Map<Urn, Map<String, Aspect>> definitions =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObjects(
                operationContext,
                declarations.stream().map(ChangeMCP::getUrn).collect(Collectors.toSet()),
                Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME));

    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (ChangeMCP item : declarations) {
      final Aspect definition =
          definitions
              .getOrDefault(item.getUrn(), Map.of())
              .get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
      // Without a stored definition the property can't have values yet.
      if (definition != null
          && hasValues(
              item.getUrn(),
              new StructuredPropertyDefinition(definition.data()),
              retrieverContext)) {
        exceptions.addException(item, ALREADY_ASSIGNED_MESSAGE);
      }
    }
    return exceptions.streamAllExceptions();
  }

  private static boolean hasValues(
      @Nonnull Urn propertyUrn,
      @Nonnull StructuredPropertyDefinition definition,
      @Nonnull RetrieverContext retrieverContext) {
    final EntityWithPropertyIterator withProperty =
        EntityWithPropertyIterator.builder()
            .propertyUrn(propertyUrn)
            .definition(definition)
            .searchRetriever(retrieverContext.getSearchRetriever())
            .entityRegistry(retrieverContext.getAspectRetriever().getEntityRegistry())
            .searchFlags(
                SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED)
            .count(1)
            .build();
    return withProperty.hasNext() && !withProperty.next().getEntities().isEmpty();
  }

  /** Rejects a new claim on a relationshipType that doesn't exist or is soft-deleted. */
  @VisibleForTesting
  public static Stream<AspectValidationException> validateRelationshipTypeExists(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> settingsChanges,
      @Nonnull Collection<ChangeMCP> batch,
      @Nonnull RetrieverContext retrieverContext) {
    final Map<ChangeMCP, Urn> claims = new HashMap<>();
    for (ChangeMCP item : settingsChanges) {
      final Urn claimed = newlyClaimedRelationshipType(item);
      if (claimed != null) {
        claims.put(item, claimed);
      }
    }
    if (claims.isEmpty()) {
      return Stream.empty();
    }
    final Set<Urn> types = new HashSet<>(claims.values());
    final Set<Urn> writtenInBatch =
        batch.stream().map(ChangeMCP::getUrn).filter(types::contains).collect(Collectors.toSet());
    final AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    final Map<Urn, Boolean> exists = aspectRetriever.entityExists(operationContext, types);
    final Map<Urn, Map<String, Aspect>> statuses =
        aspectRetriever.getLatestAspectObjects(operationContext, types, Set.of(STATUS_ASPECT_NAME));

    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    claims.forEach(
        (item, type) -> {
          final Aspect status = statuses.getOrDefault(type, Map.of()).get(STATUS_ASPECT_NAME);
          final boolean removed = status != null && new Status(status.data()).isRemoved();
          final boolean created = writtenInBatch.contains(type);
          if (!(created || Boolean.TRUE.equals(exists.get(type))) || removed) {
            exceptions.addException(item, String.format(MISSING_RELATIONSHIP_TYPE_MESSAGE, type));
          }
        });
    return exceptions.streamAllExceptions();
  }

  @VisibleForTesting
  public static Stream<AspectValidationException> validateOneRelationshipPerType(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> settingsChanges,
      @Nonnull RetrieverContext retrieverContext) {
    final Map<Urn, List<ChangeMCP>> claimsByType = new HashMap<>();
    for (ChangeMCP item : settingsChanges) {
      final Urn claimed = newlyClaimedRelationshipType(item);
      if (claimed != null) {
        claimsByType.computeIfAbsent(claimed, k -> new ArrayList<>()).add(item);
      }
    }

    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (Map.Entry<Urn, List<ChangeMCP>> claim : claimsByType.entrySet()) {
      final Urn relationshipType = claim.getKey();
      final Set<Urn> claimants =
          claim.getValue().stream().map(ChangeMCP::getUrn).collect(Collectors.toSet());
      final Set<Urn> sharedWith = new LinkedHashSet<>(claimants.size() > 1 ? claimants : Set.of());
      RelationshipProperties.pointingAt(operationContext, relationshipType, retrieverContext)
          .stream()
          .filter(urn -> !claimants.contains(urn))
          .forEach(sharedWith::add);
      if (!sharedWith.isEmpty()) {
        for (ChangeMCP item : claim.getValue()) {
          exceptions.addException(
              item, String.format(SHARED_RELATIONSHIP_TYPE_MESSAGE, relationshipType, sharedWith));
        }
      }
    }
    return exceptions.streamAllExceptions();
  }

  /** The relationshipType this write points at, unless the property already pointed at it. */
  private static Urn newlyClaimedRelationshipType(@Nonnull ChangeMCP item) {
    final StructuredPropertySettings settings = item.getAspect(StructuredPropertySettings.class);
    if (settings == null
        || !settings.isIsRelationship()
        || settings.getRelationshipType() == null) {
      return null;
    }
    final StructuredPropertySettings previous =
        item.getPreviousAspect(StructuredPropertySettings.class);
    if (previous != null
        && previous.isIsRelationship()
        && Objects.equals(previous.getRelationshipType(), settings.getRelationshipType())) {
      return null;
    }
    return settings.getRelationshipType();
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
