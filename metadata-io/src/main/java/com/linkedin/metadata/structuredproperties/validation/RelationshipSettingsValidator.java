package com.linkedin.metadata.structuredproperties.validation;

import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.datahub.context.OperationFingerprint;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.structured.StructuredPropertySettings;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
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
 * would leave the graph out of step with the assignments already stored.
 *
 * <p>Also keeps relationship properties and relationship types one-to-one: a property can't claim a
 * {@code relationshipType} another relationship property already points at, since their edges would
 * merge under one type. Only a new claim is checked, so if two properties do end up sharing a type
 * (the search index lags behind concurrent writes), both stay editable and deleting either one
 * restores the invariant.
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

  private static final String RELATIONSHIP_TYPE_FIELD = "relationshipType";
  private static final String IS_RELATIONSHIP_FIELD = "isRelationship";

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
      sharedWith.addAll(
          otherRelationshipProperties(
              operationContext, relationshipType, claimants, retrieverContext));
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
   * Relationship properties other than {@code excluded} that point at {@code relationshipType}.
   * Search finds the candidates; their stored settings confirm them, since the index can be stale.
   */
  private static Set<Urn> otherRelationshipProperties(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Urn relationshipType,
      @Nonnull Set<Urn> excluded,
      @Nonnull RetrieverContext retrieverContext) {
    final ScrollResult result =
        retrieverContext
            .getSearchRetriever()
            .scroll(
                List.of(STRUCTURED_PROPERTY_ENTITY_NAME),
                relationshipTypeFilter(relationshipType),
                null,
                10);
    final Set<Urn> candidates =
        result.getEntities().stream()
            .map(SearchEntity::getEntity)
            .filter(urn -> !excluded.contains(urn))
            .collect(Collectors.toCollection(LinkedHashSet::new));
    if (candidates.isEmpty()) {
      return Set.of();
    }
    final Map<Urn, Map<String, Aspect>> stored =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObjects(
                operationContext, candidates, Set.of(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME));
    return candidates.stream()
        .filter(
            urn -> {
              final Aspect aspect =
                  stored.getOrDefault(urn, Map.of()).get(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME);
              if (aspect == null) {
                return false;
              }
              final StructuredPropertySettings settings =
                  new StructuredPropertySettings(aspect.data());
              return settings.isIsRelationship()
                  && relationshipType.equals(settings.getRelationshipType());
            })
        .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  private static Filter relationshipTypeFilter(@Nonnull Urn relationshipType) {
    final CriterionArray criteria = new CriterionArray();
    criteria.add(
        buildCriterion(RELATIONSHIP_TYPE_FIELD, Condition.EQUAL, relationshipType.toString()));
    criteria.add(buildCriterion(IS_RELATIONSHIP_FIELD, Condition.EQUAL, "true"));
    return new Filter()
        .setOr(new ConjunctiveCriterionArray(new ConjunctiveCriterion().setAnd(criteria)));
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
