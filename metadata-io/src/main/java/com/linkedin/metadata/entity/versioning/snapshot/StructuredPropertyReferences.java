package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;

import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.models.LogicalValueType;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The definitions of the structured properties a snapshot copies, for two rules:
 *
 * <ul>
 *   <li>Values of a property whose definition is soft-deleted (status.removed) are not copied. A
 *       definition that is missing altogether (hard-deleted) doesn't drop its values.
 *   <li>Values that are URNs may be rewritten. They are typed {@code string} in the model, so the
 *       schema walk in {@link UrnReferenceRewriter} can't see them; the property's definition says
 *       whether its values are URNs ({@code valueType} {@code datahub.urn}). A property limited to
 *       allowed values is left out: its values must stay one of those, so they are never rewritten.
 * </ul>
 */
final class StructuredPropertyReferences {

  private StructuredPropertyReferences() {}

  /**
   * Drops, in place, the values of soft-deleted properties from {@code entities}, and returns the
   * properties that remain whose values are URNs a snapshot may rewrite. The definitions are read
   * in one batch. An aspect left with no values keeps an empty list, as when every value is removed
   * from HEAD, so the snapshot copies the same aspects as HEAD has.
   *
   * @param primary context reading primary storage
   * @param entities HEAD's and its columns' copied aspects
   * @return the URN-valued properties' URNs, as strings
   */
  @Nonnull
  static Set<String> dropRemovedAndFindUrnValued(
      @Nonnull OperationContext primary, @Nonnull Collection<EntityResponse> entities) {
    final Set<Urn> assigned = new HashSet<>();
    for (EntityResponse entity : entities) {
      final StructuredProperties properties = structuredProperties(entity);
      if (properties != null) {
        properties.getProperties().stream()
            .map(StructuredPropertyValueAssignment::getPropertyUrn)
            .forEach(assigned::add);
      }
    }
    if (assigned.isEmpty()) {
      return Set.of();
    }
    final Map<Urn, Map<String, Aspect>> definitions =
        primary
            .getAspectRetriever()
            .getLatestAspectObjects(
                primary,
                assigned,
                Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, STATUS_ASPECT_NAME));
    final Set<Urn> removed =
        assigned.stream()
            .filter(property -> isRemoved(definitions.get(property)))
            .collect(Collectors.toSet());
    if (!removed.isEmpty()) {
      entities.forEach(entity -> dropValues(entity, removed));
    }
    return assigned.stream()
        .filter(property -> !removed.contains(property))
        .filter(property -> isPinnable(definitions.get(property)))
        .map(Urn::toString)
        .collect(Collectors.toSet());
  }

  @Nullable
  private static StructuredProperties structuredProperties(@Nonnull EntityResponse entity) {
    final EnvelopedAspect aspect = entity.getAspects().get(STRUCTURED_PROPERTIES_ASPECT_NAME);
    return aspect == null ? null : new StructuredProperties(aspect.getValue().data());
  }

  private static boolean isRemoved(@Nullable Map<String, Aspect> aspects) {
    final Aspect status = aspects == null ? null : aspects.get(STATUS_ASPECT_NAME);
    return status != null && Boolean.TRUE.equals(new Status(status.data()).isRemoved());
  }

  /**
   * Replaces the entity's structuredProperties with a copy without the {@code removed} properties'
   * values. A copy, so the data read from storage is never changed in place.
   */
  private static void dropValues(@Nonnull EntityResponse entity, @Nonnull Set<Urn> removed) {
    final EnvelopedAspect aspect = entity.getAspects().get(STRUCTURED_PROPERTIES_ASPECT_NAME);
    if (aspect == null) {
      return;
    }
    final StructuredProperties kept =
        new StructuredProperties(VersionSnapshotSupport.copyOf(aspect.getValue().data()));
    kept.setProperties(
        new StructuredPropertyValueAssignmentArray(
            kept.getProperties().stream()
                .filter(value -> !removed.contains(value.getPropertyUrn()))
                .toList()));
    aspect.setValue(new Aspect(kept.data()));
  }

  /**
   * True for a property whose values are URNs and not limited to a list of allowed values: a
   * rewritten value would fail that list, so such values stay live.
   */
  private static boolean isPinnable(@Nullable Map<String, Aspect> aspects) {
    final Aspect aspect =
        aspects == null ? null : aspects.get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
    if (aspect == null) {
      return false;
    }
    final StructuredPropertyDefinition definition = new StructuredPropertyDefinition(aspect.data());
    return StructuredPropertyUtils.getLogicalValueType(definition) == LogicalValueType.URN
        && !definition.hasAllowedValues();
  }
}
