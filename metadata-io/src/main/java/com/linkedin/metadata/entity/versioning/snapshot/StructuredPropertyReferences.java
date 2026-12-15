package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.models.LogicalValueType;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/**
 * Structured property values that are URNs. Their values are typed {@code string} in the model, so
 * the schema walk in {@link UrnReferenceRewriter} can't see them; the property's definition says
 * whether its values are URNs ({@code valueType} {@code datahub.urn}).
 */
final class StructuredPropertyReferences {

  private StructuredPropertyReferences() {}

  /**
   * The structured properties set on any of {@code entities} whose values are URNs, read in one
   * batch.
   *
   * @param primary context reading primary storage
   * @param entities HEAD's and its columns' copied aspects
   * @return the URN-valued properties' URNs, as strings
   */
  @Nonnull
  static Set<String> urnValued(
      @Nonnull OperationContext primary, @Nonnull Collection<EntityResponse> entities) {
    final Set<Urn> assigned = new HashSet<>();
    for (EntityResponse entity : entities) {
      final EnvelopedAspect aspect = entity.getAspects().get(STRUCTURED_PROPERTIES_ASPECT_NAME);
      if (aspect != null) {
        new StructuredProperties(aspect.getValue().data())
            .getProperties().stream()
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
                primary, assigned, Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME));
    return assigned.stream()
        .filter(property -> hasUrnValues(definitions.get(property)))
        .map(Urn::toString)
        .collect(Collectors.toSet());
  }

  private static boolean hasUrnValues(Map<String, Aspect> aspects) {
    final Aspect definition =
        aspects == null ? null : aspects.get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
    return definition != null
        && StructuredPropertyUtils.getLogicalValueType(
                new StructuredPropertyDefinition(definition.data()))
            == LogicalValueType.URN;
  }
}
