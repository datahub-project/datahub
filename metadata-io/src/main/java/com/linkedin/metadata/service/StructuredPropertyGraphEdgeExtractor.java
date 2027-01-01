package com.linkedin.metadata.service;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.models.LogicalValueType;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Materializes graph edges from {@code structuredProperties} assignments.
 *
 * <p>A URN-valued structured property flagged {@link StructuredPropertySettings#isIsRelationship()}
 * represents a user-defined relationship between entities. Unlike native {@code @Relationship}
 * fields, this relationship is runtime-dynamic (its identity and the {@code isRelationship} flag
 * come from the property definition at assignment time), so it cannot be expressed via the
 * compile-time field-spec path used by {@code GraphIndexUtils}. This extractor resolves the
 * property definition/settings per assignment and builds {@link Edge} objects directly.
 *
 * <p>The structured property is a veneer: the edge's {@code relationshipType} is the {@code
 * relationshipType} URN it points at ({@code structuredPropertySettings.relationshipType}, e.g.
 * {@code urn:li:relationshipType:governedBy}) — the canonical predicate identity, where the
 * semantics and RDF IRI live. The property is the edge's {@code lifecycleOwner}, so its edges are
 * removed with it, and the edge is stamped with {@code properties.source = STRUCTURED_PROPERTY} for
 * provenance. A relationship-flagged property with no relationshipType pointer yields no edge
 * (there is no predicate to key the edge by).
 */
@Slf4j
public class StructuredPropertyGraphEdgeExtractor {

  public static final String EDGE_SOURCE_PROPERTY = "source";
  public static final String EDGE_SOURCE_VALUE = "STRUCTURED_PROPERTY";

  private StructuredPropertyGraphEdgeExtractor() {}

  /**
   * Build the set of graph edges that should exist for the given {@code structuredProperties}
   * aspect value assigned to {@code entityUrn}.
   *
   * @param entityUrn the entity the property is assigned to (edge source)
   * @param structuredProperties the assignment aspect value (may be null, yields no edges)
   * @param propertyAspects the assigned properties' definitions and settings, from {@link
   *     #resolvePropertyAspects}
   * @param systemMetadata system metadata of the aspect version, used for audit timestamps
   * @return edges to materialize; empty if nothing qualifies
   */
  @Nonnull
  public static List<Edge> extractEdges(
      @Nonnull final Urn entityUrn,
      @Nullable final StructuredProperties structuredProperties,
      @Nonnull final Map<Urn, Map<String, Aspect>> propertyAspects,
      @Nullable final SystemMetadata systemMetadata) {
    if (structuredProperties == null || !structuredProperties.hasProperties()) {
      return Collections.emptyList();
    }

    final Long observedOn =
        systemMetadata != null && systemMetadata.hasLastObserved()
            ? systemMetadata.getLastObserved()
            : null;

    final List<Edge> edges = new ArrayList<>();
    for (StructuredPropertyValueAssignment assignment : structuredProperties.getProperties()) {
      final Urn propertyUrn = assignment.getPropertyUrn();
      final Map<String, Aspect> aspects =
          propertyAspects.getOrDefault(propertyUrn, Collections.emptyMap());

      final Aspect definitionAspect = aspects.get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
      if (definitionAspect == null) {
        log.debug(
            "Skipping structured property {} on {}: no resolvable propertyDefinition",
            propertyUrn,
            entityUrn);
        continue;
      }
      final StructuredPropertyDefinition definition =
          new StructuredPropertyDefinition(definitionAspect.data());

      if (StructuredPropertyUtils.getLogicalValueType(definition) != LogicalValueType.URN) {
        log.debug(
            "Skipping structured property {} on {}: valueType is not URN", propertyUrn, entityUrn);
        continue;
      }

      final Aspect settingsAspect = aspects.get(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME);
      final StructuredPropertySettings settings =
          settingsAspect == null ? null : new StructuredPropertySettings(settingsAspect.data());
      if (settings == null || !settings.isIsRelationship()) {
        log.debug(
            "Skipping structured property {} on {}: not flagged isRelationship",
            propertyUrn,
            entityUrn);
        continue;
      }

      // The predicate identity is the relationshipType the property points at, not the property
      // itself; the edge is keyed by it. No pointer => no predicate => no edge.
      if (!settings.hasRelationshipType() || settings.getRelationshipType() == null) {
        log.debug(
            "Skipping structured property {} on {}: isRelationship but no relationshipType pointer",
            propertyUrn,
            entityUrn);
        continue;
      }
      final Urn relationshipTypeUrn = settings.getRelationshipType();

      for (PrimitivePropertyValue value : assignment.getValues()) {
        // URN values are stored as the string member of the PrimitivePropertyValue union.
        final String valueString = value.getString();
        if (valueString == null) {
          continue;
        }
        try {
          final Urn destination = UrnUtils.getUrn(valueString);
          edges.add(
              buildEdge(entityUrn, destination, relationshipTypeUrn, propertyUrn, observedOn));
        } catch (IllegalArgumentException e) {
          log.debug(
              "Skipping non-URN value '{}' for structured property {} on {}",
              valueString,
              propertyUrn,
              entityUrn);
        }
      }
    }
    return edges;
  }

  private static Edge buildEdge(
      @Nonnull final Urn source,
      @Nonnull final Urn destination,
      @Nonnull final Urn relationshipTypeUrn,
      @Nonnull final Urn propertyUrn,
      @Nullable final Long observedOn) {
    // properties values MUST be String — Edge#toDocument throws otherwise.
    final Map<String, Object> properties = Map.of(EDGE_SOURCE_PROPERTY, EDGE_SOURCE_VALUE);
    return new Edge(
        source,
        destination,
        relationshipTypeUrn.toString(),
        observedOn,
        null,
        observedOn,
        null,
        properties,
        propertyUrn,
        null);
  }

  /**
   * Resolve the definition and settings of every property assigned in any of {@code values} in one
   * retrieval. This runs on the MCL consumer hot path, so the cost must not scale with the number
   * of assignments.
   */
  @Nonnull
  public static Map<Urn, Map<String, Aspect>> resolvePropertyAspects(
      @Nonnull final OperationContext opContext, @Nonnull final List<StructuredProperties> values) {
    final Set<Urn> propertyUrns =
        values.stream()
            .filter(StructuredProperties::hasProperties)
            .flatMap(value -> value.getProperties().stream())
            .map(StructuredPropertyValueAssignment::getPropertyUrn)
            .collect(Collectors.toCollection(LinkedHashSet::new));
    if (propertyUrns.isEmpty()) {
      return Collections.emptyMap();
    }
    return opContext
        .getAspectRetriever()
        .getLatestAspectObjects(
            opContext,
            propertyUrns,
            Set.of(
                STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME));
  }
}
