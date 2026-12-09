package com.linkedin.metadata.graph;

import static com.linkedin.metadata.Constants.METRIC_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.search.utils.QueryUtils.EMPTY_FILTER;

import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.RelationshipFilter;
import com.linkedin.metadata.search.utils.QueryUtils;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.Data;
import org.apache.commons.lang3.tuple.Pair;

@Data
@AllArgsConstructor
public class GraphFilters {
  public static RelationshipFilter OUTGOING_FILTER =
      QueryUtils.newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.OUTGOING);
  public static RelationshipFilter INCOMING_FILTER =
      QueryUtils.newRelationshipFilter(EMPTY_FILTER, RelationshipDirection.INCOMING);

  public static GraphFilters incomingFilter(Filter sourceEntityFilter) {
    return new GraphFilters(sourceEntityFilter, EMPTY_FILTER, null, null, null, INCOMING_FILTER);
  }

  public static GraphFilters outgoingFilter(Filter sourceEntityFilter) {
    return new GraphFilters(sourceEntityFilter, EMPTY_FILTER, null, null, null, OUTGOING_FILTER);
  }

  public static GraphFilters from(
      Filter sourceEntityFilter,
      Collection<String> relationshipTypes,
      RelationshipFilter relationshipFilter) {
    return new GraphFilters(
        sourceEntityFilter,
        EMPTY_FILTER,
        null,
        null,
        new HashSet<>(relationshipTypes),
        relationshipFilter);
  }

  /** Direction is not important if no filters applied */
  public static GraphFilters ALL =
      new GraphFilters(EMPTY_FILTER, EMPTY_FILTER, null, null, null, INCOMING_FILTER);

  /**
   * Returns the registered names for {@code entityTypes}, matched case-insensitively. Null or empty
   * input returns null, meaning no filter. Throws one {@link IllegalArgumentException} naming every
   * entry that is not a registered entity type.
   */
  @Nullable
  public static Set<String> canonicalEntityTypes(
      @Nonnull final EntityRegistry entityRegistry, @Nullable final Set<String> entityTypes) {
    if (entityTypes == null || entityTypes.isEmpty()) {
      return null;
    }
    final Set<String> canonical = new HashSet<>();
    final Set<String> unknown = new TreeSet<>();
    for (String type : entityTypes) {
      entityRegistry
          .findEntitySpec(type)
          .ifPresentOrElse(spec -> canonical.add(spec.getName()), () -> unknown.add(type));
    }
    if (!unknown.isEmpty()) {
      throw new IllegalArgumentException("Unknown entityTypes: " + unknown);
    }
    return canonical;
  }

  /**
   * Build a GraphFilters that matches all lineage edges across all entity types. The result uses
   * triplet-based filtering so that only (sourceType, destType, relType) combinations that are
   * actually annotated as lineage in the registry are matched.
   */
  public static GraphFilters forLineage(@Nonnull LineageRegistry lineageRegistry) {
    Set<Pair<String, LineageRegistry.EdgeInfo>> triplets = new HashSet<>();
    for (var entry : lineageRegistry.getLineageSpecs().entrySet()) {
      String entityType = entry.getKey();
      LineageRegistry.LineageSpec spec = entry.getValue();
      for (LineageRegistry.EdgeInfo edge :
          Stream.concat(spec.getUpstreamEdges().stream(), spec.getDownstreamEdges().stream())
              .collect(Collectors.toSet())) {
        triplets.add(Pair.of(entityType, edge));
      }
    }
    triplets.addAll(schemaFieldLineageTriplets(lineageRegistry));
    GraphFilters filters =
        new GraphFilters(EMPTY_FILTER, EMPTY_FILTER, null, null, Set.of(), INCOMING_FILTER);
    filters.setAllowedEdgeTriplets(triplets);
    return filters;
  }

  /**
   * Column-level lineage (schemaField DownstreamOf schemaField, and schemaField ConsumesMetric
   * metric from {@code upstreamMetrics.fieldMetrics}). Neither has an {@code isLineage} annotation,
   * so these edges are missing from the registry's lineage specs and are added here. Both point
   * from the downstream field, like table-level lineage. Chart/dashboard {@code consumesField}
   * edges are not: the scroll endpoint would orient them backwards.
   */
  private static Set<Pair<String, LineageRegistry.EdgeInfo>> schemaFieldLineageTriplets(
      @Nonnull LineageRegistry lineageRegistry) {
    return Stream.of(LineageDirection.UPSTREAM, LineageDirection.DOWNSTREAM)
        .flatMap(
            direction ->
                lineageRegistry
                    .getLineageRelationships(SCHEMA_FIELD_ENTITY_NAME, direction)
                    .stream())
        .filter(
            edge ->
                ("DownstreamOf".equals(edge.getType())
                        && SCHEMA_FIELD_ENTITY_NAME.equals(edge.getOpposingEntityType()))
                    || ("ConsumesMetric".equals(edge.getType())
                        && edge.getDirection() == RelationshipDirection.OUTGOING
                        && METRIC_ENTITY_NAME.equals(edge.getOpposingEntityType())))
        .map(edge -> Pair.of(SCHEMA_FIELD_ENTITY_NAME.toLowerCase(), edge))
        .collect(Collectors.toSet());
  }

  @Nonnull private Filter sourceEntityFilter;

  @Nonnull private Filter destinationEntityFilter;

  @Nullable private Set<String> sourceTypes;

  @Nullable private Set<String> destinationTypes;

  @Nonnull private Set<String> relationshipTypes;

  @Nonnull private RelationshipFilter relationshipFilter;

  @Nullable private RelationshipDirection relationshipDirection;

  /**
   * When set, filters edges by (sourceEntityType, destinationEntityType, relationshipType) triples
   * using OR logic — an edge matches if it belongs to ANY of the listed triplets. This gets applied
   * on top of the independent sourceTypes/destinationTypes/relationshipTypes filters, but generally
   * should not be used in combination with them. This is meant for more precise filters, e.g.
   * lineage edges where a relationship type may exist across entity types but only some
   * combinations constitute lineage.
   */
  @Nullable private Set<Pair<String, LineageRegistry.EdgeInfo>> allowedEdgeTriplets;

  public GraphFilters(
      @Nonnull Filter sourceEntityFilter,
      @Nonnull Filter destinationEntityFilter,
      @Nullable Set<String> sourceTypes,
      @Nullable Set<String> destinationTypes,
      @Nullable Set<String> relationshipTypes,
      @Nonnull RelationshipFilter relationshipFilter) {
    this.sourceEntityFilter = sourceEntityFilter;
    this.destinationEntityFilter = destinationEntityFilter;
    this.sourceTypes = sourceTypes;
    this.destinationTypes = destinationTypes;
    this.relationshipTypes = relationshipTypes != null ? relationshipTypes : Set.of();
    this.relationshipFilter = normalizeRelationshipFilter(relationshipFilter);
    this.relationshipDirection = relationshipFilter.getDirection();
  }

  @Nonnull
  private static RelationshipFilter normalizeRelationshipFilter(
      @Nonnull RelationshipFilter filter) {
    if (filter.getOr() != null) {
      return filter;
    }
    return new RelationshipFilter()
        .setDirection(filter.getDirection())
        .setOr(new ConjunctiveCriterionArray());
  }

  public boolean isSourceTypesFilterEnabled() {
    return sourceTypes != null && !sourceTypes.isEmpty();
  }

  public boolean isDestinationTypesFilterEnabled() {
    return destinationTypes != null && !destinationTypes.isEmpty();
  }

  /**
   * @return ordered list of source types or null if no source types defined
   */
  @Nullable
  public List<String> getSourceTypesOrdered() {
    if (sourceTypes == null) {
      return null;
    }
    return sourceTypes.stream().sorted().collect(Collectors.toList());
  }

  /**
   * @return ordered list of destination types or null if no destination types defined
   */
  @Nullable
  public List<String> getDestinationTypesOrdered() {
    if (destinationTypes == null) {
      return null;
    }
    return destinationTypes.stream().sorted().collect(Collectors.toList());
  }

  /**
   * @return ordered list of relationship types, empty list if no types defined
   */
  @Nonnull
  public List<String> getRelationshipTypesOrdered() {
    return relationshipTypes.stream().sorted().collect(Collectors.toList());
  }

  public boolean noResultsByType() {
    return sourceTypes != null && sourceTypes.isEmpty()
        || destinationTypes != null && destinationTypes.isEmpty();
  }
}
