package com.linkedin.metadata.structuredproperties.util;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.structured.StructuredPropertySettings;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

public final class RelationshipProperties {

  private static final String RELATIONSHIP_TYPE_FIELD = "relationshipType";
  private static final String IS_RELATIONSHIP_FIELD = "isRelationship";
  // A relationshipType backs at most one relationship property; the slack covers a shared type.
  private static final int MAX_CANDIDATES = 10;

  private RelationshipProperties() {}

  /**
   * The relationship structured properties whose settings point at {@code relationshipType},
   * soft-deleted ones included. Search finds the candidates; their stored settings confirm them,
   * since the index can be stale.
   */
  @Nonnull
  public static Set<Urn> pointingAt(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Urn relationshipType,
      @Nonnull RetrieverContext retrieverContext) {
    final Set<Urn> candidates =
        retrieverContext
            .getSearchRetriever()
            .scroll(
                List.of(STRUCTURED_PROPERTY_ENTITY_NAME),
                relationshipTypeFilter(relationshipType),
                null,
                MAX_CANDIDATES,
                List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
                SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED)
            .getEntities()
            .stream()
            .map(SearchEntity::getEntity)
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
}
