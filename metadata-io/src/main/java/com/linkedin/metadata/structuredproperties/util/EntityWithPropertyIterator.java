package com.linkedin.metadata.structuredproperties.util;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX;
import static com.linkedin.metadata.utils.CriterionUtils.buildExistsCriterion;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.structured.StructuredPropertyDefinition;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;

/** Fetches pages of entity urns which have a value for the given structured property definition */
@Builder
public class EntityWithPropertyIterator implements Iterator<ScrollResult> {
  @Nonnull private final Urn propertyUrn;
  @Nullable private final StructuredPropertyDefinition definition;
  @Nonnull private final SearchRetriever searchRetriever;
  // When set, entity types this build does not know are left out of the search. After a version
  // rollback a definition can still list types only a newer build registered, and searching an
  // unknown entity type fails the whole scroll.
  @Nullable private final EntityRegistry entityRegistry;
  // When set, replaces the retriever's default flags, which leave out soft-deleted entities.
  @Nullable private final SearchFlags searchFlags;
  // Narrows the search further, e.g. to leave out version snapshots when every version is searched.
  @Builder.Default private final UnaryOperator<Filter> narrowFilter = UnaryOperator.identity();
  private int count;
  @Builder.Default private String scrollId = null;
  @Builder.Default private boolean started = false;

  private List<String> getEntities() {
    if (definition != null && definition.getEntityTypes() != null) {
      return definition.getEntityTypes().stream()
          .map(StructuredPropertyUtils::getValueTypeId)
          .filter(
              entityType ->
                  entityRegistry == null || !handling().isUnknown(entityRegistry, entityType, null))
          .collect(Collectors.toList());
    } else {
      return Collections.emptyList();
    }
  }

  private Filter getFilter() {
    Filter propertyFilter = new Filter();
    final ConjunctiveCriterionArray disjunction = new ConjunctiveCriterionArray();
    final ConjunctiveCriterion conjunction = new ConjunctiveCriterion();
    final CriterionArray andCriterion = new CriterionArray();

    // Cannot rely on automatic field name since the definition is deleted
    final Criterion propertyExistsCriterion =
        buildExistsCriterion(
            STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX
                + StructuredPropertyUtils.toElasticsearchFieldName(propertyUrn, definition));

    andCriterion.add(propertyExistsCriterion);
    conjunction.setAnd(andCriterion);
    disjunction.add(conjunction);
    propertyFilter.setOr(disjunction);

    return narrowFilter.apply(propertyFilter);
  }

  @Override
  public boolean hasNext() {
    // Every listed type unknown to this build: nothing to scroll, and passing the emptied list on
    // would search every entity type. A definition that lists no types does search them all: its
    // list may have been emptied while entities still hold values.
    if (!started
        && entityRegistry != null
        && definition != null
        && definition.getEntityTypes() != null
        && !definition.getEntityTypes().isEmpty()
        && getEntities().isEmpty()) {
      return false;
    }
    return !started || scrollId != null;
  }

  @Override
  public ScrollResult next() {
    started = true;
    ScrollResult result =
        searchFlags == null
            ? searchRetriever.scroll(getEntities(), getFilter(), scrollId, count)
            : searchRetriever.scroll(
                getEntities(),
                getFilter(),
                scrollId,
                count,
                List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
                searchFlags);
    scrollId = result.getScrollId();
    return result;
  }
}
