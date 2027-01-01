package com.linkedin.metadata.structuredproperties.util;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_VERSIONED_FIELD_PREFIX;
import static com.linkedin.metadata.utils.CriterionUtils.buildExistsCriterion;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.structured.StructuredPropertyDefinition;
import java.util.Iterator;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;

/**
 * Fetches pages of entity urns which have a value for the given structured property definition,
 * soft-deleted entities and version snapshots included.
 */
@Builder
public class EntityWithPropertyIterator implements Iterator<ScrollResult> {
  // Search refuses a filter on a soft-deleted property unless soft-deleted content is included.
  private static final SearchFlags SEARCH_FLAGS =
      SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED;
  private static final SearchFlags INDEX_FIELD_NAME_FLAGS =
      new SearchFlags(new DataMap(SEARCH_FLAGS.data())).setFilterOnIndexFieldNames(true);

  @Nonnull private final Urn propertyUrn;
  @Nonnull private final StructuredPropertyDefinition definition;
  @Nonnull private final SearchRetriever searchRetriever;
  // When set, entity types this build does not know are left out of the search. After a version
  // rollback a definition can still list types only a newer build registered, and searching an
  // unknown entity type fails the whole scroll.
  @Nullable private final EntityRegistry entityRegistry;
  // Also finds values indexed before the definition's version last changed: each version has its
  // own search field, and an entity that isn't written again stays in the old one.
  private final boolean anyDefinitionVersion;
  // Narrows the search further, e.g. to leave out version snapshots.
  @Builder.Default private final UnaryOperator<Filter> narrowFilter = UnaryOperator.identity();
  private final int count;
  private String scrollId;
  private boolean started;

  private List<String> getEntities() {
    return definition.getEntityTypes().stream()
        .map(StructuredPropertyUtils::getValueTypeId)
        .filter(
            entityType ->
                entityRegistry == null || !handling().isUnknown(entityRegistry, entityType, null))
        .collect(Collectors.toList());
  }

  private Filter getFilter() {
    if (anyDefinitionVersion) {
      final String fieldName = definition.getQualifiedName().replace('.', '_');
      return QueryUtils.newDisjunctiveFilter(
          buildExistsCriterion(STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX + fieldName),
          buildExistsCriterion(STRUCTURED_PROPERTY_MAPPING_VERSIONED_FIELD_PREFIX + fieldName));
    }
    // Cannot rely on automatic field name since the definition is deleted
    return QueryUtils.newDisjunctiveFilter(
        buildExistsCriterion(
            STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX
                + StructuredPropertyUtils.toElasticsearchFieldName(propertyUrn, definition)));
  }

  @Override
  public boolean hasNext() {
    if (started) {
      return scrollId != null;
    }
    // Every listed type unknown to this build: nothing to scroll, and passing the emptied list on
    // would search every entity type. A definition that lists no types does search them all: its
    // list may have been emptied while entities still hold values.
    return definition.getEntityTypes().isEmpty() || !getEntities().isEmpty();
  }

  @Override
  public ScrollResult next() {
    started = true;
    final ScrollResult result =
        searchRetriever.scroll(
            getEntities(),
            narrowFilter.apply(getFilter()),
            scrollId,
            count,
            List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
            anyDefinitionVersion ? INDEX_FIELD_NAME_FLAGS : SEARCH_FLAGS);
    scrollId = result.getScrollId();
    return result;
  }
}
