package com.linkedin.datahub.graphql.types.mappers;

import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.ScrollResults;
import com.linkedin.datahub.graphql.types.common.mappers.util.KnownEntities;
import com.linkedin.metadata.search.SearchResultMetadata;
import java.util.ArrayList;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

public class UrnScrollResultsMapper<T extends RecordTemplate, E extends Entity> {
  public static <T extends RecordTemplate, E extends Entity> ScrollResults map(
      @Nullable final QueryContext context,
      com.linkedin.metadata.search.ScrollResult scrollResult) {
    return new UrnScrollResultsMapper<T, E>().apply(context, scrollResult);
  }

  public ScrollResults apply(
      @Nullable final QueryContext context, com.linkedin.metadata.search.ScrollResult input) {
    final ScrollResults result = new ScrollResults();

    if (!input.hasScrollId() && (!input.hasPageSize() || !input.hasNumEntities())) {
      return result;
    }

    result.setNextScrollId(input.getScrollId());
    result.setCount(input.getPageSize());
    result.setTotal(input.getNumEntities());

    final SearchResultMetadata searchResultMetadata = input.getMetadata();
    if (handling().toleratesUnknownEntityAspect()) {
      result.setSearchResults(UrnSearchResultsMapper.mapKnownResults(context, input.getEntities()));
    } else {
      final Set<Urn> unrepresentablePolicies =
          UrnSearchResultsMapper.unrepresentablePolicies(context, input.getEntities());
      result.setSearchResults(
          input.getEntities().stream()
              .filter(r -> !unrepresentablePolicies.contains(r.getEntity()))
              .filter(r -> !KnownEntities.isOmitted(context, r.getEntity()))
              .map(r -> MapperUtils.mapResult(context, r))
              .collect(Collectors.toList()));
    }
    result.setFacets(
        searchResultMetadata.getAggregations().stream()
            .map(f -> MapperUtils.mapFacet(context, f))
            .collect(Collectors.toList()));
    if (searchResultMetadata.hasRouteChain()) {
      result.setRouteChain(new ArrayList<>(searchResultMetadata.getRouteChain()));
    }

    return result;
  }
}
