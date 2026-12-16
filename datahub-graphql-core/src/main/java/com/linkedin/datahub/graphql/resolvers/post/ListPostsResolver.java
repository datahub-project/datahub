package com.linkedin.datahub.graphql.resolvers.post;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.*;
import static com.linkedin.metadata.Constants.*;

import com.datahub.authentication.Authentication;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.AndFilterInput;
import com.linkedin.datahub.graphql.generated.FacetFilterInput;
import com.linkedin.datahub.graphql.generated.FilterOperator;
import com.linkedin.datahub.graphql.generated.ListPostsInput;
import com.linkedin.datahub.graphql.generated.ListPostsResult;
import com.linkedin.datahub.graphql.resolvers.ResolverUtils;
import com.linkedin.datahub.graphql.types.post.PostMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.EntitySearchIndexResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver.Intent;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class ListPostsResolver implements DataFetcher<CompletableFuture<ListPostsResult>> {
  private static final Integer DEFAULT_START = 0;
  private static final Integer DEFAULT_COUNT = 20;
  private static final String DEFAULT_QUERY = "";
  private static final String CREATED_FIELD_NAME = "created";

  /** Post audit times Search V3 does not index; their V3 equivalents under {@code _system}. */
  private static final Map<String, String> V3_AUDIT_TIME_FIELDS =
      Map.of(
          LAST_MODIFIED_FIELD_NAME, MappingConstants.SYSTEM_MODIFIED_TIME_FIELD,
          CREATED_FIELD_NAME, MappingConstants.SYSTEM_CREATED_TIME_FIELD);

  private final EntityClient _entityClient;
  @Nullable private final EntityIndexConfiguration _entityIndexConfiguration;

  public ListPostsResolver(@Nonnull final EntityClient entityClient) {
    this(entityClient, null);
  }

  public ListPostsResolver(
      @Nonnull final EntityClient entityClient,
      @Nullable final EntityIndexConfiguration entityIndexConfiguration) {
    _entityClient = entityClient;
    _entityIndexConfiguration = entityIndexConfiguration;
  }

  @Override
  public CompletableFuture<ListPostsResult> get(final DataFetchingEnvironment environment)
      throws Exception {
    final QueryContext context = environment.getContext();
    final Authentication authentication = context.getAuthentication();

    final ListPostsInput input =
        bindArgument(environment.getArgument("input"), ListPostsInput.class);
    final Integer start = input.getStart() == null ? DEFAULT_START : input.getStart();
    final Integer count = input.getCount() == null ? DEFAULT_COUNT : input.getCount();
    final String query = input.getQuery() == null ? DEFAULT_QUERY : input.getQuery();
    final String maybeResourceUrn = input.getResourceUrn() == null ? null : input.getResourceUrn();
    final List<AndFilterInput> filters =
        input.getOrFilters() == null ? new ArrayList<>() : input.getOrFilters();
    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            final List<SortCriterion> sortCriteria =
                Collections.singletonList(
                    new SortCriterion()
                        .setField(
                            EntitySearchIndexResolver.indexedField(
                                _entityIndexConfiguration,
                                context.getOperationContext(),
                                LAST_MODIFIED_FIELD_NAME,
                                MappingConstants.SYSTEM_MODIFIED_TIME_FIELD,
                                Intent.SORT))
                        .setOrder(SortOrder.DESCENDING));

            // First, get all Post Urns.
            final SearchResult gmsResult =
                _entityClient.search(
                    context.getOperationContext().withSearchFlags(flags -> flags.setFulltext(true)),
                    POST_ENTITY_NAME,
                    query,
                    buildFilters(context.getOperationContext(), maybeResourceUrn, filters),
                    sortCriteria,
                    start,
                    count);

            // Then, get and hydrate all Posts.
            final Map<Urn, EntityResponse> entities =
                _entityClient.batchGetV2(
                    context.getOperationContext(),
                    POST_ENTITY_NAME,
                    new HashSet<>(
                        gmsResult.getEntities().stream()
                            .map(SearchEntity::getEntity)
                            .collect(Collectors.toList())),
                    null);

            final ListPostsResult result = new ListPostsResult();
            result.setStart(gmsResult.getFrom());
            result.setCount(gmsResult.getPageSize());
            result.setTotal(gmsResult.getNumEntities());
            // batchGetV2 returns an unordered map, so follow the search hits to keep the
            // lastModified sort.
            result.setPosts(
                gmsResult.getEntities().stream()
                    .map(entity -> entities.get(entity.getEntity()))
                    .filter(Objects::nonNull)
                    .map(e -> PostMapper.mapIfRepresentable(context, e))
                    .filter(Objects::nonNull)
                    .collect(Collectors.toList()));
            return result;
          } catch (Exception e) {
            throw new RuntimeException("Failed to list posts", e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  @Nullable
  private Filter buildFilters(
      @Nonnull OperationContext opContext,
      @Nullable final String maybeResourceUrn,
      @Nonnull final List<AndFilterInput> filters) {
    filters.forEach(
        andFilter ->
            Optional.ofNullable(andFilter.getAnd())
                .orElse(List.of())
                .forEach(criterion -> remapAuditTimeField(opContext, criterion)));

    // Or between filters provided by the user and the maybeResourceUrn if present
    if (maybeResourceUrn != null) {
      filters.add(
          new AndFilterInput(
              List.of(
                  new FacetFilterInput(
                      "target", ImmutableList.of(maybeResourceUrn), false, FilterOperator.EQUAL))));
    }

    return ResolverUtils.buildFilter(null, filters);
  }

  /** Search V3 stores post audit times under {@code _system}; V2 keeps the requested field. */
  private void remapAuditTimeField(
      @Nonnull OperationContext opContext, @Nonnull final FacetFilterInput criterion) {
    final String v3Field = V3_AUDIT_TIME_FIELDS.get(criterion.getField());
    if (v3Field != null) {
      criterion.setField(
          EntitySearchIndexResolver.indexedField(
              _entityIndexConfiguration, opContext, criterion.getField(), v3Field, Intent.FILTER));
    }
  }
}
