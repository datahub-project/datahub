package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.buildFilter;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;

import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.AndFilterInput;
import com.linkedin.datahub.graphql.generated.DataHubViewType;
import com.linkedin.datahub.graphql.generated.FacetFilterInput;
import com.linkedin.datahub.graphql.generated.FilterOperator;
import com.linkedin.datahub.graphql.generated.ListSearchTemplatesInput;
import com.linkedin.datahub.graphql.generated.ListSearchTemplatesResult;
import com.linkedin.datahub.graphql.generated.SearchTemplate;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Lists the search templates a View of the given type may name, as {@code
 * DataHubViewSearchTemplateValidator} decides: a global View system and global templates, a
 * personal View also the caller's personal templates. A personal View is edited only by its
 * creator, so the caller stands for the creator. The validator stays the final check.
 */
public class ListSearchTemplatesResolver
    implements DataFetcher<CompletableFuture<ListSearchTemplatesResult>> {

  static final String NAME_FIELD = "name";
  static final String TYPE_FIELD = "type";
  static final String EDITABLE_FIELD = "editable";
  static final String OWNERS_FIELD = "owners";
  private static final String PERSONAL = "PERSONAL";
  private static final String GLOBAL = "GLOBAL";
  private static final int DEFAULT_START = 0;
  private static final int DEFAULT_COUNT = 20;
  private static final String MATCH_ALL = "*";

  private final EntityClient entityClient;
  private final OperationContext systemOperationContext;

  /**
   * @param systemOperationContext loads each listed template's properties, so a system template is
   *     decided by its stored {@code editable} even when the caller's read of it would be refused
   */
  public ListSearchTemplatesResolver(
      @Nonnull final EntityClient entityClient,
      @Nonnull final OperationContext systemOperationContext) {
    this.entityClient = Objects.requireNonNull(entityClient, "entityClient must not be null");
    this.systemOperationContext =
        Objects.requireNonNull(systemOperationContext, "systemOperationContext must not be null");
  }

  @Override
  public CompletableFuture<ListSearchTemplatesResult> get(
      final DataFetchingEnvironment environment) {
    final QueryContext context = environment.getContext();
    final ListSearchTemplatesInput input =
        bindArgument(environment.getArgument("input"), ListSearchTemplatesInput.class);

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final int start = input.getStart() == null ? DEFAULT_START : input.getStart();
          final int count = input.getCount() == null ? DEFAULT_COUNT : input.getCount();
          final String query =
              input.getQuery() == null || input.getQuery().isBlank()
                  ? MATCH_ALL
                  : input.getQuery().trim();
          try {
            final SearchResult searchResult =
                entityClient.search(
                    context.getOperationContext().withSearchFlags(flags -> flags.setFulltext(true)),
                    SEARCH_TEMPLATE_ENTITY_NAME,
                    query,
                    buildFilters(input.getViewType(), context.getActorUrn()),
                    sortCriteria(query),
                    start,
                    count);

            final List<SearchTemplate> templates =
                hydrate(
                    context,
                    searchResult.getEntities().stream()
                        .map(SearchEntity::getEntity)
                        .collect(Collectors.toList()));
            final ListSearchTemplatesResult result = new ListSearchTemplatesResult();
            result.setStart(searchResult.getFrom());
            result.setCount(templates.size());
            result.setTotal(searchResult.getNumEntities());
            result.setSearchTemplates(templates);
            return result;
          } catch (Exception e) {
            throw new RuntimeException("Failed to list search templates", e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  /** Relevance for a query; by name for the full list, so it reads in a stable order. */
  @Nonnull
  private static List<SortCriterion> sortCriteria(@Nonnull String query) {
    if (!MATCH_ALL.equals(query)) {
      return Collections.emptyList();
    }
    return List.of(new SortCriterion().setField(NAME_FIELD).setOrder(SortOrder.ASCENDING));
  }

  /**
   * Global and system templates for either View type, and personal templates the caller owns for a
   * personal View. A system template counts as global whatever its stored type, so a template
   * marked not editable is matched on its own. Global is matched as GLOBAL or unset, not as "not
   * PERSONAL": a type this release does not know reads as personal in {@link
   * SearchTemplateWriteRules#effectiveType}.
   */
  @Nonnull
  static Filter buildFilters(@Nonnull DataHubViewType viewType, @Nonnull String actorUrn) {
    final List<AndFilterInput> anyOf = new ArrayList<>();
    anyOf.add(and(new FacetFilterInput(TYPE_FIELD, List.of(GLOBAL), false, FilterOperator.EQUAL)));
    anyOf.add(and(new FacetFilterInput(TYPE_FIELD, List.of(), true, FilterOperator.EXISTS)));
    anyOf.add(
        and(new FacetFilterInput(EDITABLE_FIELD, List.of("false"), false, FilterOperator.EQUAL)));
    if (viewType == DataHubViewType.PERSONAL) {
      anyOf.add(
          and(
              new FacetFilterInput(TYPE_FIELD, List.of(PERSONAL), false, FilterOperator.EQUAL),
              new FacetFilterInput(OWNERS_FIELD, List.of(actorUrn), false, FilterOperator.EQUAL)));
    }
    return buildFilter(Collections.emptyList(), anyOf);
  }

  @Nonnull
  private static AndFilterInput and(@Nonnull FacetFilterInput... conditions) {
    final AndFilterInput result = new AndFilterInput();
    result.setAnd(ImmutableList.copyOf(conditions));
    return result;
  }

  /**
   * Loads the page in search order. A template the caller may not read, or whose properties are
   * gone because the index lags a delete, is left out. Properties are loaded as the system and the
   * caller's read is decided per template, so a system template is listed for every caller.
   */
  @Nonnull
  private List<SearchTemplate> hydrate(@Nonnull QueryContext context, @Nonnull List<Urn> urns)
      throws Exception {
    if (urns.isEmpty()) {
      return Collections.emptyList();
    }
    final Map<Urn, EntityResponse> responses =
        entityClient.batchGetV2(
            systemOperationContext,
            SEARCH_TEMPLATE_ENTITY_NAME,
            new LinkedHashSet<>(urns),
            Set.of(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME));
    final List<SearchTemplate> results = new ArrayList<>();
    for (final Urn urn : urns) {
      final SearchTemplateProperties properties = properties(responses.get(urn));
      if (properties != null && canRead(context, urn, properties)) {
        results.add(SearchTemplateMapper.map(urn, properties));
      }
    }
    return results;
  }

  /**
   * Whether the caller may read the template. A system template ({@code editable: false}) holds no
   * user content and may be the default every search runs, so it is readable without a check, as
   * {@code SearchTemplateSelector} reads it at search time.
   */
  static boolean canRead(
      @Nonnull QueryContext context,
      @Nonnull Urn urn,
      @Nullable SearchTemplateProperties properties) {
    return SearchTemplateWriteRules.isSystem(properties)
        || AuthorizationUtils.canView(context.getOperationContext(), urn);
  }

  @Nullable
  static SearchTemplateProperties properties(@Nullable EntityResponse response) {
    if (response == null) {
      return null;
    }
    final EnvelopedAspect aspect =
        response.getAspects().get(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME);
    return aspect == null ? null : new SearchTemplateProperties(aspect.getValue().data());
  }
}
