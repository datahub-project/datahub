package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.SearchTemplate;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.search.template.SearchTemplateProperties;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;

/**
 * A search template by urn, or null when it does not exist, the urn is not a search template, or
 * the caller may not read it. A shipped system template is readable by every caller. Shows the name
 * of the template a View names.
 */
public class GetSearchTemplateResolver implements DataFetcher<CompletableFuture<SearchTemplate>> {

  private final EntityClient entityClient;

  public GetSearchTemplateResolver(@Nonnull final EntityClient entityClient) {
    this.entityClient = Objects.requireNonNull(entityClient, "entityClient must not be null");
  }

  @Override
  public CompletableFuture<SearchTemplate> get(final DataFetchingEnvironment environment) {
    final QueryContext context = environment.getContext();
    final String urnString = environment.getArgument("urn");

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final Urn urn = UrnUtils.requireUrn(urnString);
          if (!SEARCH_TEMPLATE_ENTITY_NAME.equals(urn.getEntityType())) {
            return null;
          }
          try {
            final EntityResponse response =
                entityClient
                    .batchGetV2(
                        context.getOperationContext(),
                        SEARCH_TEMPLATE_ENTITY_NAME,
                        Set.of(urn),
                        Set.of(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME))
                    .get(urn);
            final SearchTemplateProperties properties =
                ListSearchTemplatesResolver.properties(response);
            return properties == null
                    || !ListSearchTemplatesResolver.canRead(context, urn, properties)
                ? null
                : SearchTemplateMapper.map(urn, properties);
          } catch (Exception e) {
            throw new RuntimeException("Failed to load search template " + urn, e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}
