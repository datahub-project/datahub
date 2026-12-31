package com.linkedin.datahub.graphql.loaders;

import static com.linkedin.metadata.Constants.VERSION_SET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.versionset.VersionSetProperties;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.dataloader.BatchLoaderContextProvider;
import org.dataloader.DataLoader;
import org.dataloader.DataLoaderFactory;
import org.dataloader.DataLoaderOptions;

/**
 * Per-request DataLoader for the stored {@code versionSetProperties} of version sets. Reads every
 * distinct set in a request with one batch read. A set without the aspect resolves to null.
 */
public final class VersionSetPropertiesBatchLoader {

  public static final String LOADER_NAME = "VersionSetProperties";

  private VersionSetPropertiesBatchLoader() {}

  public static DataLoader<Urn, VersionSetProperties> create(
      final EntityClient entityClient, final QueryContext queryContext) {
    final BatchLoaderContextProvider provider = () -> queryContext;
    final DataLoaderOptions options =
        DataLoaderOptions.newOptions().setBatchLoaderContextProvider(provider).build();

    // Keep the batchLoad span under the operation rather than the executor thread.
    final Context batchContext = Context.current();

    return DataLoaderFactory.newDataLoader(
        (keys, env) ->
            GraphQLConcurrencyUtils.supplyAsync(
                () -> {
                  try (Scope ignored = batchContext.makeCurrent()) {
                    return batchLoad(keys, (QueryContext) env.getContext(), entityClient);
                  }
                },
                LOADER_NAME,
                "batchLoad"),
        options);
  }

  @WithSpan
  public static List<VersionSetProperties> batchLoad(
      final List<Urn> setUrns, final QueryContext queryContext, final EntityClient entityClient) {
    final Set<Urn> distinct = new LinkedHashSet<>(setUrns);
    final Map<Urn, EntityResponse> responses;
    try {
      responses =
          entityClient.batchGetV2(
              queryContext.getOperationContext(),
              VERSION_SET_ENTITY_NAME,
              distinct,
              ImmutableSet.of(VERSION_SET_PROPERTIES_ASPECT_NAME));
    } catch (Exception e) {
      // Throw rather than resolve null, which would look like a set without a head.
      throw new RuntimeException(
          String.format("Failed to read %d version sets", distinct.size()), e);
    }

    // DataLoader contract: results[i] must correspond to keys[i].
    final List<VersionSetProperties> ordered = new ArrayList<>(setUrns.size());
    for (Urn urn : setUrns) {
      ordered.add(propertiesOf(responses.get(urn)));
    }
    return ordered;
  }

  @Nullable
  private static VersionSetProperties propertiesOf(@Nullable final EntityResponse response) {
    final EnvelopedAspect aspect =
        response == null ? null : response.getAspects().get(VERSION_SET_PROPERTIES_ASPECT_NAME);
    return aspect == null ? null : new VersionSetProperties(aspect.getValue().data());
  }
}
