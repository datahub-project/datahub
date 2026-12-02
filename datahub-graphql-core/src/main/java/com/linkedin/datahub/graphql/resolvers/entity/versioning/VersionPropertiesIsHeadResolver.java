package com.linkedin.datahub.graphql.resolvers.entity.versioning;

import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.VersionProperties;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.versionset.VersionSetProperties;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;

/**
 * VersionProperties.isHead: labelled HEAD in a version set that has a stored head. HEAD is a
 * reserved label only in such (snapshot-style) sets; in an ordinary set a version labelled HEAD by
 * its producer is just a version.
 */
@RequiredArgsConstructor
public class VersionPropertiesIsHeadResolver implements DataFetcher<CompletableFuture<Boolean>> {

  private final EntityClient entityClient;

  @Override
  public CompletableFuture<Boolean> get(DataFetchingEnvironment env) {
    final VersionProperties source = env.getSource();
    if (source == null
        || source.getVersion() == null
        || !VersionSnapshotMarker.HEAD_LABEL.equals(source.getVersion().getVersionTag())
        || source.getVersionSet() == null) {
      return CompletableFuture.completedFuture(false);
    }
    final QueryContext context = env.getContext();
    final Urn versionSetUrn = UrnUtils.getUrn(source.getVersionSet().getUrn());
    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            final EntityResponse response =
                entityClient.getV2(
                    context.getOperationContext(),
                    versionSetUrn.getEntityType(),
                    versionSetUrn,
                    ImmutableSet.of(VERSION_SET_PROPERTIES_ASPECT_NAME));
            final EnvelopedAspect aspect =
                response == null
                    ? null
                    : response.getAspects().get(VERSION_SET_PROPERTIES_ASPECT_NAME);
            return aspect != null && new VersionSetProperties(aspect.getValue().data()).hasHead();
          } catch (Exception e) {
            throw new RuntimeException("Failed to read the version set " + versionSetUrn, e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}
