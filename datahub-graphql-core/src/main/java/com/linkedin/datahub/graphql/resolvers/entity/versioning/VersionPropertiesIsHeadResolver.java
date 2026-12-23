package com.linkedin.datahub.graphql.resolvers.entity.versioning;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.VersionProperties;
import com.linkedin.datahub.graphql.loaders.VersionSetPropertiesBatchLoader;
import com.linkedin.datahub.graphql.types.versioning.EntityVersionProperties;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.versionset.VersionSetProperties;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.concurrent.CompletableFuture;
import org.dataloader.DataLoader;

/**
 * VersionProperties.isHead: the entity is the head its version set stores. The label is not used:
 * labels are free text in sets without snapshots. The set is read batched per request.
 */
public class VersionPropertiesIsHeadResolver implements DataFetcher<CompletableFuture<Boolean>> {

  @Override
  public CompletableFuture<Boolean> get(final DataFetchingEnvironment env) {
    final VersionProperties source = env.getSource();
    if (!(source instanceof EntityVersionProperties properties)) {
      return CompletableFuture.completedFuture(false);
    }
    final DataLoader<Urn, VersionSetProperties> loader =
        env.getDataLoaderRegistry().getDataLoader(VersionSetPropertiesBatchLoader.LOADER_NAME);
    final Urn setUrn = UrnUtils.getUrn(properties.getVersionSet().getUrn());
    return loader
        .load(setUrn)
        .thenApply(set -> VersionSnapshotMarker.isHead(properties.getEntityUrn(), set));
  }
}
