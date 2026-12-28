package com.linkedin.datahub.graphql.resolvers.entity.versioning;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgumentByTypeRef;
import static com.linkedin.metadata.authorization.ApiOperation.DELETE;
import static com.linkedin.metadata.authorization.ApiOperation.UPDATE;

import com.datahub.authorization.AuthUtil;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLErrorCode;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.featureflags.FeatureFlags;
import com.linkedin.datahub.graphql.generated.BatchResolveVersionInput;
import com.linkedin.datahub.graphql.generated.BatchResolveVersionResult;
import com.linkedin.datahub.graphql.generated.CreateVersionSnapshotInput;
import com.linkedin.datahub.graphql.generated.CreateVersionSnapshotResult;
import com.linkedin.datahub.graphql.generated.DeleteVersionSetInput;
import com.linkedin.datahub.graphql.generated.DeleteVersionSetResult;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.ListCurrentVersionsResult;
import com.linkedin.datahub.graphql.generated.PinnedReference;
import com.linkedin.datahub.graphql.generated.PinnedReferenceStatus;
import com.linkedin.datahub.graphql.generated.ResolvedVersion;
import com.linkedin.datahub.graphql.generated.VersionSet;
import com.linkedin.datahub.graphql.resolvers.load.EntityTypeResolver;
import com.linkedin.datahub.graphql.types.common.mappers.UrnToEntityMapper;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.VersionSetDeleteResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRequest;
import com.linkedin.metadata.entity.versioning.VersionSnapshotResult;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotApiSupport;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;

/**
 * GraphQL resolvers for version snapshots. All are gated by the entityVersioning and
 * entitySnapshotting flags.
 */
public final class VersionSnapshotResolvers {

  private VersionSnapshotResolvers() {}

  @Nonnull
  private static Urn parseUrn(@Nonnull String urn) {
    try {
      return UrnUtils.getUrn(urn);
    } catch (RuntimeException e) {
      throw new DataHubGraphQLException(
          "Invalid urn: " + urn, DataHubGraphQLErrorCode.BAD_REQUEST, e);
    }
  }

  @Nullable
  private static Entity partial(@Nonnull QueryContext context, @Nullable Urn urn) {
    return urn == null ? null : UrnToEntityMapper.map(context, urn);
  }

  /** A resolution the caller may see; the caller checks visibility first. */
  @Nonnull
  private static ResolvedVersion toGraphQL(
      @Nonnull QueryContext context,
      @Nonnull com.linkedin.metadata.entity.versioning.ResolvedVersion resolved) {
    final ResolvedVersion result = new ResolvedVersion();
    result.setUrn(resolved.liveUrn().toString());
    result.setVersion(resolved.label());
    result.setEntity(partial(context, resolved.entityUrn()));
    return result;
  }

  /**
   * createVersionSnapshot: needs edit rights on the live entity and, when the entity already has a
   * version set, UPDATE on that set's own URN.
   */
  @RequiredArgsConstructor
  public static class CreateVersionSnapshotResolver
      implements DataFetcher<CompletableFuture<CreateVersionSnapshotResult>> {
    private final EntityVersioningService entityVersioningService;
    private final FeatureFlags featureFlags;

    @Override
    public CompletableFuture<CreateVersionSnapshotResult> get(DataFetchingEnvironment env) {
      VersionSnapshotApiSupport.requireEnabled(featureFlags);
      final QueryContext context = env.getContext();
      final CreateVersionSnapshotInput input =
          bindArgument(env.getArgument("input"), CreateVersionSnapshotInput.class);
      final Urn urn = parseUrn(input.getUrn());
      if (!AuthUtil.isAuthorizedEntityUrns(
          context.getOperationContext(), UPDATE, ImmutableSet.of(urn))) {
        throw new AuthorizationException(
            "Unauthorized to snapshot " + urn + ": edit rights on the entity are required.");
      }
      return GraphQLConcurrencyUtils.supplyAsync(
          () -> {
            final Urn existingSet =
                VersionSnapshotApiSupport.versionSetToAuthorize(context.getOperationContext(), urn);
            if (existingSet != null
                && !AuthUtil.isAuthorizedEntityUrns(
                    context.getOperationContext(), UPDATE, ImmutableSet.of(existingSet))) {
              throw new AuthorizationException(
                  "Unauthorized to snapshot "
                      + urn
                      + ": edit rights on its version set are required.");
            }
            VersionSnapshotResult result =
                entityVersioningService.createVersionSnapshot(
                    context.getOperationContext(),
                    urn,
                    VersionSnapshotRequest.builder()
                        .label(
                            input.getSnapshotVersion() != null
                                ? input.getSnapshotVersion().getVersion()
                                : null)
                        .sortId(
                            input.getSnapshotVersion() != null
                                ? input.getSnapshotVersion().getSortId()
                                : null)
                        .expectedLatest(input.getExpectedLatest())
                        .ifUnmodifiedSince(input.getIfUnmodifiedSince())
                        .authorizedVersionSet(
                            new VersionSnapshotRequest.AuthorizedVersionSet(existingSet))
                        .build());
            CreateVersionSnapshotResult out = new CreateVersionSnapshotResult();
            out.setSnapshot(partial(context, result.snapshotUrn()));
            out.setVersion(result.label());
            out.setAlreadyExisted(result.alreadyExisted());
            out.setPins(
                result.pins().stream()
                    .map(
                        pin -> {
                          PinnedReference p = new PinnedReference();
                          p.setAspect(pin.aspect());
                          p.setFrom(pin.from().toString());
                          p.setTo(pin.to().toString());
                          p.setStatus(PinnedReferenceStatus.valueOf(pin.status().name()));
                          return p;
                        })
                    .collect(Collectors.toList()));
            VersionSet versionSet = new VersionSet();
            versionSet.setUrn(result.versionSetUrn().toString());
            versionSet.setType(EntityType.VERSION_SET);
            out.setVersionSet(versionSet);
            return out;
          },
          this.getClass().getSimpleName(),
          "get");
    }
  }

  /**
   * deleteVersionSet: needs DELETE on the set and, while it exists, on its HEAD, whether or not
   * HEAD is deleted too. Not gated by the flags: a set with a HEAD can't be deleted any other way.
   */
  @RequiredArgsConstructor
  public static class DeleteVersionSetResolver
      implements DataFetcher<CompletableFuture<DeleteVersionSetResult>> {
    private final EntityVersioningService entityVersioningService;

    @Override
    public CompletableFuture<DeleteVersionSetResult> get(DataFetchingEnvironment env) {
      final QueryContext context = env.getContext();
      final DeleteVersionSetInput input =
          bindArgument(env.getArgument("input"), DeleteVersionSetInput.class);
      final Urn versionSetUrn = parseUrn(input.getVersionSet());
      final boolean deleteHead = Boolean.TRUE.equals(input.getDeleteHead());
      return GraphQLConcurrencyUtils.supplyAsync(
          () -> {
            final VersionSnapshotApiSupport.SetDeleteTargets targets =
                VersionSnapshotApiSupport.targetsToAuthorizeForSetDelete(
                    context.getOperationContext(), versionSetUrn);
            if (!AuthUtil.isAuthorizedEntityUrns(
                context.getOperationContext(), DELETE, targets.urns())) {
              throw new AuthorizationException(
                  "Unauthorized to delete "
                      + versionSetUrn
                      + ": delete rights on the version set and its HEAD are required.");
            }
            final VersionSetDeleteResult result =
                entityVersioningService.deleteVersionSet(
                    context.getOperationContext(), versionSetUrn, deleteHead, targets.head());
            final DeleteVersionSetResult out = new DeleteVersionSetResult();
            out.setVersionSet(result.versionSetUrn().toString());
            out.setHead(result.headUrn().toString());
            out.setDeletedSnapshots(
                result.deletedSnapshots().stream().map(Urn::toString).collect(Collectors.toList()));
            out.setDeletedColumnCopies(result.deletedColumnCopies());
            out.setHeadDeleted(result.headDeleted());
            out.setQueued(result.queued());
            return out;
          },
          this.getClass().getSimpleName(),
          "get");
    }
  }

  /**
   * resolveVersion: resolves the label from primary storage with the caller's context, then loads
   * the entity through its type. When the caller may not see the live URN, or a label it resolved
   * to, the result is null, exactly as for a URN or label that does not exist; a hidden latest
   * resolves to HEAD, as for an entity with no snapshot yet.
   */
  @RequiredArgsConstructor
  public static class ResolveVersionResolver implements DataFetcher<CompletableFuture<Entity>> {
    private final EntityVersioningService entityVersioningService;
    private final FeatureFlags featureFlags;
    private final List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> entityTypes;

    @Override
    public CompletableFuture<Entity> get(DataFetchingEnvironment env) {
      VersionSnapshotApiSupport.requireEnabled(featureFlags);
      final QueryContext context = env.getContext();
      final Urn urn = parseUrn(env.getArgument("urn"));
      final String version = env.getArgument("version");
      return GraphQLConcurrencyUtils.supplyAsync(
              () -> {
                final Urn resolved =
                    VersionSnapshotApiSupport.resolve(
                            context.getOperationContext(), entityVersioningService, urn, version)
                        .entityUrn();
                return partial(context, resolved);
              },
              this.getClass().getSimpleName(),
              "get")
          .thenCompose(
              entity -> {
                if (entity == null) {
                  return CompletableFuture.completedFuture(null);
                }
                final CompletableFuture<Entity> loaded =
                    new EntityTypeResolver(entityTypes, e -> entity).get(env);
                // This load is queued after the query level has dispatched its data loaders, so
                // nothing else would dispatch it.
                env.getDataLoaderRegistry().dispatchAll();
                return loaded;
              });
    }
  }

  /**
   * batchResolveVersions: one result per item, in request order. A malformed urn or a versioning
   * rule violation fails only that item; more than the maximum item count is a request error.
   */
  @RequiredArgsConstructor
  public static class BatchResolveVersionsResolver
      implements DataFetcher<CompletableFuture<List<BatchResolveVersionResult>>> {
    private final EntityVersioningService entityVersioningService;
    private final FeatureFlags featureFlags;

    @Override
    public CompletableFuture<List<BatchResolveVersionResult>> get(DataFetchingEnvironment env) {
      VersionSnapshotApiSupport.requireEnabled(featureFlags);
      final QueryContext context = env.getContext();
      final List<BatchResolveVersionInput> inputs =
          bindArgumentByTypeRef(
              env.getArgument("items"), new TypeReference<List<BatchResolveVersionInput>>() {});
      final List<VersionSnapshotApiSupport.RequestedVersion> items =
          inputs.stream()
              .map(i -> new VersionSnapshotApiSupport.RequestedVersion(i.getUrn(), i.getVersion()))
              .collect(Collectors.toList());
      return GraphQLConcurrencyUtils.supplyAsync(
          () ->
              VersionSnapshotApiSupport.batchResolve(
                      context.getOperationContext(), entityVersioningService, items)
                  .stream()
                  .map(r -> toBatchResult(context, r))
                  .collect(Collectors.toList()),
          this.getClass().getSimpleName(),
          "get");
    }

    private static BatchResolveVersionResult toBatchResult(
        @Nonnull QueryContext context, @Nonnull VersionSnapshotApiSupport.BatchItemResult r) {
      final BatchResolveVersionResult res = new BatchResolveVersionResult();
      res.setUrn(r.urn());
      res.setRequestedVersion(r.requestedVersion());
      res.setResolved(r.resolved() != null ? toGraphQL(context, r.resolved()) : null);
      res.setErrorCode(r.errorCode());
      res.setErrorMessage(r.errorMessage());
      return res;
    }
  }

  @RequiredArgsConstructor
  public static class ListCurrentVersionsResolver
      implements DataFetcher<CompletableFuture<ListCurrentVersionsResult>> {
    private final EntityVersioningService entityVersioningService;
    private final FeatureFlags featureFlags;

    @Override
    public CompletableFuture<ListCurrentVersionsResult> get(DataFetchingEnvironment env) {
      VersionSnapshotApiSupport.requireEnabled(featureFlags);
      final QueryContext context = env.getContext();
      final String entityName =
          VersionSnapshotApiSupport.snapshottableEntityName(
              context.getOperationContext().getEntityRegistry(), env.getArgument("entityType"));
      final Integer count = env.getArgument("count");
      final String scrollId = env.getArgument("scrollId");
      return GraphQLConcurrencyUtils.supplyAsync(
          () -> {
            final CurrentVersionsPage page =
                VersionSnapshotApiSupport.listCurrentVersions(
                    context.getOperationContext(),
                    entityVersioningService,
                    entityName,
                    count,
                    scrollId);
            final ListCurrentVersionsResult result = new ListCurrentVersionsResult();
            result.setResults(
                page.results().stream()
                    .map(r -> toGraphQL(context, r))
                    .collect(Collectors.toList()));
            result.setNextScrollId(page.nextScrollId());
            return result;
          },
          this.getClass().getSimpleName(),
          "get");
    }
  }
}
