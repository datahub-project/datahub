package com.linkedin.datahub.graphql.resolvers.entity.versioning;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgumentByTypeRef;
import static com.linkedin.metadata.authorization.ApiOperation.UPDATE;

import com.datahub.authorization.AuthUtil;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.VersionProperties;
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
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.ListCurrentVersionsResult;
import com.linkedin.datahub.graphql.generated.PinnedReference;
import com.linkedin.datahub.graphql.generated.PinnedReferenceStatus;
import com.linkedin.datahub.graphql.generated.ResolvedVersion;
import com.linkedin.datahub.graphql.generated.VersionSet;
import com.linkedin.datahub.graphql.resolvers.load.EntityTypeResolver;
import com.linkedin.datahub.graphql.types.common.mappers.UrnToEntityMapper;
import com.linkedin.datahub.graphql.types.entitytype.EntityTypeMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.BatchResolveItem;
import com.linkedin.metadata.entity.versioning.BatchResolveResult;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRequest;
import com.linkedin.metadata.entity.versioning.VersionSnapshotResult;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotVisibility;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;

/**
 * GraphQL resolvers for version snapshots. All are gated by the entityVersioning flag and, while
 * the feature is in progress, the entitySnapshotting flag.
 */
public final class VersionSnapshotResolvers {

  private VersionSnapshotResolvers() {}

  private static void requireFeature(@Nonnull FeatureFlags featureFlags) {
    if (!featureFlags.isEntityVersioning()) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.FEATURE_DISABLED,
          "Entity versioning is disabled; set ENTITY_VERSIONING_ENABLED=true to use version snapshots.");
    }
    if (!featureFlags.isEntitySnapshotting()) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.FEATURE_DISABLED,
          "Version snapshots are disabled; set ENTITY_SNAPSHOTTING_ENABLED=true to use them.");
    }
  }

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

  @Nullable
  private static EntityResponse getAspect(
      @Nonnull QueryContext context,
      @Nonnull EntityClient entityClient,
      @Nonnull Urn urn,
      @Nonnull String aspectName) {
    try {
      final EntityResponse response =
          entityClient.getV2(
              context.getOperationContext(), urn.getEntityType(), urn, ImmutableSet.of(aspectName));
      return response != null && response.getAspects().containsKey(aspectName) ? response : null;
    } catch (Exception e) {
      throw new RuntimeException("Failed to read " + aspectName + " of " + urn, e);
    }
  }

  /** The version set the entity already belongs to, or null (first snapshot not taken yet). */
  @Nullable
  private static Urn versionSetOf(
      @Nonnull QueryContext context, @Nonnull EntityClient entityClient, @Nonnull Urn urn) {
    final EntityResponse response =
        getAspect(context, entityClient, urn, Constants.VERSION_PROPERTIES_ASPECT_NAME);
    return response == null
        ? null
        : new VersionProperties(
                response
                    .getAspects()
                    .get(Constants.VERSION_PROPERTIES_ASPECT_NAME)
                    .getValue()
                    .data())
            .getVersionSet();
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
   * version set, on that set (which is authorized as its HEAD).
   */
  @RequiredArgsConstructor
  public static class CreateVersionSnapshotResolver
      implements DataFetcher<CompletableFuture<CreateVersionSnapshotResult>> {
    private final EntityVersioningService entityVersioningService;
    private final FeatureFlags featureFlags;
    private final EntityClient entityClient;

    @Override
    public CompletableFuture<CreateVersionSnapshotResult> get(DataFetchingEnvironment env) {
      requireFeature(featureFlags);
      final QueryContext context = env.getContext();
      final CreateVersionSnapshotInput input =
          bindArgument(env.getArgument("input"), CreateVersionSnapshotInput.class);
      final Urn urn = parseUrn(input.getUrn());
      if (!AuthUtil.isAPIAuthorizedEntityUrns(
          context.getOperationContext(), UPDATE, ImmutableSet.of(urn))) {
        throw new AuthorizationException(
            "Unauthorized to snapshot " + urn + ": edit rights on the entity are required.");
      }
      return GraphQLConcurrencyUtils.supplyAsync(
          () -> {
            // Check then use: HEAD's set can change between this read and the create. Repointing a
            // set's head needs UPDATE on the set itself, so the window needs that same right.
            final Urn existingSet = versionSetOf(context, entityClient, urn);
            if (existingSet != null
                && !AuthUtil.isAPIAuthorizedEntityUrns(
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
   * resolveVersion: resolves the label from primary storage with the caller's context, then loads
   * the entity through its type. When the caller may not see the live URN or what it resolved to,
   * the result is null, exactly as for a URN that does not exist.
   */
  @RequiredArgsConstructor
  public static class ResolveVersionResolver implements DataFetcher<CompletableFuture<Entity>> {
    private final EntityVersioningService entityVersioningService;
    private final FeatureFlags featureFlags;
    private final List<com.linkedin.datahub.graphql.types.EntityType<?, ?>> entityTypes;

    @Override
    public CompletableFuture<Entity> get(DataFetchingEnvironment env) {
      requireFeature(featureFlags);
      final QueryContext context = env.getContext();
      final Urn urn = parseUrn(env.getArgument("urn"));
      final String version = env.getArgument("version");
      return GraphQLConcurrencyUtils.supplyAsync(
              () -> {
                final OperationContext opContext = context.getOperationContext();
                if (!VersionSnapshotVisibility.canView(opContext, urn)) {
                  return (Entity) null;
                }
                final Urn resolved =
                    VersionSnapshotVisibility.visibleOrAbsent(
                            opContext,
                            entityVersioningService.resolveVersion(opContext, urn, version))
                        .entityUrn();
                return partial(context, resolved);
              },
              this.getClass().getSimpleName(),
              "get")
          .thenCompose(entity -> new EntityTypeResolver(entityTypes, e -> entity).get(env));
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
      requireFeature(featureFlags);
      final QueryContext context = env.getContext();
      final List<BatchResolveVersionInput> inputs =
          bindArgumentByTypeRef(
              env.getArgument("items"), new TypeReference<List<BatchResolveVersionInput>>() {});
      if (inputs.size() > EntityVersioningService.MAX_BATCH_RESOLVE_ITEMS) {
        throw new DataHubGraphQLException(
            "At most " + EntityVersioningService.MAX_BATCH_RESOLVE_ITEMS + " items per call",
            DataHubGraphQLErrorCode.BAD_REQUEST);
      }
      return GraphQLConcurrencyUtils.supplyAsync(
          () -> {
            final OperationContext opContext = context.getOperationContext();
            final List<BatchResolveVersionResult> out =
                new ArrayList<>(Collections.nCopies(inputs.size(), null));
            final List<BatchResolveItem> items = new ArrayList<>();
            final List<Integer> positions = new ArrayList<>();
            for (int i = 0; i < inputs.size(); i++) {
              final BatchResolveVersionInput input = inputs.get(i);
              final String version =
                  input.getVersion() != null
                      ? input.getVersion()
                      : VersionSnapshotMarker.LATEST_LABEL;
              final Urn liveUrn;
              try {
                liveUrn = UrnUtils.getUrn(input.getUrn());
              } catch (RuntimeException e) {
                out.set(i, failed(input.getUrn(), version, "INVALID_URN", "Invalid urn"));
                continue;
              }
              if (VersionSnapshotVisibility.canView(opContext, liveUrn)) {
                items.add(new BatchResolveItem(liveUrn, version));
                positions.add(i);
              } else {
                // Not shown to the service at all: it would answer NOT_LIVE for a snapshot URN.
                out.set(
                    i,
                    resolvedResult(
                        context, liveUrn, version, VersionSnapshotVisibility.absent(liveUrn)));
              }
            }
            final List<BatchResolveResult> results =
                items.isEmpty()
                    ? List.of()
                    : entityVersioningService.batchResolveVersions(opContext, items);
            for (int k = 0; k < results.size(); k++) {
              final BatchResolveResult r = results.get(k);
              if (r.resolved() != null) {
                out.set(
                    positions.get(k),
                    resolvedResult(
                        context,
                        r.item().liveUrn(),
                        r.item().version(),
                        VersionSnapshotVisibility.visibleOrAbsent(opContext, r.resolved())));
              } else {
                out.set(
                    positions.get(k),
                    failed(
                        r.item().liveUrn().toString(),
                        r.item().version(),
                        r.errorCode().name(),
                        r.errorMessage()));
              }
            }
            return out;
          },
          this.getClass().getSimpleName(),
          "get");
    }

    private static BatchResolveVersionResult resolvedResult(
        QueryContext context,
        Urn liveUrn,
        String version,
        com.linkedin.metadata.entity.versioning.ResolvedVersion resolved) {
      final BatchResolveVersionResult res = new BatchResolveVersionResult();
      res.setUrn(liveUrn.toString());
      res.setRequestedVersion(version);
      res.setResolved(toGraphQL(context, resolved));
      return res;
    }

    private static BatchResolveVersionResult failed(
        String urn, String version, String code, String message) {
      final BatchResolveVersionResult res = new BatchResolveVersionResult();
      res.setUrn(urn);
      res.setRequestedVersion(version);
      res.setErrorCode(code);
      res.setErrorMessage(message);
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
      requireFeature(featureFlags);
      final QueryContext context = env.getContext();
      final EntityType entityType = EntityType.valueOf(env.getArgument("entityType"));
      final Integer requested = env.getArgument("count");
      final int count =
          Math.max(
              1,
              Math.min(
                  requested != null ? requested : 100,
                  EntityVersioningService.MAX_LIST_CURRENT_VERSIONS_COUNT));
      final String scrollId = env.getArgument("scrollId");
      return GraphQLConcurrencyUtils.supplyAsync(
          () -> {
            CurrentVersionsPage page =
                entityVersioningService.listCurrentVersions(
                    context.getOperationContext(),
                    EntityTypeMapper.getName(entityType),
                    count,
                    scrollId);
            ListCurrentVersionsResult result = new ListCurrentVersionsResult();
            result.setResults(
                page.results().stream()
                    .filter(
                        r ->
                            VersionSnapshotVisibility.canSee(
                                context.getOperationContext(), r.liveUrn(), r.entityUrn()))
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
