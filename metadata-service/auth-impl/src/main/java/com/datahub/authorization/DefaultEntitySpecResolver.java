package com.datahub.authorization;

import com.datahub.authentication.group.GroupService;
import com.datahub.authorization.fieldresolverprovider.*;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.util.Pair;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class DefaultEntitySpecResolver implements ContextualEntitySpecResolver {
  private final List<EntityFieldResolverProvider> _entityFieldResolverProviders;
  private final OperationContext systemOperationContext;
  private final SystemEntityClient entityClient;

  public DefaultEntitySpecResolver(
      @Nonnull OperationContext systemOperationContext,
      SystemEntityClient entityClient,
      GroupService groupService) {
    _entityFieldResolverProviders =
        ImmutableList.of(
            new EntityTypeFieldResolverProvider(),
            new EntityUrnFieldResolverProvider(),
            new DomainFieldResolverProvider(entityClient),
            new OwnerFieldResolverProvider(entityClient),
            new DataPlatformInstanceFieldResolverProvider(entityClient),
            new GroupMembershipFieldResolverProvider(groupService),
            new TagFieldResolverProvider(entityClient),
            new ContainerFieldResolverProvider(entityClient),
            new GlossaryFieldResolverProvider(entityClient),
            new StructuredPropertyFieldResolverProvider(entityClient));
    this.systemOperationContext = systemOperationContext;
    this.entityClient = entityClient;
  }

  @Override
  public ResolvedEntitySpec resolve(EntitySpec entitySpec) {
    return resolve(entitySpec, systemOperationContext);
  }

  @Override
  @Nonnull
  public ResolvedEntitySpec resolve(
      @Nonnull EntitySpec entitySpec, @Nonnull OperationContext opContext) {
    final Urn head = versionHeadOf(opContext, entityClient, entitySpec.getEntity());
    if (head == null) {
      return new ResolvedEntitySpec(entitySpec, getFieldResolvers(opContext, entitySpec));
    }
    // Version snapshots, their column copies and version sets are authorized as their HEAD: every
    // field resolver reads HEAD, while URN-based policies match on both the original and HEAD URN.
    final EntitySpec headSpec = new EntitySpec(head.getEntityType(), head.toString());
    final Map<EntityFieldType, FieldResolver> resolvers =
        new HashMap<>(getFieldResolvers(opContext, headSpec));
    final FieldResolver bothUrns =
        FieldResolver.getResolverFromValues(Set.of(entitySpec.getEntity(), head.toString()));
    resolvers.put(EntityFieldType.URN, bothUrns);
    resolvers.put(EntityFieldType.RESOURCE_URN, bothUrns);
    return new ResolvedEntitySpec(entitySpec, resolvers);
  }

  /** HEAD urn when the spec is a snapshot, a snapshot column copy or a version set; else null. */
  @Nullable
  static Urn versionHeadOf(
      @Nonnull OperationContext opContext,
      @Nonnull EntityClient entityClient,
      @Nonnull String raw) {
    try {
      if (raw.isEmpty()) {
        return null;
      }
      if (raw.startsWith("urn:li:" + Constants.VERSION_SET_ENTITY_NAME + ":")) {
        final Urn setUrn = UrnUtils.getUrn(raw);
        final EntityResponse response =
            entityClient.getV2(
                opContext,
                setUrn.getEntityType(),
                setUrn,
                Set.of(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME));
        if (response == null
            || !response.getAspects().containsKey(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME)) {
          return null;
        }
        final VersionSetProperties props =
            new VersionSetProperties(
                response
                    .getAspects()
                    .get(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME)
                    .getValue()
                    .data());
        return props.hasHead() ? props.getHead() : null;
      }
      if (!raw.contains("~")) {
        return null;
      }
      return VersionSnapshotMarkers.headOf(opContext, UrnUtils.getUrn(raw)).orElse(null);
    } catch (Exception e) {
      log.error("Failed to resolve HEAD for {}, authorizing it directly", raw, e);
      return null;
    }
  }

  private Map<EntityFieldType, FieldResolver> getFieldResolvers(
      @Nonnull OperationContext opContext, EntitySpec entitySpec) {
    return _entityFieldResolverProviders.stream()
        .flatMap(
            resolver ->
                resolver.getFieldTypes().stream().map(fieldType -> Pair.of(fieldType, resolver)))
        .collect(
            Collectors.toMap(
                Pair::getKey, pair -> pair.getValue().getFieldResolver(opContext, entitySpec)));
  }
}
