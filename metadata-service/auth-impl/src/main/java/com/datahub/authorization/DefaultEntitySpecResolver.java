package com.datahub.authorization;

import com.datahub.authentication.group.GroupService;
import com.datahub.authorization.fieldresolverprovider.*;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.util.Pair;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.net.URISyntaxException;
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
    final VersionLookup lookup = lookupVersion(opContext, entitySpec.getEntity());
    switch (lookup.state()) {
      case NOT_VERSIONED:
        return new ResolvedEntitySpec(entitySpec, getFieldResolvers(opContext, entitySpec));
      case UNRESOLVABLE:
        // Fail closed: no field values, and PolicyEngine matches no resource criterion on this
        // spec, so only policies without resource criteria can apply.
        return new VersionedResolvedEntitySpec(entitySpec, Map.of(), null);
      default:
        return resolveAsHead(opContext, entitySpec, lookup.head());
    }
  }

  /**
   * Version snapshots, their column copies and version sets are authorized as their HEAD: every
   * field resolver reads HEAD, while URN- and type-based policies match on both the original and
   * HEAD (a {@code type=versionSet} policy still matches a set). HEAD is taken as recorded and
   * never chased further, so a snapshot cannot grant more than the entity it points at.
   */
  private ResolvedEntitySpec resolveAsHead(
      @Nonnull OperationContext opContext, @Nonnull EntitySpec entitySpec, @Nonnull Urn head) {
    final EntitySpec headSpec = new EntitySpec(head.getEntityType(), head.toString());
    final Map<EntityFieldType, FieldResolver> resolvers =
        new HashMap<>(getFieldResolvers(opContext, headSpec));
    final FieldResolver bothUrns =
        FieldResolver.getResolverFromValues(Set.of(entitySpec.getEntity(), head.toString()));
    resolvers.put(EntityFieldType.URN, bothUrns);
    resolvers.put(EntityFieldType.RESOURCE_URN, bothUrns);
    // A snapshot has HEAD's type, so the two can be equal; Set.of would reject the duplicate.
    final FieldResolver bothTypes =
        FieldResolver.getResolverFromValues(
            Set.copyOf(List.of(entitySpec.getType(), head.getEntityType())));
    resolvers.put(EntityFieldType.TYPE, bothTypes);
    resolvers.put(EntityFieldType.RESOURCE_TYPE, bothTypes);
    return new VersionedResolvedEntitySpec(entitySpec, resolvers, head);
  }

  private enum VersionState {
    NOT_VERSIONED,
    UNRESOLVABLE,
    HAS_HEAD
  }

  /**
   * Outcome of looking up whether a spec is a snapshot, a column copy or a version set; {@code
   * head} is set only for {@code HAS_HEAD}.
   */
  private record VersionLookup(@Nonnull VersionState state, @Nullable Urn head) {
    static final VersionLookup NOT_VERSIONED = new VersionLookup(VersionState.NOT_VERSIONED, null);
    static final VersionLookup UNRESOLVABLE = new VersionLookup(VersionState.UNRESOLVABLE, null);

    static VersionLookup of(@Nonnull Urn head) {
      return new VersionLookup(VersionState.HAS_HEAD, head);
    }
  }

  /**
   * Looks up the HEAD of a snapshot, snapshot column copy or version set. Snapshots are only
   * written server-side (the write validator keeps {@code versionSnapshot} and {@code
   * versionSnapshotHead} server-only on every API path), and only a key row whose marker names its
   * own URN counts, so a marked row's head pointer is trusted. A marked row with a missing or
   * unparseable head, or a failed lookup, is {@code UNRESOLVABLE} and denied rather than authorized
   * as itself.
   *
   * <p>Markers are read through {@link VersionSnapshotMarkers}, whose per-pod positive cache is
   * bounded by {@link VersionSnapshotMarkers#MAX_CACHE_ENTRIES} entries and is invalidated only on
   * the pod that hard-deletes. If a snapshot is hard-deleted and a live entity is later created at
   * the same URN, other pods keep authorizing it as the old HEAD until the entry is evicted or the
   * pod restarts.
   *
   * <p>A version set is authorized as its current head. The head is server-managed: only the
   * snapshot service sets it ({@code VersionSetPropertiesValidator} rejects user changes). A set
   * whose recorded head no longer exists (hard-deleted) is authorized as itself, so a dead head can
   * never widen access to the set.
   */
  private VersionLookup lookupVersion(@Nonnull OperationContext opContext, @Nonnull String raw) {
    if (raw.isEmpty()) {
      return VersionLookup.NOT_VERSIONED;
    }
    final Urn urn;
    try {
      urn = UrnUtils.getUrn(raw);
    } catch (RuntimeException e) {
      return VersionLookup.NOT_VERSIONED;
    }
    final boolean isVersionSet = Constants.VERSION_SET_ENTITY_NAME.equals(urn.getEntityType());
    final boolean mightBeSnapshot = raw.contains(VersionSnapshotMarker.URN_SEPARATOR);
    if (!isVersionSet && !mightBeSnapshot) {
      return VersionLookup.NOT_VERSIONED;
    }
    try {
      if (isVersionSet) {
        return lookupVersionSetHead(opContext, urn);
      }
      if (!VersionSnapshotMarkers.isSnapshot(opContext, urn)) {
        return VersionLookup.NOT_VERSIONED;
      }
      return VersionSnapshotMarkers.headOf(opContext, urn)
          .map(VersionLookup::of)
          .orElse(VersionLookup.UNRESOLVABLE);
    } catch (Exception e) {
      log.warn("Failed to resolve HEAD for {}, denying: {}", raw, e.toString());
      return VersionLookup.UNRESOLVABLE;
    }
  }

  private VersionLookup lookupVersionSetHead(
      @Nonnull OperationContext opContext, @Nonnull Urn versionSetUrn)
      throws RemoteInvocationException, URISyntaxException {
    final OperationContext primaryContext = opContext.withReadPreference(ReadPreference.PRIMARY);
    final EntityResponse response =
        entityClient.getV2(
            primaryContext,
            versionSetUrn.getEntityType(),
            versionSetUrn,
            Set.of(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME));
    if (response == null
        || !response.getAspects().containsKey(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME)) {
      return VersionLookup.NOT_VERSIONED;
    }
    final VersionSetProperties props =
        new VersionSetProperties(
            response
                .getAspects()
                .get(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME)
                .getValue()
                .data());
    if (!props.hasHead()) {
      return VersionLookup.NOT_VERSIONED;
    }
    final Urn head = props.getHead();
    final boolean headExists = headRowExists(primaryContext, head);
    return headExists ? VersionLookup.of(head) : VersionLookup.NOT_VERSIONED;
  }

  /**
   * Whether HEAD's rows are still in primary storage. Soft-deleted rows count as existing: a
   * soft-deleted HEAD still carries the owners and domain the set is authorized against, and only a
   * hard delete leaves the set with nothing to authorize as.
   */
  private boolean headRowExists(@Nonnull OperationContext primaryContext, @Nonnull Urn head)
      throws RemoteInvocationException {
    final boolean includeSoftDeleted = true;
    return entityClient.exists(primaryContext, head, includeSoftDeleted);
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
