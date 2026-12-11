package com.linkedin.metadata.entity.versioning.policy;

import static com.linkedin.metadata.Constants.VERSION_SNAPSHOT_POLICY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SNAPSHOT_POLICY_INFO_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException.Code;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.versionset.EntitySnapshotPolicy;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * The version snapshot policy of each entity type: a stored {@code versionSnapshotPolicy} entity
 * ({@code urn:li:versionSnapshotPolicy:<entityType>}) when an admin wrote one, else the YAML
 * default. A stored policy replaces the type's default entirely; delete it to go back to the
 * default.
 *
 * <p>Stored policies are read through the system entity client and its per-pod cache; the TTL is
 * {@code
 * cache.client.entityClient.entityAspectTTLSeconds.versionSnapshotPolicy.versionSnapshotPolicyInfo},
 * so a policy change reaches every pod within that time.
 */
@Slf4j
public class VersionSnapshotPolicyProvider implements VersionSnapshotRules {

  private final Supplier<SystemEntityClient> entityClient;
  private final Supplier<OperationContext> systemOperationContext;
  private final VersionSnapshotPolicyDefaults defaults;

  /** Types whose stored policy has already been reported as missing default exclusions. */
  private final Set<String> warnedOverrides = ConcurrentHashMap.newKeySet();

  /**
   * @param entityClient supplied lazily: entity registry plugins may need the provider while the
   *     entity client is still being built
   * @param systemOperationContext supplied lazily for the same reason
   * @param defaults the YAML defaults
   */
  public VersionSnapshotPolicyProvider(
      @Nonnull Supplier<SystemEntityClient> entityClient,
      @Nonnull Supplier<OperationContext> systemOperationContext,
      @Nonnull VersionSnapshotPolicyDefaults defaults) {
    this.entityClient = entityClient;
    this.systemOperationContext = systemOperationContext;
    this.defaults = defaults;
  }

  /**
   * The URN of the policy keyed {@code id}.
   *
   * @param id an entity type, or {@code global}
   */
  @Nonnull
  public static Urn policyUrn(@Nonnull String id) {
    return UrnUtils.getUrn("urn:li:" + VERSION_SNAPSHOT_POLICY_ENTITY_NAME + ":" + id);
  }

  @Nonnull
  @Override
  public Optional<SnapshotRule> rule(@Nonnull String entityType) {
    final OperationContext opContext = systemOperationContext.get();
    final Optional<VersionSnapshotPolicyInfo> stored = stored(opContext, entityType);
    if (stored.isEmpty()) {
      failIfDefaultRejected(entityType);
    }
    final Optional<VersionSnapshotPolicyInfo> fallback = defaults.get(entityType);
    final VersionSnapshotPolicyInfo info = stored.or(() -> fallback).orElse(null);
    if (info == null) {
      return Optional.empty();
    }
    final List<String> errors =
        VersionSnapshotPolicyChecks.check(entityType, info, opContext.getEntityRegistry());
    if (!errors.isEmpty()) {
      final String message =
          String.format(
              "Invalid version snapshot policy %s (%s): %s",
              policyUrn(entityType),
              stored.isPresent() ? "stored" : "default",
              String.join("; ", errors));
      log.error(message);
      throw new VersionSnapshotException(Code.INVALID_SNAPSHOT_POLICY, message);
    }
    if (stored.isPresent() && fallback.isPresent()) {
      warnIfOverrideDivergesFromDefault(entityType, stored.get(), fallback.get());
    }
    return Optional.of(VersionSnapshotPolicy.rule(info.getPolicy().getEntitySnapshotPolicy()));
  }

  /**
   * A plugin file meant to define the type's default was rejected at startup, so the default left
   * in place is not the one the operator configured; a stored policy still takes precedence.
   */
  private void failIfDefaultRejected(@Nonnull String entityType) {
    defaults
        .rejectedPolicyFile(entityType)
        .ifPresent(
            file -> {
              throw new VersionSnapshotException(
                  Code.INVALID_SNAPSHOT_POLICY,
                  String.format(
                      "The version snapshot policy file %s, which defines %s's default, was"
                          + " rejected at startup; fix it and restart, or store a policy %s",
                      file, entityType, policyUrn(entityType)));
            });
  }

  @Nonnull
  private Optional<VersionSnapshotPolicyInfo> stored(
      @Nonnull OperationContext opContext, @Nonnull String entityType) {
    final Urn urn = policyUrn(entityType);
    final EntityResponse response;
    try {
      response =
          entityClient
              .get()
              .batchGetV2(opContext, Set.of(urn), Set.of(VERSION_SNAPSHOT_POLICY_INFO_ASPECT_NAME))
              .get(urn);
    } catch (RemoteInvocationException | URISyntaxException e) {
      throw new IllegalStateException("Could not read the version snapshot policy " + urn, e);
    }
    final EnvelopedAspect aspect =
        response == null
            ? null
            : response.getAspects().get(VERSION_SNAPSHOT_POLICY_INFO_ASPECT_NAME);
    return aspect == null
        ? Optional.empty()
        : Optional.of(new VersionSnapshotPolicyInfo(aspect.getValue().data()));
  }

  /**
   * A stored policy freezes its type: later default changes don't reach it. Two changes matter: an
   * aspect the default excludes and the override still copies (excludes are a deny list), and a
   * relationship the default keeps and the override drops (includes are an allow list). Reported
   * once per type per pod, both in one message.
   */
  private void warnIfOverrideDivergesFromDefault(
      @Nonnull String entityType,
      @Nonnull VersionSnapshotPolicyInfo stored,
      @Nonnull VersionSnapshotPolicyInfo fallback) {
    if (!fallback.getPolicy().isEntitySnapshotPolicy() || warnedOverrides.contains(entityType)) {
      return;
    }
    final EntitySnapshotPolicy storedPolicy = stored.getPolicy().getEntitySnapshotPolicy();
    final EntitySnapshotPolicy defaultPolicy = fallback.getPolicy().getEntitySnapshotPolicy();
    final Set<String> copied = new TreeSet<>(defaultPolicy.getExcludedAspects());
    copied.removeAll(storedPolicy.getExcludedAspects());
    final Set<String> dropped = new TreeSet<>(defaultPolicy.getIncludedRelationships());
    dropped.removeAll(storedPolicy.getIncludedRelationships());
    final boolean diverges = !copied.isEmpty() || !dropped.isEmpty();
    if (diverges && warnedOverrides.add(entityType)) {
      log.warn(
          "The stored version snapshot policy {} replaces the default. It copies {}, which the"
              + " default excludes, and drops {}, which the default keeps in the graph. Update its"
              + " excludedAspects and includedRelationships, or delete the stored policy to use"
              + " the default.",
          policyUrn(entityType),
          copied,
          dropped);
    }
  }
}
