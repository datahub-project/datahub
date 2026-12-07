package com.linkedin.metadata.entity.versioning.validation;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Copies the snapshot marker from a snapshot's stored KEY row onto rows that an allowed writer
 * writes to that snapshot. Allowed writers are named exempt writers (the snapshot service and the
 * versioning side effects) and system-update rewrites ({@link
 * VersionSnapshotWriters#isSystemUpdate}). The write validator handles writes from everyone else.
 */
@Getter
@Setter
@Accessors(chain = true)
public class VersionSnapshotMarkerMutator extends MutationHook {
  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<Pair<ChangeMCP, Boolean>> writeMutation(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    final boolean exempt = VersionSnapshotWriters.isExempt(operationContext);
    // Common case: an ordinary writer, or no item that could be an unmarked snapshot row.
    if (!exempt && !operationContext.isSystemAuth()) {
      return unchanged(changeMCPS);
    }
    final EntityRegistry registry = retrieverContext.getAspectRetriever().getEntityRegistry();
    final Set<Urn> candidates = new HashSet<>();
    for (ChangeMCP item : changeMCPS) {
      if (needsMarker(operationContext, exempt, registry, item)) {
        candidates.add(item.getUrn());
      }
    }
    if (candidates.isEmpty()) {
      return unchanged(changeMCPS);
    }

    final Map<Urn, SystemMetadata> keyRows =
        markedKeyRows(operationContext, retrieverContext, registry, candidates);
    return changeMCPS.stream()
        .map(
            item -> {
              final SystemMetadata keyRow = keyRows.get(item.getUrn());
              final boolean mutated =
                  keyRow != null && needsMarker(operationContext, exempt, registry, item);
              if (mutated) {
                VersionSnapshotMarker.copyFrom(keyRow, item.getSystemMetadata());
              }
              return Pair.of(item, mutated);
            });
  }

  /**
   * True when {@code item} is written by an allowed writer, to a URN that may be a snapshot, and
   * does not carry its own marker yet. Checks only the item; the key row decides.
   */
  private static boolean needsMarker(
      @Nonnull OperationFingerprint operationContext,
      final boolean exempt,
      @Nonnull EntityRegistry registry,
      @Nonnull ChangeMCP item) {
    return item.getSystemMetadata() != null
        && VersionSnapshotMarkers.mightBeSnapshot(registry, item.getUrn())
        && (exempt || VersionSnapshotWriters.isSystemUpdate(operationContext, item))
        && !VersionSnapshotMarker.isSnapshotWrite(item.getUrn(), item.getSystemMetadata());
  }

  /**
   * The stored key-row system metadata of each of {@code urns} that is a marked snapshot. Reads one
   * batch per entity type, because the retriever resolves the entity type from the first URN.
   */
  @Nonnull
  private static Map<Urn, SystemMetadata> markedKeyRows(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull EntityRegistry registry,
      @Nonnull Set<Urn> urns) {
    final Map<Urn, SystemMetadata> keyRows = new HashMap<>();
    final Map<String, List<Urn>> urnsByType =
        urns.stream().collect(Collectors.groupingBy(Urn::getEntityType));
    for (Map.Entry<String, List<Urn>> entry : urnsByType.entrySet()) {
      final String keyAspect = registry.getEntitySpec(entry.getKey()).getKeyAspectName();
      final Map<Urn, Set<String>> request = new HashMap<>();
      entry.getValue().forEach(urn -> request.put(urn, Set.of(keyAspect)));
      final Map<Urn, Map<String, SystemAspect>> stored =
          retrieverContext.getAspectRetriever().getLatestSystemAspects(operationContext, request);
      for (Urn urn : entry.getValue()) {
        final SystemAspect key = stored.getOrDefault(urn, Map.of()).get(keyAspect);
        if (key != null && VersionSnapshotMarker.hasMarker(key.getSystemMetadata())) {
          keyRows.put(urn, key.getSystemMetadata());
        }
      }
    }
    return keyRows;
  }

  @Nonnull
  private static Stream<Pair<ChangeMCP, Boolean>> unchanged(
      @Nonnull Collection<ChangeMCP> changeMCPS) {
    return changeMCPS.stream().map(item -> Pair.of(item, false));
  }

  /** Plugin configuration for this hook: all entities, all write operations. */
  public static AspectPluginConfig defaultConfig() {
    return AspectPluginConfig.builder()
        .className(VersionSnapshotMarkerMutator.class.getName())
        .enabled(true)
        .supportedOperations(List.of("*"))
        .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
        .build();
  }
}
