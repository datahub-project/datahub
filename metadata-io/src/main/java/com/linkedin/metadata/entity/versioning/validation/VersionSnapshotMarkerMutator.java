package com.linkedin.metadata.entity.versioning.validation;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.events.metadata.ChangeType;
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
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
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
 * Copies the snapshot marker, and the HEAD pointer, from a snapshot's stored KEY row onto every
 * write to that snapshot that does not carry its own marker. That covers aspects callers may still
 * write (such as {@code status}), system-update rewrites and server writers. Callers cannot set the
 * marker themselves: proposal validation, which runs before this hook, rejects it. Whether the
 * write is allowed at all is the write validator's decision. Registered only with {@code
 * featureFlags.entitySnapshotting} on.
 */
@Getter
@Setter
@Accessors(chain = true)
public class VersionSnapshotMarkerMutator extends MutationHook {
  @Nonnull private AspectPluginConfig config;

  /** Runs after every other mutation hook, so they all see the write as the caller sent it. */
  @Override
  public int getPriority() {
    return Integer.MIN_VALUE;
  }

  @Override
  protected Stream<Pair<ChangeMCP, Boolean>> writeMutation(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    final EntityRegistry registry = retrieverContext.getAspectRetriever().getEntityRegistry();
    final Set<Urn> candidates = new HashSet<>();
    for (ChangeMCP item : changeMCPS) {
      if (needsMarker(registry, item)) {
        candidates.add(item.getUrn());
      }
    }
    if (candidates.isEmpty()) {
      // Callers only act on mutated items, so the common case returns none.
      return Stream.empty();
    }

    final Map<Urn, SystemMetadata> keyRows =
        markedKeyRows(operationContext, retrieverContext, registry, candidates);
    return changeMCPS.stream()
        .map(
            item -> {
              final SystemMetadata keyRow = keyRows.get(item.getUrn());
              final boolean mutated = keyRow != null && needsMarker(registry, item);
              if (mutated) {
                VersionSnapshotMarker.copyFrom(keyRow, item.getSystemMetadata());
              }
              return Pair.of(item, mutated);
            });
  }

  /**
   * True when {@code item} writes (not deletes) a URN that may be a snapshot and does not carry its
   * own marker yet. Checks only the item; the stored key row decides. Most items fail the URN
   * pre-filter, a string check.
   */
  private static boolean needsMarker(@Nonnull EntityRegistry registry, @Nonnull ChangeMCP item) {
    return item.getChangeType() != ChangeType.DELETE
        && item.getSystemMetadata() != null
        && VersionSnapshotMarkers.mightBeSnapshot(registry, item.getUrn())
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
    // Primary storage: a lagging replica would miss the key row and leave the write unmarked.
    final OperationFingerprint primary =
        operationContext instanceof OperationContext opContext
            ? opContext.withReadPreference(ReadPreference.PRIMARY)
            : operationContext;
    final Map<Urn, SystemMetadata> keyRows = new HashMap<>();
    final Map<String, List<Urn>> urnsByType =
        urns.stream().collect(Collectors.groupingBy(Urn::getEntityType));
    for (Map.Entry<String, List<Urn>> entry : urnsByType.entrySet()) {
      final String keyAspect = registry.getEntitySpec(entry.getKey()).getKeyAspectName();
      final Map<Urn, Set<String>> request = new HashMap<>();
      entry.getValue().forEach(urn -> request.put(urn, Set.of(keyAspect)));
      final Map<Urn, Map<String, SystemAspect>> stored =
          retrieverContext.getAspectRetriever().getLatestSystemAspects(primary, request);
      for (Urn urn : entry.getValue()) {
        final SystemAspect key = stored.getOrDefault(urn, Map.of()).get(keyAspect);
        if (key != null && VersionSnapshotMarker.isSnapshotWrite(urn, key.getSystemMetadata())) {
          keyRows.put(urn, key.getSystemMetadata());
        }
      }
    }
    return keyRows;
  }

  /**
   * Plugin configuration for this hook: all entities, all write operations.
   *
   * @param enabled {@code featureFlags.entitySnapshotting}
   */
  public static AspectPluginConfig config(final boolean enabled) {
    return AspectPluginConfig.builder()
        .className(VersionSnapshotMarkerMutator.class.getName())
        .enabled(enabled)
        .supportedOperations(List.of("*"))
        .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
        .build();
  }
}
