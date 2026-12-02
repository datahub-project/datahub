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
 * Carries the snapshot marker onto rows written to a version snapshot URN by an allowed writer.
 *
 * <p>The marker is taken from the stored KEY row of the snapshot, never from the previous row of
 * the same aspect (a new aspect has no previous row). Allowed writers: system-update rewrites
 * ({@link VersionSnapshotWriters#isSystemUpdateWriteToSnapshot}) and named exempt writers such as
 * the snapshot service and the versioning side effects. Writes from anyone else are left untouched
 * so the write validator can reject them.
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
    final EntityRegistry registry = retrieverContext.getAspectRetriever().getEntityRegistry();
    // Cheap pre-filter on the URN string; most batches contain no candidate at all.
    final Set<Urn> candidates =
        changeMCPS.stream()
            .filter(item -> VersionSnapshotMarkers.mightBeSnapshot(registry, item.getUrn()))
            .filter(
                item ->
                    !VersionSnapshotMarker.isSnapshotWrite(item.getUrn(), item.getSystemMetadata()))
            .map(ChangeMCP::getUrn)
            .collect(Collectors.toSet());
    if (candidates.isEmpty()) {
      return changeMCPS.stream().map(item -> Pair.of(item, false));
    }

    final Map<Urn, SystemMetadata> keyRows = new HashMap<>();
    // One batch per entity type: the retriever resolves the entity type from the first urn.
    candidates.stream()
        .collect(Collectors.groupingBy(Urn::getEntityType))
        .forEach(
            (type, urns) -> {
              final String keyAspect = registry.getEntitySpec(type).getKeyAspectName();
              final Map<Urn, Set<String>> request = new HashMap<>();
              urns.forEach(urn -> request.put(urn, Set.of(keyAspect)));
              final Map<Urn, Map<String, SystemAspect>> stored =
                  retrieverContext
                      .getAspectRetriever()
                      .getLatestSystemAspects(operationContext, request);
              for (Urn urn : urns) {
                final SystemAspect key = stored.getOrDefault(urn, Map.of()).get(keyAspect);
                if (key != null && VersionSnapshotMarker.hasMarker(key.getSystemMetadata())) {
                  keyRows.put(urn, key.getSystemMetadata());
                }
              }
            });

    final boolean exempt = VersionSnapshotWriters.isExempt(operationContext);
    return changeMCPS.stream()
        .map(
            item -> {
              final SystemMetadata keyRow = keyRows.get(item.getUrn());
              if (keyRow == null || item.getSystemMetadata() == null) {
                return Pair.of(item, false);
              }
              if (!exempt
                  && !VersionSnapshotWriters.isSystemUpdateWriteToSnapshot(
                      operationContext, item, keyRow)) {
                return Pair.of(item, false);
              }
              VersionSnapshotMarker.copyFrom(keyRow, item.getSystemMetadata());
              return Pair.of(item, true);
            });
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
