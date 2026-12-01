package com.linkedin.metadata.entity.versioning.snapshot;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** Builds an {@link OperationContext} in which the given datasets are stored as snapshots. */
public final class SnapshotMarkerTestContexts {
  private static final String DATASET_KEY_ASPECT = "datasetKey";

  private SnapshotMarkerTestContexts() {}

  public static OperationContext withSnapshotDatasets(Urn... snapshots) {
    VersionSnapshotMarkers.clearCache();
    final EntitySpec datasetSpec = mock(EntitySpec.class);
    when(datasetSpec.hasAspect("versionProperties")).thenReturn(true);
    when(datasetSpec.getKeyAspectName()).thenReturn(DATASET_KEY_ASPECT);
    final EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.findEntitySpec("dataset")).thenReturn(Optional.of(datasetSpec));
    when(registry.getEntitySpec("dataset")).thenReturn(datasetSpec);

    final Map<Urn, Map<String, SystemAspect>> stored = new HashMap<>();
    for (Urn snapshot : snapshots) {
      final SystemAspect key = mock(SystemAspect.class);
      when(key.getSystemMetadata())
          .thenReturn(VersionSnapshotMarker.mark(new SystemMetadata(), snapshot));
      stored.put(snapshot, Map.of(DATASET_KEY_ASPECT, key));
    }
    final AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getLatestSystemAspects(any(), any())).thenReturn(stored);

    final OperationContext ctx = mock(OperationContext.class);
    when(ctx.getEntityRegistry()).thenReturn(registry);
    when(ctx.withReadPreference(ReadPreference.PRIMARY)).thenReturn(ctx);
    when(ctx.getAspectRetriever()).thenReturn(aspectRetriever);
    return ctx;
  }
}
