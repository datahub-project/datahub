package com.linkedin.datahub.upgrade.system;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/** Shared helper for upgrade steps that must leave version snapshot rows alone. */
public final class SnapshotRows {

  private SnapshotRows() {}

  /**
   * Rows of {@code rows} that do not belong to a version snapshot (or snapshot column copy): rows
   * carrying the marker in their stored system metadata are dropped, and so are rows whose URN the
   * shared key-row lookup reports as a snapshot (covers rows written without a marker).
   */
  @Nonnull
  public static List<EbeanAspectV2> withoutSnapshots(
      @Nonnull OperationContext opContext, @Nonnull List<EbeanAspectV2> rows) {
    if (rows.isEmpty()) {
      return rows;
    }
    final Set<Urn> snapshots =
        VersionSnapshotMarkers.snapshotsAmong(
            opContext,
            rows.stream()
                .map(r -> UrnUtils.getUrn(r.getKey().getUrn()))
                .collect(Collectors.toSet()));
    // A substring check on the quoted key avoids deserializing every row's system metadata. The
    // key only appears as a properties key written by the marker; false positives would only skip a
    // row, and the key-row lookup above covers rows without the marker.
    final String markerToken = "\"" + VersionSnapshotMarker.SYSTEM_METADATA_KEY + "\"";
    return rows.stream()
        .filter(r -> !snapshots.contains(UrnUtils.getUrn(r.getKey().getUrn())))
        .filter(r -> r.getSystemMetadata() == null || !r.getSystemMetadata().contains(markerToken))
        .collect(Collectors.toList());
  }
}
