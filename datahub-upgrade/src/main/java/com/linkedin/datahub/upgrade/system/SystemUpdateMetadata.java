package com.linkedin.datahub.upgrade.system;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SNAPSHOT_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.SystemMetadata;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Builds the system metadata upgrade steps attach to their writes. Every result carries {@code
 * appSource=systemUpdate}, which validators use to recognise a system-update rewrite (for example
 * of a version snapshot row, or of server-managed versioning fields).
 */
public final class SystemUpdateMetadata {

  /** The stored properties a restored snapshot row keeps: its marker and naming details. */
  private static final List<String> SNAPSHOT_MARKER_KEYS =
      List.of(
          VersionSnapshotMarker.SYSTEM_METADATA_KEY,
          VersionSnapshotMarker.HEAD_KEY,
          VersionSnapshotMarker.NAMING_HINT_KEY);

  private static final Set<String> SERVER_MANAGED_VERSIONING_ASPECTS =
      Set.of(
          VERSION_PROPERTIES_ASPECT_NAME,
          VERSION_SET_PROPERTIES_ASPECT_NAME,
          SNAPSHOT_PROPERTIES_ASPECT_NAME);

  private SystemUpdateMetadata() {}

  /** Fresh system metadata (defaults: lastObserved, runId) for a write with no stored row. */
  @Nonnull
  public static SystemMetadata fresh() {
    return withAppSource(SystemMetadataUtils.createDefaultSystemMetadata());
  }

  /**
   * A copy of the stored row's system metadata (marker and all other properties kept) for a rewrite
   * of that row; defaults when the row has none.
   */
  @Nonnull
  public static SystemMetadata fromStored(@Nullable SystemMetadata stored) {
    if (stored == null) {
      return withAppSource(new SystemMetadata());
    }
    try {
      return withAppSource(new SystemMetadata(stored.copy().data()));
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException("Failed to copy system metadata", e);
    }
  }

  /**
   * System metadata for restoring a backup row; null (exactly as before snapshots existed) for most
   * rows.
   *
   * <ul>
   *   <li>A version snapshot row (its stored marker names its own URN) keeps only its marker keys,
   *       so the marker survives. It is never looked up, because the key row may not be restored
   *       yet. Nothing else is carried over: a stale {@code isNoOp=true}, which system-update
   *       rewrites leave on unchanged rows, would suppress the restored row's change event, so it
   *       would never reach search or the graph. The ingest builder fills in the defaults, as it
   *       does for null.
   *   <li>A server-managed versioning aspect (HEAD's label, a set's head and latest, snapshot
   *       properties) gets fresh metadata, because only system-update writes may set those fields.
   * </ul>
   *
   * @param urn the restored row's URN
   * @param aspectName the restored row's aspect
   * @param stored the row's stored system metadata, already parsed; null when it has none
   */
  @Nullable
  public static SystemMetadata forRestoredRow(
      @Nonnull Urn urn, @Nonnull String aspectName, @Nullable SystemMetadata stored) {
    final boolean isSnapshotRow = VersionSnapshotMarker.isSnapshotWrite(urn, stored);
    if (isSnapshotRow) {
      return snapshotMarkerOnly(stored);
    }
    final boolean isServerManagedVersioningAspect =
        SERVER_MANAGED_VERSIONING_ASPECTS.contains(aspectName);
    return isServerManagedVersioningAspect ? fresh() : null;
  }

  @Nonnull
  private static SystemMetadata snapshotMarkerOnly(@Nonnull SystemMetadata stored) {
    final StringMap markerProperties = new StringMap();
    for (String key : SNAPSHOT_MARKER_KEYS) {
      final String value = stored.getProperties().get(key);
      if (value != null) {
        markerProperties.put(key, value);
      }
    }
    return withAppSource(new SystemMetadata().setProperties(markerProperties));
  }

  @Nonnull
  private static SystemMetadata withAppSource(@Nonnull SystemMetadata systemMetadata) {
    final StringMap properties =
        systemMetadata.getProperties() != null
            ? new StringMap(systemMetadata.getProperties().data())
            : new StringMap();
    properties.put(APP_SOURCE, SYSTEM_UPDATE_SOURCE);
    systemMetadata.setProperties(properties);
    return systemMetadata;
  }
}
