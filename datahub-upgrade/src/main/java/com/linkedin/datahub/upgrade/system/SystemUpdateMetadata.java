package com.linkedin.datahub.upgrade.system;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;

import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.SystemMetadata;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The one place upgrade steps build system metadata for writes. Every result carries {@code
 * appSource=systemUpdate}, the signal that lets a model migration rewrite a version snapshot row
 * (the write validator admits it and GMS re-stamps the snapshot marker from the key row).
 *
 * <p>Upgrade steps must not call {@code new SystemMetadata()} or {@code
 * createDefaultSystemMetadata()} directly for writes.
 */
public final class SystemUpdateMetadata {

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
      return fresh();
    }
    try {
      return withAppSource(new SystemMetadata(stored.copy().data()));
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException("Failed to copy system metadata", e);
    }
  }

  /**
   * As {@link #fromStored(SystemMetadata)}, from a stored row (backup restore): the row's own
   * system metadata is passed through, never looked up, because the key row may not be restored
   * yet.
   */
  @Nonnull
  public static SystemMetadata fromStoredRow(@Nonnull EbeanAspectV2 row) {
    return fromStored(
        row.getSystemMetadata() == null || row.getSystemMetadata().isEmpty()
            ? null
            : SystemMetadataUtils.parseSystemMetadata(row.getSystemMetadata()));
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
