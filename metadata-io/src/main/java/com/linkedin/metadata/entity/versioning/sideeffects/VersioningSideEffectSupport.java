package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import java.util.Collection;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** Shared helpers of the versioning side effects that make them aware of HEAD and snapshots. */
public final class VersioningSideEffectSupport {

  private VersioningSideEffectSupport() {}

  /**
   * The HEAD of a version set, decided from the set and never from a version label: a set
   * maintained by connectors may legitimately contain a version labelled "HEAD". The stored set
   * names its head; for the first snapshot the set does not exist yet, so HEAD is the item of the
   * same batch labelled HEAD that travels with a snapshot of the same set. Null when the set has no
   * head.
   */
  @Nullable
  public static Urn headOf(
      @Nullable VersionSetProperties stored,
      @Nonnull Collection<ChangeMCP> batch,
      @Nonnull Urn versionSetUrn) {
    if (stored != null && stored.hasHead()) {
      return stored.getHead();
    }
    if (stored != null) {
      return null;
    }
    boolean batchHasSnapshot = false;
    Urn labelledHead = null;
    for (ChangeMCP item : batch) {
      final VersionProperties vp = versionPropertiesOf(item, versionSetUrn);
      if (isSnapshot(vp)) {
        batchHasSnapshot = true;
      } else if (vp != null
          && vp.hasVersion()
          && VersionSnapshotMarker.HEAD_LABEL.equals(vp.getVersion().getVersionTag())) {
        labelledHead = item.getUrn();
      }
    }
    return batchHasSnapshot ? labelledHead : null;
  }

  @Nullable
  private static VersionProperties versionPropertiesOf(
      @Nonnull ChangeMCP item, @Nonnull Urn versionSetUrn) {
    if (!VERSION_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())) {
      return null;
    }
    final VersionProperties vp = item.getAspect(VersionProperties.class);
    return vp != null && versionSetUrn.equals(vp.getVersionSet()) ? vp : null;
  }

  /** The head recorded on the stored set of {@code versionSetUrn}, or null. */
  @Nullable
  public static Urn storedHeadOf(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull AspectRetriever aspectRetriever,
      @Nullable Urn versionSetUrn) {
    if (versionSetUrn == null) {
      return null;
    }
    final Aspect aspect =
        aspectRetriever.getLatestAspectObject(
            operationContext, versionSetUrn, VERSION_SET_PROPERTIES_ASPECT_NAME);
    if (aspect == null) {
      return null;
    }
    final VersionSetProperties stored = new VersionSetProperties(aspect.data());
    return stored.hasHead() ? stored.getHead() : null;
  }

  public static boolean isSnapshot(@Nullable VersionProperties vp) {
    return vp != null && Boolean.TRUE.equals(vp.isIsSnapshot());
  }

  /**
   * System metadata for a write the side effect makes on {@code target}. The trigger's marker and
   * hints must not leak onto other URNs (the marker's value is the trigger's own URN); a target
   * that is itself a snapshot gets its own marker so its row stays marked.
   */
  @Nonnull
  public static SystemMetadata systemMetadataFor(
      @Nonnull Urn target, @Nullable VersionProperties targetVp, @Nonnull ChangeMCP trigger) {
    final SystemMetadata triggerMetadata = trigger.getSystemMetadata();
    if (trigger.getUrn().equals(target)) {
      return triggerMetadata;
    }
    final SystemMetadata copy;
    try {
      copy = new SystemMetadata(triggerMetadata.data().copy());
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
    VersionSnapshotMarker.strip(copy);
    if (copy.hasProperties()) {
      final StringMap properties = new StringMap(copy.getProperties());
      properties.remove(VersionSnapshotMarker.NAMING_HINT_KEY);
      copy.setProperties(properties);
    }
    if (isSnapshot(targetVp)) {
      VersionSnapshotMarker.mark(copy, target);
    }
    return copy;
  }

  /** A copy of the stored set properties (keeps head, urnKeyField, lastServerLabel, custom). */
  @Nonnull
  public static VersionSetProperties copyOf(@Nonnull VersionSetProperties properties) {
    try {
      return new VersionSetProperties(properties.data().copy());
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The numeric value of a server-assigned label, or null when the label isn't an integer. */
  @Nullable
  public static Long serverLabel(@Nonnull VersionProperties vp) {
    try {
      return Long.parseLong(vp.getVersion().getVersionTag());
    } catch (NumberFormatException e) {
      return null;
    }
  }
}
