package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import java.util.Collection;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** Shared helpers of the versioning side effects that make them aware of HEAD and snapshots. */
public final class VersioningSideEffectSupport {

  private VersioningSideEffectSupport() {}

  /**
   * HEAD's URN when HEAD's versionProperties for {@code versionSetUrn} travel in {@code batch}: the
   * first snapshot of an entity writes HEAD's label in the same batch that creates the set.
   *
   * @param batch the items of the transaction
   * @param versionSetUrn the set whose HEAD is wanted
   */
  @Nonnull
  public static Optional<Urn> headInBatch(
      @Nonnull Collection<ChangeMCP> batch, @Nonnull Urn versionSetUrn) {
    return batch.stream()
        .filter(item -> VERSION_PROPERTIES_ASPECT_NAME.equals(item.getAspectName()))
        .filter(
            item -> {
              final VersionProperties vp = item.getAspect(VersionProperties.class);
              return vp != null
                  && versionSetUrn.equals(vp.getVersionSet())
                  && VersionSnapshotMarker.isHead(vp);
            })
        .map(ChangeMCP::getUrn)
        .findFirst();
  }

  /**
   * True when {@code vp} belongs to a version snapshot.
   *
   * @param vp versionProperties of an entity, or null when it has none
   */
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
