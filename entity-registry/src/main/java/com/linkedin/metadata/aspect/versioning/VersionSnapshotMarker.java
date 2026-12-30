package com.linkedin.metadata.aspect.versioning;

import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import java.net.URISyntaxException;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Server-set marker that identifies a write as part of a version snapshot.
 *
 * <p>The marker is a system metadata property whose value is the snapshot's own URN. Matching on
 * the URN, not just on the key being present, matters: versioning side effects copy the triggering
 * item's system metadata onto the items they generate (e.g. the {@code isLatest} patch on the live
 * entity), and those items must not be treated as snapshot writes.
 */
public final class VersionSnapshotMarker {

  private static final Logger log = LoggerFactory.getLogger(VersionSnapshotMarker.class);

  public static final String SYSTEM_METADATA_KEY = "versionSnapshot";

  /**
   * Separator between the live key field and the label in a snapshot URN made by the default naming
   * policy ({@code sales.orders~2}). Snapshot URN lookups use it as a cheap pre-filter only; the
   * marker on the key row decides.
   */
  public static final String URN_SEPARATOR = "~";

  /**
   * System metadata property on the KEY row of a snapshot (and of a column copy) holding the URN of
   * its HEAD (for a column copy, HEAD's column URN). Written once, by the snapshot create batch.
   * The create call also puts it on the snapshot's versionProperties item, where the side effect
   * that creates a new version set reads HEAD: side effects may see one item at a time, so HEAD's
   * own item in the batch is not visible to it. Side effects never copy it to other rows.
   */
  public static final String HEAD_KEY = "versionSnapshotHead";

  /**
   * Label carried by the live entity (HEAD) of a snapshot-style version set. Only the snapshot
   * create call writes it; in a set with a HEAD the versionProperties validator rejects it from
   * every other writer.
   */
  public static final String HEAD_LABEL = "HEAD";

  /** Lookup label for the newest snapshot; reserved like {@link #HEAD_LABEL}. */
  public static final String LATEST_LABEL = "latest";

  /**
   * System metadata property the snapshot create call puts on the snapshot's versionProperties
   * item: the key field naming snapshots. The side effect that creates the version set stores it on
   * the set and never copies it to other rows. It stays on the trigger's own item because side
   * effects run again on the same item when a transaction retries.
   */
  public static final String NAMING_HINT_KEY = "versionSnapshotNaming";

  /**
   * System metadata property the snapshot create call puts on the snapshot's versionProperties item
   * when the request names an expected latest: the set's latest as the create read it (HEAD when
   * the set has none yet). The versionProperties side effect re-checks it against the set in the
   * write transaction. Never copied to other rows.
   */
  public static final String EXPECTED_LATEST_KEY = "versionSnapshotExpectedLatest";

  /**
   * Every system metadata property a snapshot row carries: marker, HEAD pointer and naming hint.
   */
  public static final List<String> MARKER_KEYS =
      List.of(SYSTEM_METADATA_KEY, HEAD_KEY, NAMING_HINT_KEY);

  private VersionSnapshotMarker() {}

  /**
   * True when {@code urn} is the live entity (HEAD) of a snapshot-style set: the set records it as
   * its {@code head}. The label is not enough: labels are free text in sets without snapshots, so a
   * version there may already be labelled {@link #HEAD_LABEL}.
   *
   * @param urn the entity to check
   * @param set the stored properties of the entity's version set, or null when it has none
   */
  public static boolean isHead(@Nonnull Urn urn, @Nullable VersionSetProperties set) {
    return set != null && set.hasHead() && set.getHead().equals(urn);
  }

  /**
   * True when {@code properties} carry the label {@link #HEAD_LABEL}. Only a pre-check: every HEAD
   * has this label, but {@link #isHead} decides. Callers that don't hold the set use it to skip
   * reading the set for ordinary versions.
   *
   * @param properties versionProperties of the entity, or null when it has none
   */
  public static boolean hasHeadLabel(@Nullable VersionProperties properties) {
    return properties != null
        && properties.hasVersion()
        && HEAD_LABEL.equals(properties.getVersion().getVersionTag());
  }

  /**
   * True when {@code label} is reserved for the server: {@link #HEAD_LABEL} or {@link
   * #LATEST_LABEL}, in any case.
   *
   * @param label a version label proposed by a caller
   */
  public static boolean isReservedLabel(@Nullable String label) {
    return HEAD_LABEL.equalsIgnoreCase(label) || LATEST_LABEL.equalsIgnoreCase(label);
  }

  /** True when this write was made by createVersionSnapshot for {@code urn} itself. */
  public static boolean isSnapshotWrite(@Nonnull Urn urn, @Nullable SystemMetadata systemMetadata) {
    if (systemMetadata == null || !systemMetadata.hasProperties()) {
      return false;
    }
    return urn.toString().equals(systemMetadata.getProperties().get(SYSTEM_METADATA_KEY));
  }

  /** True when {@code item} is a write to a snapshot row: its marker names its own URN. */
  public static boolean isSnapshotRow(@Nonnull BatchItem item) {
    return isSnapshotWrite(item.getUrn(), item.getSystemMetadata());
  }

  /** True when the system metadata carries a snapshot marker for any URN. */
  public static boolean hasMarker(@Nullable SystemMetadata systemMetadata) {
    return systemMetadata != null
        && systemMetadata.hasProperties()
        && systemMetadata.getProperties().containsKey(SYSTEM_METADATA_KEY);
  }

  /**
   * Sets the marker for {@code snapshotUrn} on {@code systemMetadata}: mutates it and returns the
   * same instance.
   */
  @Nonnull
  public static SystemMetadata mark(
      @Nonnull SystemMetadata systemMetadata, @Nonnull Urn snapshotUrn) {
    StringMap properties =
        systemMetadata.hasProperties()
            ? new StringMap(systemMetadata.getProperties())
            : new StringMap();
    properties.put(SYSTEM_METADATA_KEY, snapshotUrn.toString());
    systemMetadata.setProperties(properties);
    return systemMetadata;
  }

  /**
   * True when an MCL / write event on {@code urn} concerns a snapshot row: the marker names {@code
   * urn} on the new system metadata or on the previous one (a delete event carries the marker only
   * on the previous side). Every snapshot row, column copies included, is marked with its own URN,
   * so a marker copied onto another entity's item does not count. Either metadata may be null.
   */
  public static boolean isSnapshotEvent(
      @Nonnull Urn urn,
      @Nullable SystemMetadata systemMetadata,
      @Nullable SystemMetadata previousSystemMetadata) {
    return isSnapshotWrite(urn, systemMetadata) || isSnapshotWrite(urn, previousSystemMetadata);
  }

  /**
   * True when {@code urn}, any entity, is a version snapshot or a snapshot's column copy: its
   * stored KEY row carries the marker. For plugins that decide about another entity than the
   * event's own (e.g. an edge's destination). Costs one key-aspect read per call when {@code urn}
   * passes {@link #mightBeSnapshot}, and nothing otherwise; nothing is cached. MCP/MCL hooks
   * deciding about the event's own row should use {@link #isSnapshotRow} or {@link
   * #isSnapshotEvent} instead, which read no storage.
   *
   * @param ctx operation context passed to the retriever
   * @param retriever reads the key row
   * @param urn any URN
   */
  public static boolean isSnapshot(
      @Nonnull OperationFingerprint ctx, @Nonnull AspectRetriever retriever, @Nonnull Urn urn) {
    final EntityRegistry registry = retriever.getEntityRegistry();
    if (!mightBeSnapshot(registry, urn)) {
      return false;
    }
    final String keyAspect =
        registry.findEntitySpec(urn.getEntityType()).map(EntitySpec::getKeyAspectName).orElse(null);
    if (keyAspect == null) {
      return false;
    }
    final SystemAspect key = retriever.getLatestSystemAspect(ctx, urn, keyAspect);
    return key != null && hasMarker(key.getSystemMetadata());
  }

  /**
   * Pre-filter only: false means certainly not a snapshot, true means "read the key row". The URN
   * must contain {@link #URN_SEPARATOR} and be of a snapshottable type (its spec has {@code
   * versionProperties}, or it is a {@code schemaField} whose parent contains the separator).
   *
   * @param registry the entity registry
   * @param urn any URN
   */
  public static boolean mightBeSnapshot(@Nonnull EntityRegistry registry, @Nonnull Urn urn) {
    if (!urn.toString().contains(URN_SEPARATOR)) {
      return false;
    }
    if (SCHEMA_FIELD_ENTITY_NAME.equals(urn.getEntityType())) {
      return urn.getEntityKey().size() > 0 && urn.getEntityKey().get(0).contains(URN_SEPARATOR);
    }
    return registry
        .findEntitySpec(urn.getEntityType())
        .map(spec -> spec.hasAspect(VERSION_PROPERTIES_ASPECT_NAME))
        .orElse(false);
  }

  /** The HEAD URN recorded on a key row's system metadata, or null when absent / unparseable. */
  @Nullable
  public static Urn headOf(@Nullable SystemMetadata systemMetadata) {
    if (systemMetadata == null || !systemMetadata.hasProperties()) {
      return null;
    }
    String head = systemMetadata.getProperties().get(HEAD_KEY);
    if (head == null) {
      return null;
    }
    try {
      return Urn.createFromString(head);
    } catch (URISyntaxException e) {
      log.warn("Unparseable {} value on a snapshot key row: {}", HEAD_KEY, head);
      return null;
    }
  }

  /**
   * Copies the marker (and the HEAD pointer, when present) from a snapshot's key-row system
   * metadata onto {@code target}, mutating and returning that same instance. No-op when {@code
   * keyRow} carries no marker. Used to carry the marker onto rows written later (e.g. system-update
   * rewrites) from the KEY row, never from the same aspect's previous row.
   */
  @Nonnull
  public static SystemMetadata copyFrom(
      @Nullable SystemMetadata keyRow, @Nonnull SystemMetadata target) {
    if (!hasMarker(keyRow)) {
      return target;
    }
    StringMap properties =
        target.hasProperties() ? new StringMap(target.getProperties()) : new StringMap();
    properties.put(SYSTEM_METADATA_KEY, keyRow.getProperties().get(SYSTEM_METADATA_KEY));
    String head = keyRow.getProperties().get(HEAD_KEY);
    if (head != null) {
      properties.put(HEAD_KEY, head);
    }
    target.setProperties(properties);
    return target;
  }

  /**
   * Removes the marker and the HEAD pointer from {@code systemMetadata}: mutates it and returns the
   * same instance. Used on writes from non-system sources (e.g. the MCP topic), which must never
   * carry markers.
   */
  @Nullable
  public static SystemMetadata strip(@Nullable SystemMetadata systemMetadata) {
    if (systemMetadata == null
        || !systemMetadata.hasProperties()
        || (!systemMetadata.getProperties().containsKey(SYSTEM_METADATA_KEY)
            && !systemMetadata.getProperties().containsKey(HEAD_KEY))) {
      return systemMetadata;
    }
    StringMap properties = new StringMap(systemMetadata.getProperties());
    properties.remove(SYSTEM_METADATA_KEY);
    properties.remove(HEAD_KEY);
    systemMetadata.setProperties(properties);
    return systemMetadata;
  }
}
