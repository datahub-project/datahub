package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.datahub.util.RecordUtils;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException.Code;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
import com.linkedin.metadata.key.VersionSetKey;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchServiceSearchRetriever;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Helpers shared by snapshot creates and reads: snapshot naming and the reads of HEAD, its set and
 * its latest snapshot. Every read is from primary storage, never a replica.
 */
public final class VersionSnapshotSupport {

  /**
   * Labels end up inside URN tuples, so they can't hold {@code , ( )} or spaces. {@code _} is not
   * allowed: the URN spells {@code .} as {@code _}, so {@code 1.2.0} and {@code 1_2_0} would
   * collide.
   */
  static final Pattern LABEL_PATTERN = Pattern.compile("^[A-Za-z0-9.+\\-]{1,64}$");

  /**
   * A stored version and its versionProperties.
   *
   * @param urn the version
   * @param properties its versionProperties
   */
  record Snapshot(@Nonnull Urn urn, @Nonnull VersionProperties properties) {}

  private final OperationContext systemOperationContext;

  /**
   * @param systemOperationContext system context; may be a lazy proxy, as the context is built
   *     after the versioning service
   */
  VersionSnapshotSupport(@Nonnull OperationContext systemOperationContext) {
    this.systemOperationContext = systemOperationContext;
  }

  /** The system context reading primary storage, so reads see the latest committed rows. */
  @Nonnull
  OperationContext primary() {
    return systemOperationContext.withReadPreference(ReadPreference.PRIMARY);
  }

  /** The system context as configured (used for search, which has no primary). */
  @Nonnull
  OperationContext system() {
    return systemOperationContext;
  }

  /**
   * Scrolls one entity type, in URN order, as the caller, so the caller's view restrictions apply.
   * Only the search service applies them; the retriever's own scroll runs as the system and would
   * return entities the caller can't view.
   *
   * @param callerContext the caller's context
   * @param entityType the type to scroll
   * @param filter which entities
   * @param scrollId where the previous page ended, or null for the first page
   * @param count page size
   * @return the page
   */
  @Nonnull
  ScrollResult scrollAsCaller(
      @Nonnull OperationContext callerContext,
      @Nonnull String entityType,
      @Nonnull Filter filter,
      @Nullable String scrollId,
      int count) {
    final SearchRetriever retriever =
        systemOperationContext.getRetrieverContext().getSearchRetriever();
    if (!(retriever instanceof SearchServiceSearchRetriever searchRetriever)) {
      throw new IllegalStateException(
          "Version snapshot searches need a search service to apply the caller's view restrictions");
    }
    return searchRetriever
        .getSearchService()
        .scrollAcrossEntities(
            callerContext
                .withSkipTemplateExecution(true)
                .withSearchFlags(f -> SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS),
            List.of(entityType),
            "*",
            filter,
            List.of(new SortCriterion().setField("urn").setOrder(SortOrder.ASCENDING)),
            scrollId,
            null,
            count);
  }

  /**
   * The spec of {@code urn}'s entity type; NOT_SNAPSHOTTABLE for a type the registry doesn't know.
   *
   * @param urn an entity URN
   */
  @Nonnull
  EntitySpec entitySpec(@Nonnull Urn urn) {
    return systemOperationContext
        .getEntityRegistry()
        .findEntitySpec(urn.getEntityType())
        .orElseThrow(
            () ->
                new VersionSnapshotException(
                    Code.NOT_SNAPSHOTTABLE, "Unknown entity type " + urn.getEntityType()));
  }

  /**
   * The spec of a registered entity type.
   *
   * @param entityName a type the registry has, e.g. {@code schemaField}
   */
  @Nonnull
  EntitySpec entitySpecByName(@Nonnull String entityName) {
    return systemOperationContext.getEntityRegistry().getEntitySpec(entityName);
  }

  /**
   * Reads the named aspects of one entity, with their system metadata.
   *
   * @param primary context reading primary storage
   * @param urn the entity
   * @param aspectNames aspects to read
   * @return the aspects found, by name
   */
  @Nonnull
  Map<String, SystemAspect> systemAspects(
      @Nonnull OperationContext primary, @Nonnull Urn urn, @Nonnull Set<String> aspectNames) {
    return primary
        .getAspectRetriever()
        .getLatestSystemAspects(primary, Map.of(urn, aspectNames))
        .getOrDefault(urn, Map.of());
  }

  /**
   * Reads one aspect of many entities in a single call.
   *
   * @param primary context reading primary storage
   * @param urns the entities; duplicates are read once
   * @param aspectName the aspect to read
   * @param wrap builds the aspect's record from its data
   * @return the aspect of each entity that has it
   */
  @Nonnull
  static <T> Map<Urn, T> readAspects(
      @Nonnull OperationContext primary,
      @Nonnull Collection<Urn> urns,
      @Nonnull String aspectName,
      @Nonnull Function<DataMap, T> wrap) {
    if (urns.isEmpty()) {
      return Map.of();
    }
    final Map<Urn, T> result = new HashMap<>();
    primary
        .getAspectRetriever()
        .getLatestAspectObjects(primary, new HashSet<>(urns), Set.of(aspectName))
        .forEach(
            (urn, aspects) -> {
              final Aspect aspect = aspects.get(aspectName);
              if (aspect != null) {
                result.put(urn, wrap.apply(aspect.data()));
              }
            });
    return result;
  }

  /**
   * True when the key row of an entity carries the snapshot marker, so the entity is a snapshot.
   *
   * @param key the entity's key aspect, or null when it doesn't exist
   */
  static boolean isSnapshotKey(@Nullable SystemAspect key) {
    return key != null && VersionSnapshotMarker.hasMarker(key.getSystemMetadata());
  }

  /**
   * @param primary context reading primary storage
   * @param urn a versioned entity
   * @return its versionProperties, or null when it has none
   */
  @Nullable
  VersionProperties versionProperties(@Nonnull OperationContext primary, @Nonnull Urn urn) {
    final Aspect aspect =
        primary
            .getAspectRetriever()
            .getLatestAspectObject(primary, urn, VERSION_PROPERTIES_ASPECT_NAME);
    return aspect == null ? null : new VersionProperties(aspect.data());
  }

  /**
   * @param primary context reading primary storage
   * @param versionSetUrn a version set
   * @return its versionSetProperties, or null when the set doesn't exist
   */
  @Nullable
  VersionSetProperties versionSetProperties(
      @Nonnull OperationContext primary, @Nonnull Urn versionSetUrn) {
    final Aspect aspect =
        primary
            .getAspectRetriever()
            .getLatestAspectObject(primary, versionSetUrn, VERSION_SET_PROPERTIES_ASPECT_NAME);
    return aspect == null ? null : new VersionSetProperties(aspect.data());
  }

  /**
   * @param set the stored properties of {@code versionSetUrn}, or null when it doesn't exist
   * @return the HEAD the set records
   * @throws VersionSnapshotException NOT_FOUND without a set, NOT_SNAPSHOT_SET without a HEAD
   */
  @Nonnull
  static Urn requireHead(
      @Nonnull final Urn versionSetUrn, @Nullable final VersionSetProperties set) {
    if (set == null) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.NOT_FOUND,
          versionSetUrn + " does not exist or has no version set properties");
    }
    if (!set.hasHead()) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.NOT_SNAPSHOT_SET,
          versionSetUrn
              + " has no HEAD, so it has no snapshots to delete with it. Delete it directly, like"
              + " any other entity.");
    }
    return set.getHead();
  }

  /**
   * The set's latest member other than HEAD, snapshot or not. Latest names HEAD itself while the
   * set has no snapshot, and the result is then null.
   *
   * @param primary context reading primary storage
   * @param headUrn HEAD of the set
   * @param set the set's properties, or null when the set doesn't exist yet
   */
  @Nullable
  Snapshot latestMember(
      @Nonnull OperationContext primary, @Nonnull Urn headUrn, @Nullable VersionSetProperties set) {
    if (set == null || !set.hasLatest() || set.getLatest().equals(headUrn)) {
      return null;
    }
    final VersionProperties vp = versionProperties(primary, set.getLatest());
    return vp == null ? null : new Snapshot(set.getLatest(), vp);
  }

  /**
   * The set's latest member when it is a snapshot. A regular (non-snapshot) latest in a mixed set
   * is not one, so the result is null, the same rule resolving "latest" applies.
   */
  @Nullable
  static Snapshot snapshotOnly(@Nullable Snapshot latestMember) {
    return latestMember != null && VersioningSideEffectSupport.isSnapshot(latestMember.properties())
        ? latestMember
        : null;
  }

  /**
   * Snapshot naming: append {@code ~<label>} to the key field the snapshot policy names (dataset
   * {@code name}, data product {@code id}). A {@code .} in the label is written {@code _}, because
   * code that splits dataset names on {@code .} would otherwise cut the label. DataHub never parses
   * the label back out.
   *
   * @param liveUrn HEAD
   * @param spec HEAD's entity spec
   * @param urnKeyField the key field that gets the label, as stored on the set
   * @param label the snapshot's label
   * @return the snapshot's URN
   */
  @Nonnull
  public static Urn snapshotUrnFor(
      @Nonnull Urn liveUrn,
      @Nonnull EntitySpec spec,
      @Nonnull String urnKeyField,
      @Nonnull String label) {
    final RecordTemplate key =
        EntityKeyUtils.convertUrnToEntityKey(liveUrn, spec.getKeyAspectSpec());
    final RecordDataSchema.Field field = key.schema().getField(urnKeyField);
    // The policy checks this too, but the engine sees only the rules interface; a key whose field
    // went missing or changed type must not mint a URN.
    if (field == null || !isPlainString(field)) {
      throw new VersionSnapshotException(
          Code.INVALID_SNAPSHOT_POLICY,
          String.format(
              "%s key has no plain string field %s to name a snapshot",
              liveUrn.getEntityType(), urnKeyField));
    }
    final DataMap data = copyOf(key.data());
    data.put(
        urnKeyField,
        data.getString(urnKeyField)
            + VersionSnapshotMarker.URN_SEPARATOR
            + label.replace('.', '_'));
    return EntityKeyUtils.convertEntityKeyToUrn(
        RecordUtils.toRecordTemplate(key.getClass(), data), liveUrn.getEntityType());
  }

  /**
   * The version set of HEAD's snapshots. Deterministic, so two first snapshots racing compute the
   * same set.
   *
   * @param liveUrn HEAD
   */
  @Nonnull
  public static Urn versionSetUrnFor(@Nonnull Urn liveUrn) {
    try {
      final byte[] digest =
          MessageDigest.getInstance("SHA-256")
              .digest(liveUrn.toString().getBytes(StandardCharsets.UTF_8));
      final String id = "snapshots-" + HexFormat.of().formatHex(digest).substring(0, 32);
      return EntityKeyUtils.convertEntityKeyToUrn(
          new VersionSetKey().setId(id).setEntityType(liveUrn.getEntityType()),
          VERSION_SET_ENTITY_NAME);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * @param data a record's data
   * @return a deep copy, so the original can't be changed through it
   */
  @Nonnull
  static DataMap copyOf(@Nonnull DataMap data) {
    try {
      return data.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * True for a string field that isn't a URN typeref; enums and URNs can't take a {@code ~label}.
   * Deliberately duplicates the policy's own check, so the engine depends only on the rules
   * interface.
   */
  private static boolean isPlainString(@Nonnull RecordDataSchema.Field field) {
    DataSchema type = field.getType();
    if (type instanceof TyperefDataSchema typeref) {
      if (typeref.getName().endsWith("Urn")) {
        return false;
      }
      type = typeref.getDereferencedDataSchema();
    }
    return type.getType() == DataSchema.Type.STRING;
  }
}
