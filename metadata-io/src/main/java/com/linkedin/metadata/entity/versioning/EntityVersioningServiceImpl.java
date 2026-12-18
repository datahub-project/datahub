package com.linkedin.metadata.entity.versioning;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.INITIAL_VERSION_SORT_ID;
import static com.linkedin.metadata.Constants.UI_SOURCE;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.utils.SystemMetadataUtils.createDefaultSystemMetadata;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.datahub.util.RecordUtils;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.CorpuserUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.SetMode;
import com.linkedin.data.template.StringMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.RollbackResult;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotLimits;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotManager;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.key.VersionSetKey;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class EntityVersioningServiceImpl implements EntityVersioningService {

  /** The writer name the unlink's own move of latest carries ({@link VersionSnapshotWriters}). */
  static final String UNLINK_WRITER_NAME = "versionUnlink";

  private final EntityService<?> entityService;
  private final VersionSnapshotManager versionSnapshotManager;
  private final boolean snapshottingEnabled;

  /**
   * @param systemOperationContext may be a lazy proxy: the context is built after this service
   * @param snapshotRules the per-type snapshot rules
   * @param limits size and load limits of snapshot creation
   * @param snapshottingEnabled the {@code entitySnapshotting} flag; when off, create, resolve,
   *     batch resolve and list fail with FEATURE_DISABLED. {@code isSnapshot} and {@code
   *     snapshotAsOfTimestamp} answer whatever the flag, since snapshots written while it was on
   *     still exist
   */
  public EntityVersioningServiceImpl(
      EntityService<?> entityService,
      OperationContext systemOperationContext,
      @Nonnull VersionSnapshotRules snapshotRules,
      @Nonnull VersionSnapshotLimits limits,
      boolean snapshottingEnabled) {
    this.entityService = entityService;
    this.snapshottingEnabled = snapshottingEnabled;
    this.versionSnapshotManager =
        new VersionSnapshotManager(entityService, systemOperationContext, snapshotRules, limits);
  }

  private void requireSnapshotting() {
    if (!snapshottingEnabled) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.FEATURE_DISABLED,
          "Version snapshots are disabled (featureFlags.entitySnapshotting)");
    }
  }

  @Override
  @Nonnull
  public VersionSnapshotResult createVersionSnapshot(
      @Nonnull OperationContext opContext,
      @Nonnull Urn liveUrn,
      @Nonnull VersionSnapshotRequest request) {
    requireSnapshotting();
    return versionSnapshotManager.createVersionSnapshot(opContext, liveUrn, request);
  }

  @Override
  @Nonnull
  public ResolvedVersion resolveVersion(
      @Nonnull OperationContext opContext, @Nonnull Urn liveUrn, @Nonnull String version) {
    requireSnapshotting();
    return versionSnapshotManager.resolveVersion(opContext, liveUrn, version);
  }

  @Override
  @Nonnull
  public CurrentVersionsPage listCurrentVersions(
      @Nonnull OperationContext opContext,
      @Nonnull String entityType,
      int count,
      @Nullable String scrollId) {
    requireSnapshotting();
    return versionSnapshotManager.listCurrentVersions(opContext, entityType, count, scrollId);
  }

  @Override
  @Nonnull
  public List<BatchResolveResult> batchResolveVersions(
      @Nonnull OperationContext opContext, @Nonnull List<BatchResolveItem> items) {
    requireSnapshotting();
    if (items.size() > MAX_BATCH_RESOLVE_ITEMS) {
      throw new IllegalArgumentException(
          "At most " + MAX_BATCH_RESOLVE_ITEMS + " items per batchResolveVersions call");
    }
    return versionSnapshotManager.resolveVersions(opContext, items);
  }

  @Override
  @Nonnull
  public Optional<Long> snapshotAsOfTimestamp(@Nonnull Urn snapshotUrn) {
    return versionSnapshotManager.asOfTimestamp(snapshotUrn);
  }

  @Override
  public boolean isSnapshot(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    return VersionSnapshotMarkers.isSnapshot(opContext, urn);
  }

  /**
   * Generates a new set of VersionProperties for the latest version and links it to the specified
   * version set. If the specified version set does not yet exist, will create it. Order of
   * operations here is important: 1. Create initial Version Set if necessary, do not generate
   * Version Set Properties 2. Create Version Properties for specified entity. If this aspect
   * already exists will fail. 3. Generate version properties with the properly set latest version
   * Will eventually want to add in the scheme here as a parameter
   *
   * @return ingestResult -> the results of the ingested linked version
   */
  @Override
  public List<IngestResult> linkLatestVersion(
      OperationContext opContext,
      Urn versionSet,
      Urn newLatestVersion,
      VersionPropertiesInput inputProperties) {
    AspectRetriever aspectRetriever = opContext.getAspectRetriever();
    Long versionPropertiesConstraint = -1L;
    VersionSetKey versionSetKey =
        (VersionSetKey)
            EntityKeyUtils.convertUrnToEntityKey(
                versionSet, opContext.getEntityRegistryContext().getKeyAspectSpec(versionSet));
    if (!versionSetKey.getEntityType().equals(newLatestVersion.getEntityType())) {
      throw new IllegalArgumentException(
          "Entity type must match Version Set's specified type: "
              + versionSetKey.getEntityType()
              + " invalid type: "
              + newLatestVersion.getEntityType());
    }
    // The set may be gone (deleted while versions still name it) or lack properties; the sortId
    // still has to sort above every version that names it.
    final SystemAspect versionSetPropertiesAspect =
        aspectRetriever.entityExists(opContext, ImmutableSet.of(versionSet)).get(versionSet)
            ? aspectRetriever.getLatestSystemAspect(
                opContext, versionSet, VERSION_SET_PROPERTIES_ASPECT_NAME)
            : null;
    final VersionSetProperties versionSetProperties =
        versionSetPropertiesAspect == null
            ? null
            : RecordUtils.toRecordTemplate(
                VersionSetProperties.class, versionSetPropertiesAspect.getRecordTemplate().data());
    if (versionSetProperties != null) {
      if (handling().toleratesUnknownEnum()
          && versionSetProperties.getVersioningScheme() == VersioningScheme.$UNKNOWN) {
        // Written by a newer version (e.g. read after a rollback); say so instead of the generic
        // message below.
        throw new IllegalArgumentException(
            String.format(
                "Version set %s uses a versioning scheme this version doesn't support",
                versionSet));
      }
      if (versionSetProperties.getVersioningScheme()
          != VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB) {
        throw new IllegalArgumentException(
            "Only versioning scheme supported is ALPHANUMERIC_GENERATED_BY_DATAHUB");
      }
    }

    SystemAspect currentVersionPropertiesAspect =
        aspectRetriever.getLatestSystemAspect(
            opContext, newLatestVersion, VERSION_PROPERTIES_ASPECT_NAME);
    if (currentVersionPropertiesAspect != null) {
      VersionProperties currentVersionProperties =
          RecordUtils.toRecordTemplate(
              VersionProperties.class, currentVersionPropertiesAspect.getRecordTemplate().data());
      if (currentVersionProperties.getVersionSet().equals(versionSet)) {
        return new ArrayList<>();
      } else {
        throw new IllegalStateException(
            String.format(
                "Version already exists for specified entity: %s for a different Version Set: %s",
                newLatestVersion, currentVersionProperties.getVersionSet()));
      }
    }

    // After the already-linked check, so a repeated link costs no search.
    final String sortId =
        nextSortId(opContext, versionSet, versionSetKey.getEntityType(), versionSetProperties);
    VersionTag versionTag = new VersionTag();
    versionTag.setVersionTag(inputProperties.getVersion());
    MetadataAttribution metadataAttribution = new MetadataAttribution();
    metadataAttribution.setActor(opContext.getActorContext().getActorUrn());
    metadataAttribution.setTime(System.currentTimeMillis());
    versionTag.setMetadataAttribution(metadataAttribution);
    VersionProperties versionProperties =
        new VersionProperties()
            .setVersionSet(versionSet)
            .setComment(inputProperties.getComment(), SetMode.IGNORE_NULL)
            .setVersion(versionTag)
            .setMetadataCreatedTimestamp(opContext.getAuditStamp())
            .setSortId(sortId)
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);
    if (inputProperties.getSourceCreationTimestamp() != null) {
      AuditStamp sourceCreatedAuditStamp =
          new AuditStamp().setTime(inputProperties.getSourceCreationTimestamp());
      Urn actor = null;
      if (inputProperties.getSourceCreator() != null) {
        actor = new CorpuserUrn(inputProperties.getSourceCreator());
      }
      sourceCreatedAuditStamp.setActor(UrnUtils.getActorOrDefault(actor));

      versionProperties.setSourceCreatedTimestamp(sourceCreatedAuditStamp);
    }
    MetadataChangeProposal versionPropertiesProposal = new MetadataChangeProposal();
    SystemMetadata systemMetadata = createDefaultSystemMetadata();
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, UI_SOURCE);
    systemMetadata.setProperties(properties);
    versionPropertiesProposal.setSystemMetadata(systemMetadata);
    versionPropertiesProposal.setEntityUrn(newLatestVersion);
    versionPropertiesProposal.setEntityType(newLatestVersion.getEntityType());
    versionPropertiesProposal.setAspectName(VERSION_PROPERTIES_ASPECT_NAME);
    versionPropertiesProposal.setAspect(GenericRecordUtils.serializeAspect(versionProperties));
    versionPropertiesProposal.setChangeType(ChangeType.UPSERT);
    StringMap headerMap = new StringMap();
    headerMap.put(HTTP_HEADER_IF_VERSION_MATCH, versionPropertiesConstraint.toString());
    versionPropertiesProposal.setChangeType(ChangeType.UPSERT);
    versionPropertiesProposal.setHeaders(headerMap);

    IngestResult result =
        entityService.ingestProposal(
            opContext, versionPropertiesProposal, opContext.getAuditStamp(), false);
    return result != null ? List.of(result) : List.of();
  }

  /**
   * The sortId of a version linked into {@code versionSet}: above every member of the set, hidden,
   * soft-deleted and orphaned ones included, so no older version can tie with or shadow it once it
   * becomes visible again. The members come from the index, confirmed in the primary store; the
   * stored latest also counts, for when the index lags. SortIds the index still shows for the set
   * count too, so a version deleted a moment ago isn't reused while the duplicate check (which
   * reads the index) still sees it. SortIds not in the generated 8-letter form are ignored, except
   * a latest that would still sort above the new version: the link is refused rather than leave the
   * new version below it, as before (increment threw on such a latest).
   *
   * <p>A version linked a moment ago that is hidden (a draft, or already soft-deleted) is neither
   * the latest nor maybe in the index yet, so a link right after it can take the same sortId. That
   * window (about one index refresh) is accepted, as it is for unlink.
   *
   * @param versionSetProperties the stored set, or null when it doesn't exist or has no properties
   * @throws IllegalArgumentException when the latest's sortId sorts at or above the new one (it is
   *     not generated, or the generated range is used up)
   */
  @Nonnull
  private static String nextSortId(
      @Nonnull OperationContext opContext,
      @Nonnull Urn versionSet,
      @Nonnull String entityType,
      @Nullable VersionSetProperties versionSetProperties) {
    final List<String> floors = new ArrayList<>();
    VersioningSideEffectSupport.highestSortId(
            opContext, versionSet, entityType, opContext.getRetrieverContext())
        .ifPresent(floors::add);
    String latestSortId = null;
    if (versionSetProperties != null && versionSetProperties.hasLatest()) {
      // Null when the latest was hard-deleted.
      final SystemAspect latest =
          opContext
              .getAspectRetriever()
              .getLatestSystemAspect(
                  opContext, versionSetProperties.getLatest(), VERSION_PROPERTIES_ASPECT_NAME);
      if (latest != null) {
        latestSortId =
            RecordUtils.toRecordTemplate(VersionProperties.class, latest.getRecordTemplate().data())
                .getSortId();
        if (AlphanumericSortIdGenerator.isGenerated(latestSortId)) {
          floors.add(latestSortId);
        }
      }
    }
    final String sortId =
        floors.stream()
            .max(Comparator.naturalOrder())
            .map(AlphanumericSortIdGenerator::increment)
            .orElse(INITIAL_VERSION_SORT_ID);
    if (latestSortId != null && latestSortId.compareTo(sortId) >= 0) {
      throw new IllegalArgumentException(
          String.format(
              "Can't link a new latest version into %s: its latest %s has sortId %s, which sorts"
                  + " at or above the next generated sortId %s",
              versionSet, versionSetProperties.getLatest(), latestSortId, sortId));
    }
    return sortId;
  }

  /**
   * Unlinks a version from a version set. Will attempt to set up the previous version as the new
   * latest. This fully removes the version properties and unversions the specified entity.
   *
   * @param opContext operational context containing various information about the current execution
   * @param linkedVersion the currently linked latest versioned entity urn
   * @return the deletion result
   */
  @Override
  public List<RollbackResult> unlinkVersion(
      OperationContext opContext, Urn versionSet, Urn linkedVersion) {
    List<RollbackResult> deletedAspects = new ArrayList<>();
    AspectRetriever aspectRetriever = opContext.getAspectRetriever();
    SystemAspect linkedVersionPropertiesAspect =
        aspectRetriever.getLatestSystemAspect(
            opContext, linkedVersion, VERSION_PROPERTIES_ASPECT_NAME);
    // Not currently versioned, do nothing
    if (linkedVersionPropertiesAspect == null) {
      return deletedAspects;
    }
    VersionProperties linkedVersionProperties =
        RecordUtils.toRecordTemplate(
            VersionProperties.class, linkedVersionPropertiesAspect.getRecordTemplate().data());
    Urn versionSetUrn = linkedVersionProperties.getVersionSet();
    if (!versionSet.equals(versionSetUrn)) {
      throw new IllegalArgumentException(
          String.format(
              "Version is not linked to specified version set: %s but is linked to: %s",
              versionSet, versionSetUrn));
    }
    // Get Version Set details
    VersionSetKey versionSetKey =
        (VersionSetKey)
            EntityKeyUtils.convertUrnToEntityKey(
                versionSetUrn,
                opContext.getEntityRegistryContext().getKeyAspectSpec(versionSetUrn));

    SystemAspect versionSetPropertiesAspect =
        aspectRetriever.getLatestSystemAspect(
            opContext, versionSetUrn, VERSION_SET_PROPERTIES_ASPECT_NAME);
    VersionSetProperties versionSetProperties =
        versionSetPropertiesAspect == null
            ? null
            : RecordUtils.toRecordTemplate(
                VersionSetProperties.class, versionSetPropertiesAspect.getRecordTemplate().data());
    // HEAD and snapshots leave a set only when the whole set is deleted. HEAD is decided from the
    // set, not from the label. Checked before anything is deleted, so the caller gets a clear error
    // and the set stays intact.
    final boolean isSnapshot = VersioningSideEffectSupport.isSnapshot(linkedVersionProperties);
    final boolean isHead =
        versionSetProperties != null
            && versionSetProperties.hasHead()
            && linkedVersion.equals(versionSetProperties.getHead());
    if (isSnapshot || isHead) {
      throw new IllegalArgumentException(
          linkedVersion + " is HEAD or a snapshot of a snapshot version set and can't be unlinked");
    }
    // A version pointing at a set without properties is still unlinked, so the caller can retry
    // or delete the entity.
    if (versionSetPropertiesAspect == null) {
      deleteVersionProperties(opContext, linkedVersion, deletedAspects);
      throw new IllegalStateException(
          String.format(
              "Version Set Properties must exist if entity version exists: %s", versionSetUrn));
    }
    if (!linkedVersion.equals(versionSetProperties.getLatest())) {
      deleteVersionProperties(opContext, linkedVersion, deletedAspects);
      return deletedAspects;
    }

    // Unlinking the latest: move the pointer first, by the latest rule, then delete the version's
    // properties. The repair that runs after the delete then finds a valid pointer and writes
    // nothing, so only this request writes the set.
    final Optional<Urn> nextLatest =
        VersioningSideEffectSupport.decideLatest(
                opContext,
                versionSetUrn,
                versionSetProperties,
                versionSetKey.getEntityType(),
                Map.of(),
                Set.of(linkedVersion),
                false,
                Map.of(),
                opContext.getRetrieverContext(),
                new HashMap<>())
            .map(VersioningSideEffectSupport.LatestDecision::target)
            .filter(target -> !target.equals(linkedVersion));
    if (nextLatest.isEmpty()) {
      deleteVersionProperties(opContext, linkedVersion, deletedAspects);
      // No versions left, remove the version set
      log.info("No more versions in version set: {}, deleting.", versionSetUrn);
      entityService
          .deleteAspect(
              opContext,
              versionSetUrn.toString(),
              VERSION_SET_KEY_ASPECT_NAME,
              Collections.emptyMap(),
              true,
              true)
          .ifPresent(deletedAspects::add);
      return deletedAspects;
    }

    // Copy the stored set so custom properties and the server-managed snapshot fields survive;
    // only latest changes. The If-Version-Match header guards against a concurrent write.
    final long versionConstraint =
        versionSetPropertiesAspect
            .getSystemMetadataVersion()
            .orElse(versionSetPropertiesAspect.getVersion());
    log.info("Setting new latest version: {}", nextLatest.get());
    VersionSetProperties newVersionSetProperties =
        VersioningSideEffectSupport.copyOf(versionSetProperties).setLatest(nextLatest.get());
    MetadataChangeProposal versionSetPropertiesProposal = new MetadataChangeProposal();
    versionSetPropertiesProposal.setEntityUrn(versionSetUrn);
    versionSetPropertiesProposal.setEntityType(VERSION_SET_ENTITY_NAME);
    versionSetPropertiesProposal.setAspectName(VERSION_SET_PROPERTIES_ASPECT_NAME);
    versionSetPropertiesProposal.setAspect(
        GenericRecordUtils.serializeAspect(newVersionSetProperties));
    versionSetPropertiesProposal.setChangeType(ChangeType.UPSERT);
    StringMap headerMap = new StringMap();
    headerMap.put(HTTP_HEADER_IF_VERSION_MATCH, Long.toString(versionConstraint));
    versionSetPropertiesProposal.setHeaders(headerMap);
    SystemMetadata systemMetadata = createDefaultSystemMetadata();
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, UI_SOURCE);
    systemMetadata.setProperties(properties);
    versionSetPropertiesProposal.setSystemMetadata(systemMetadata);
    // The unlink decides the new latest itself, as a named server writer. It moves latest off a
    // version that is still visible until the delete below, which the latest guard
    // (VersionSetPropertiesValidator) refuses to callers.
    final OperationContext unlinkContext =
        VersionSnapshotWriters.markExempt(opContext, UNLINK_WRITER_NAME);
    entityService.ingestProposal(
        unlinkContext,
        AspectsBatchImpl.builder()
            .mcps(
                ImmutableList.of(versionSetPropertiesProposal),
                opContext.getAuditStamp(),
                opContext.getRetrieverContext())
            .build(unlinkContext),
        false);
    deleteVersionProperties(opContext, linkedVersion, deletedAspects);
    return deletedAspects;
  }

  private void deleteVersionProperties(
      @Nonnull OperationContext opContext,
      @Nonnull Urn linkedVersion,
      @Nonnull List<RollbackResult> deletedAspects) {
    entityService
        .deleteAspect(
            opContext,
            linkedVersion.toString(),
            VERSION_PROPERTIES_ASPECT_NAME,
            Collections.emptyMap(),
            true,
            true)
        .ifPresent(deletedAspects::add);
  }
}
