package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Side effect that updates the isLatest property for the referenced versioned entity's Version
 * Properties aspect.
 */
@Slf4j
@Getter
@Setter
@Accessors(chain = true)
public class VersionPropertiesSideEffect extends MCPSideEffect {

  private static final String LIFECYCLE_STAGE_TYPE_INFO_ASPECT = "lifecycleStageTypeInfo";

  @Nonnull private AspectPluginConfig config;

  @Override
  protected boolean appliesToVersionSnapshots() {
    return true;
  }

  @Override
  protected Stream<ChangeMCP> applyMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    return changeMCPS.stream()
        .flatMap(item -> processMCP(operationContext, item, retrieverContext));
  }

  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.of();
  }

  private static Stream<ChangeMCP> processMCP(
      OperationFingerprint operationFingerprint,
      ChangeMCP changeMCP,
      @Nonnull RetrieverContext retrieverContext) {
    Urn entityUrn = changeMCP.getUrn();

    if (!VERSION_PROPERTIES_ASPECT_NAME.equals(changeMCP.getAspectName())) {
      return Stream.empty();
    }

    VersionProperties versionProperties = changeMCP.getAspect(VersionProperties.class);
    if (versionProperties == null) {
      log.error("Unable to process version properties for urn: {}", changeMCP.getUrn());
      return Stream.empty();
    }

    // One read of the stored set feeds the HEAD check, its properties and the precondition version.
    final Urn versionSetUrn = versionProperties.getVersionSet();
    final SystemAspect storedSetAspect =
        retrieverContext
            .getAspectRetriever()
            .getLatestSystemAspect(
                operationFingerprint, versionSetUrn, VERSION_SET_PROPERTIES_ASPECT_NAME);
    final VersionSetProperties versionSetProperties =
        storedSetAspect == null
            ? null
            : RecordUtils.toRecordTemplate(
                VersionSetProperties.class, storedSetAspect.getRecordTemplate().data());

    // HEAD (the live entity of a snapshot-style set) is never latest and its isLatest stays unset.
    if (isHeadWrite(operationFingerprint, entityUrn, versionProperties, versionSetProperties)) {
      return Stream.empty();
    }

    if (isNewSnapshotFromCreate(operationFingerprint, changeMCP, versionProperties)) {
      checkExpectedLatest(changeMCP, versionSetProperties);
    }

    if (versionSetProperties == null) {
      return createVersionSet(versionProperties, changeMCP, retrieverContext);
    }

    // Version set exists -- only update if there is a new latest
    Urn prevLatest = versionSetProperties.getLatest();
    if (prevLatest.equals(entityUrn)) {
      return Stream.empty();
    }

    VersionProperties prevLatestVersionProperties = null;
    final Aspect prevLatestVersionPropertiesAspect =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObject(
                operationFingerprint, prevLatest, VERSION_PROPERTIES_ASPECT_NAME);
    if (prevLatestVersionPropertiesAspect != null) {
      final VersionProperties prevLatestProperties =
          RecordUtils.toRecordTemplate(
              VersionProperties.class, prevLatestVersionPropertiesAspect.data());
      // In a snapshot-style set "latest" may name HEAD (no snapshot yet); HEAD is never demoted,
      // so any snapshot supersedes it.
      if (!VersionSnapshotMarker.isHead(prevLatest, versionSetProperties)) {
        if (!supersedes(versionProperties, prevLatestProperties)) {
          // The create checked its sortId was above latest before copying HEAD; a create that
          // committed since then with a sortId at or above this one makes the check stale.
          if (isNewSnapshotFromCreate(operationFingerprint, changeMCP, versionProperties)) {
            throw staleLatest(
                changeMCP,
                String.format(
                    "%s no longer sorts above latest %s (sortId %s), created concurrently",
                    entityUrn, prevLatest, prevLatestProperties.getSortId()));
          }
          // A snapshot linked below latest gets an explicit isLatest=false.
          if (VersioningSideEffectSupport.isSnapshot(versionProperties)
              && !versionProperties.hasIsLatest()) {
            return Stream.of(
                buildIsLatestChange(
                    entityUrn, versionProperties, false, changeMCP, retrieverContext));
          }
          return Stream.empty();
        }
        prevLatestVersionProperties = prevLatestProperties;
      }
    }

    // Don't re-promote entities that are in a hidden lifecycle stage. LifecycleVersionSideEffect
    // may have intentionally demoted this entity by patching isLatest=false while keeping a higher
    // sortId than the new VSP.latest. Without this guard, a subsequent patch on this entity's
    // VersionProperties would re-promote it, undoing the effective-latest demotion.
    if (isEntityInHiddenStage(operationFingerprint, entityUrn, retrieverContext)) {
      return Stream.empty();
    }

    // New version properties is the new latest
    return updateVersionSetLatest(
        versionProperties,
        prevLatestVersionProperties,
        prevLatest,
        versionSetProperties,
        storedSetAspect,
        changeMCP,
        retrieverContext);
  }

  /**
   * Whether this versionProperties write is HEAD's. Once the set exists, its {@code head} decides.
   * In the first snapshot's batch the set doesn't exist yet, so HEAD is the item the snapshot
   * service labels {@code HEAD}; no other writer can create a set with that label as its HEAD.
   */
  private static boolean isHeadWrite(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn entityUrn,
      @Nonnull VersionProperties versionProperties,
      @Nullable VersionSetProperties storedSet) {
    if (storedSet != null) {
      return VersionSnapshotMarker.isHead(entityUrn, storedSet);
    }
    final boolean firstSnapshotBatch = VersionSnapshotWriters.isExempt(operationFingerprint);
    return firstSnapshotBatch && VersionSnapshotMarker.hasHeadLabel(versionProperties);
  }

  /**
   * Compare-and-set for a write advancing a snapshot set: the write carries the version of the set
   * row it was computed from, and the transaction (which re-reads the row under lock) rejects it
   * when another write got there first. Two writes racing in one set can then never both end up
   * latest, and a stale copy can't put back an older latest or label counter; the loser gets a
   * retryable precondition failure. Sets without a HEAD keep their existing unconditional writes.
   *
   * @param storedSetAspect the set row the write was computed from
   * @param storedSet the set properties read from that row
   * @param trigger the versionProperties that triggered the write
   * @return the If-Version-Match header for a snapshot trigger or a HEAD set, none otherwise
   */
  @Nonnull
  private static Map<String, String> setVersionPrecondition(
      @Nonnull SystemAspect storedSetAspect,
      @Nonnull VersionSetProperties storedSet,
      @Nonnull VersionProperties trigger) {
    if (!VersioningSideEffectSupport.isSnapshot(trigger) && !storedSet.hasHead()) {
      return Map.of();
    }
    return Map.of(
        HTTP_HEADER_IF_VERSION_MATCH,
        String.valueOf(ConditionalWriteValidator.resolveAspectVersion(storedSetAspect)));
  }

  /**
   * Whether {@code proposed} becomes the version set's new latest over {@code previousLatest}.
   * Shared with {@code VersionPropertiesAuthorizationValidator} so authorization tracks exactly the
   * entities this side effect rewrites.
   */
  public static boolean supersedes(
      @Nonnull VersionProperties proposed, @Nonnull VersionProperties previousLatest) {
    return proposed.getSortId().compareTo(previousLatest.getSortId()) > 0;
  }

  /**
   * True for the snapshot create service writing a new snapshot's versionProperties. Other snapshot
   * writes (the isLatest patch on the previous latest, lifecycle patches, a system-update rewrite)
   * either aren't from that writer or find a stored row.
   */
  private static boolean isNewSnapshotFromCreate(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull ChangeMCP changeMCP,
      @Nonnull VersionProperties versionProperties) {
    final boolean fromCreate =
        VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER.equals(
            VersionSnapshotWriters.exemptWriter(operationFingerprint));
    final boolean newRow = changeMCP.getPreviousSystemAspect() == null;
    return fromCreate
        && newRow
        && VersioningSideEffectSupport.isSnapshot(versionProperties)
        && VersionSnapshotMarker.isSnapshotWrite(changeMCP.getUrn(), changeMCP.getSystemMetadata());
  }

  /**
   * Fails a create whose request named an expected latest when the set's latest has moved since the
   * create checked it. The create sends the set's latest as it read it, HEAD when the set has none
   * yet; the set read here is the row this transaction writes over (with If-Version-Match when it
   * becomes latest), so a create committing after this read is caught too.
   */
  private static void checkExpectedLatest(
      @Nonnull ChangeMCP changeMCP, @Nullable VersionSetProperties set) {
    final SystemMetadata systemMetadata = changeMCP.getSystemMetadata();
    final String checked =
        systemMetadata == null || !systemMetadata.hasProperties()
            ? null
            : systemMetadata.getProperties().get(VersionSnapshotMarker.EXPECTED_LATEST_KEY);
    if (checked == null) {
      return;
    }
    final Urn latest =
        set == null || !set.hasLatest()
            ? VersionSnapshotMarker.headOf(systemMetadata)
            : set.getLatest();
    if (!checked.equals(String.valueOf(latest))) {
      throw staleLatest(
          changeMCP,
          String.format(
              "latest is now %s, not %s as when %s was requested",
              latest, checked, changeMCP.getUrn()));
    }
  }

  /**
   * The precondition failure for a create that latest moved under; the create service reports it as
   * STALE_LATEST.
   */
  private static ValidationException staleLatest(
      @Nonnull ChangeMCP changeMCP, @Nonnull String message) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    exceptions.addException(AspectValidationException.forPrecondition(changeMCP, message));
    return new ValidationException(exceptions);
  }

  private static Stream<ChangeMCP> createVersionSet(
      @Nonnull VersionProperties versionProperties,
      ChangeMCP changeMCP,
      @Nonnull RetrieverContext retrieverContext) {
    Urn entityUrn = changeMCP.getUrn();
    Urn versionSetUrn = versionProperties.getVersionSet();
    // Other rows written here must not carry the snapshot marker of the trigger.
    final SystemMetadata setMetadata =
        VersioningSideEffectSupport.systemMetadataFor(versionSetUrn, null, changeMCP);

    AspectSpec keyAspectSpec =
        retrieverContext
            .getAspectRetriever()
            .getEntityRegistry()
            .getEntitySpec(VERSION_SET_ENTITY_NAME)
            .getKeyAspectSpec();
    RecordTemplate versionSetKey =
        EntityKeyUtils.convertUrnToEntityKey(versionSetUrn, keyAspectSpec);
    ChangeMCP createVersionSetKey =
        ChangeItemImpl.builder()
            .urn(versionSetUrn)
            .aspectName(VERSION_SET_KEY_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(versionSetKey)
            .auditStamp(changeMCP.getAuditStamp())
            .systemMetadata(setMetadata)
            .build(retrieverContext.getAspectRetriever());

    VersionSetProperties versionSetPropertiesWithNewLatest =
        new VersionSetProperties()
            .setVersioningScheme(versionProperties.getVersioningScheme())
            .setLatest(entityUrn);
    if (VersioningSideEffectSupport.isSnapshot(versionProperties)) {
      // First snapshot: record HEAD, the naming rule and the label high-water mark on the set.
      // HEAD comes from the trigger's own system metadata, not from the rest of the batch: side
      // effects may run on one item at a time (see AspectsBatchImpl#toUpsertBatchItems).
      final Urn head = VersionSnapshotMarker.headOf(changeMCP.getSystemMetadata());
      if (head == null) {
        throw new IllegalStateException(
            String.format(
                "First snapshot %s of version set %s does not name its HEAD",
                entityUrn, versionSetUrn));
      }
      versionSetPropertiesWithNewLatest.setHead(head);
      applySnapshotFields(versionSetPropertiesWithNewLatest, versionProperties, changeMCP);
    }
    // A snapshot creates the set create-only: when two first snapshots race, the loser fails its
    // precondition (retryable) instead of overwriting the winner's set.
    final Map<String, String> createOnly =
        VersioningSideEffectSupport.isSnapshot(versionProperties)
            ? Map.of(
                HTTP_HEADER_IF_VERSION_MATCH, ConditionalWriteValidator.UNVERSIONED_ASPECT_VERSION)
            : Map.of();
    ChangeMCP createVersionSetProperties =
        ChangeItemImpl.builder()
            .headers(createOnly)
            .urn(versionSetUrn)
            .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(versionSetPropertiesWithNewLatest)
            .auditStamp(changeMCP.getAuditStamp())
            .systemMetadata(setMetadata)
            .build(retrieverContext.getAspectRetriever());

    // Set isLatest=true via a separate ChangeItemImpl rather than mutating versionProperties
    // in-place. In-place mutation contaminates the shared DataMap on ChangeItemImpl.recordTemplate;
    // on transaction retry validateProposedAspects re-runs on the same ChangeItemImpl and would
    // then see isLatest=true and incorrectly reject the proposal.
    ChangeMCP setIsLatest =
        buildIsLatestChange(entityUrn, versionProperties, true, changeMCP, retrieverContext);

    return Stream.of(createVersionSetKey, createVersionSetProperties, setIsLatest);
  }

  /**
   * Stores what the snapshot create call asked the set to remember: the key field naming snapshots
   * (only while unset) and the high-water mark of server-assigned labels (never lowered).
   */
  private static void applySnapshotFields(
      @Nonnull VersionSetProperties target,
      @Nonnull VersionProperties snapshotProperties,
      @Nonnull ChangeMCP trigger) {
    final String naming =
        trigger.getSystemMetadata() != null && trigger.getSystemMetadata().hasProperties()
            ? trigger.getSystemMetadata().getProperties().get(VersionSnapshotMarker.NAMING_HINT_KEY)
            : null;
    if (naming != null && !target.hasUrnKeyField()) {
      target.setUrnKeyField(naming);
    }
    if (snapshotProperties.getVersioningScheme()
        == VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB) {
      final Long label = VersioningSideEffectSupport.serverLabel(snapshotProperties);
      if (label != null) {
        target.setLastServerLabel(
            Math.max(target.hasLastServerLabel() ? target.getLastServerLabel() : 0L, label));
      }
    }
  }

  private static Stream<ChangeMCP> updateVersionSetLatest(
      @Nonnull VersionProperties versionProperties,
      @Nullable VersionProperties prevLatestVersionProperties,
      @Nonnull Urn prevLatest,
      @Nonnull VersionSetProperties storedVersionSetProperties,
      @Nonnull SystemAspect storedSetAspect,
      ChangeMCP changeMCP,
      @Nonnull RetrieverContext retrieverContext) {
    Urn entityUrn = changeMCP.getUrn();
    Urn versionSetUrn = versionProperties.getVersionSet();

    // Start from the stored properties so head, naming rule, label counter and custom properties
    // survive the update.
    VersionSetProperties versionSetPropertiesWithNewLatest =
        VersioningSideEffectSupport.copyOf(storedVersionSetProperties).setLatest(entityUrn);
    if (VersioningSideEffectSupport.isSnapshot(versionProperties)) {
      applySnapshotFields(versionSetPropertiesWithNewLatest, versionProperties, changeMCP);
    }
    ChangeMCP updateVersionSetProperties =
        ChangeItemImpl.builder()
            .headers(
                setVersionPrecondition(
                    storedSetAspect, storedVersionSetProperties, versionProperties))
            .urn(versionSetUrn)
            .aspectName(VERSION_SET_PROPERTIES_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(versionSetPropertiesWithNewLatest)
            .auditStamp(changeMCP.getAuditStamp())
            .systemMetadata(
                VersioningSideEffectSupport.systemMetadataFor(versionSetUrn, null, changeMCP))
            .build(retrieverContext.getAspectRetriever());

    // See createVersionSet for why we use a separate ChangeItemImpl rather than mutating
    // versionProperties in-place.
    ChangeMCP setIsLatest =
        buildIsLatestChange(entityUrn, versionProperties, true, changeMCP, retrieverContext);

    if (prevLatestVersionProperties == null) {
      return Stream.of(updateVersionSetProperties, setIsLatest);
    }

    EntitySpec entitySpec =
        retrieverContext
            .getAspectRetriever()
            .getEntityRegistry()
            .getEntitySpec(prevLatest.getEntityType());
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp(PatchOperationType.ADD.getValue());
    patchOp.setPath("/isLatest");
    patchOp.setValue(false);
    ChangeMCP updateOldLatestVersionProperties =
        PatchItemImpl.builder()
            .urn(prevLatest)
            .entitySpec(entitySpec)
            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
            .aspectSpec(entitySpec.getAspectSpec(VERSION_PROPERTIES_ASPECT_NAME))
            .patch(GenericJsonPatch.builder().patch(List.of(patchOp)).build().getJsonPatch())
            .auditStamp(changeMCP.getAuditStamp())
            .systemMetadata(
                VersioningSideEffectSupport.systemMetadataFor(
                    prevLatest, prevLatestVersionProperties, changeMCP))
            .build(retrieverContext.getAspectRetriever().getEntityRegistry())
            .applyPatch(prevLatestVersionProperties, retrieverContext.getAspectRetriever());

    return Stream.of(updateVersionSetProperties, updateOldLatestVersionProperties, setIsLatest);
  }

  /**
   * Returns {@code true} if the entity at {@code entityUrn} currently has a lifecycle stage whose
   * {@code hideInSearch} setting is {@code true}. Used to prevent re-promoting a hidden entity to
   * {@code isLatest} via sortId comparison — see the guard in {@link #processMCP}.
   */
  private static boolean isEntityInHiddenStage(
      @Nonnull OperationFingerprint operationFingerprint,
      @Nonnull Urn entityUrn,
      @Nonnull RetrieverContext retrieverContext) {
    try {
      Aspect statusAspect =
          retrieverContext
              .getAspectRetriever()
              .getLatestAspectObject(operationFingerprint, entityUrn, STATUS_ASPECT_NAME);
      if (statusAspect == null) {
        return false;
      }
      Status status = new Status(statusAspect.data());
      if (!status.hasLifecycleStage()) {
        return false;
      }
      Aspect stageAspect =
          retrieverContext
              .getAspectRetriever()
              .getLatestAspectObject(
                  operationFingerprint,
                  status.getLifecycleStage(),
                  LIFECYCLE_STAGE_TYPE_INFO_ASPECT);
      if (stageAspect == null) {
        return false;
      }
      LifecycleStageTypeInfo info = new LifecycleStageTypeInfo(stageAspect.data());
      return info.getSettings() != null && info.getSettings().isHideInSearch();
    } catch (Exception e) {
      log.warn(
          "Failed to check hidden lifecycle stage for {}, treating as not hidden", entityUrn, e);
      return false;
    }
  }

  /**
   * Builds a new ChangeItemImpl that writes the entity's versionProperties with the given isLatest,
   * using a shallow copy of the DataMap so the original ChangeItemImpl.recordTemplate is not
   * mutated.
   */
  private static ChangeMCP buildIsLatestChange(
      @Nonnull Urn entityUrn,
      @Nonnull VersionProperties versionProperties,
      boolean isLatest,
      @Nonnull ChangeMCP changeMCP,
      @Nonnull RetrieverContext retrieverContext) {
    VersionProperties withIsLatest =
        new VersionProperties(new DataMap(versionProperties.data())).setIsLatest(isLatest);
    return ChangeItemImpl.builder()
        .urn(entityUrn)
        .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
        .changeType(ChangeType.UPSERT)
        .recordTemplate(withIsLatest)
        .auditStamp(changeMCP.getAuditStamp())
        .systemMetadata(changeMCP.getSystemMetadata())
        .build(retrieverContext.getAspectRetriever());
  }
}
