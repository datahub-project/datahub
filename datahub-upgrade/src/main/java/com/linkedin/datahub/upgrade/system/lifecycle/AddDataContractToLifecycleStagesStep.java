package com.linkedin.datahub.upgrade.system.lifecycle;

import static com.linkedin.metadata.Constants.DATA_CONTRACT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_HUB_UPGRADE_RESULT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.service.LifecycleStages.STAGE_ENTITY_NAME;
import static com.linkedin.metadata.service.LifecycleStages.STAGE_INFO_ASPECT_NAME;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.boot.BootstrapStep;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Adds {@code dataContract} to the entity types of the built-in Draft, In Review, Deprecated and
 * Archived lifecycle stages, which data contracts use. The lifecycle-stages bootstrap only creates
 * a stage that is missing, so instances bootstrapped before data contracts used these stages need
 * this step.
 *
 * <p>Left alone: a stage that applies to every entity type (no list), one that applies to none (an
 * empty list), and one that is missing or soft-deleted. What happened to each stage is logged and
 * kept in the upgrade result. The step runs once; set {@code
 * systemUpdate.lifecycleStagesDataContracts.reprocess.enabled} to run it again.
 */
@Slf4j
public class AddDataContractToLifecycleStagesStep implements UpgradeStep {

  static final String UPGRADE_ID = "add-data-contract-to-lifecycle-stages-v1";

  static final List<Urn> STAGES =
      List.of(
          UrnUtils.getUrn("urn:li:lifecycleStageType:DRAFT"),
          UrnUtils.getUrn("urn:li:lifecycleStageType:IN_REVIEW"),
          UrnUtils.getUrn("urn:li:lifecycleStageType:DEPRECATED"),
          UrnUtils.getUrn("urn:li:lifecycleStageType:ARCHIVED"));

  static final String ADDED = "added";
  static final String ALREADY_APPLIES = "already applies";
  static final String APPLIES_TO_ALL = "left alone: applies to every entity type";
  static final String DISABLED = "left alone: applies to no entity type";
  static final String MISSING = "left alone: missing";
  static final String SOFT_DELETED = "left alone: soft-deleted";

  @Nonnull
  private static final Urn UPGRADE_ID_URN =
      Objects.requireNonNull(BootstrapStep.getUpgradeUrn(UPGRADE_ID));

  private final OperationContext opContext;
  private final EntityService<?> entityService;
  private final boolean reprocessEnabled;

  public AddDataContractToLifecycleStagesStep(
      OperationContext opContext, EntityService<?> entityService, boolean reprocessEnabled) {
    this.opContext = opContext;
    this.entityService = entityService;
    this.reprocessEnabled = reprocessEnabled;
  }

  @Override
  public String id() {
    return UPGRADE_ID;
  }

  @Override
  public boolean isOptional() {
    return true;
  }

  @Override
  public boolean skip(UpgradeContext context) {
    if (reprocessEnabled) {
      return false;
    }
    final boolean previouslyRun =
        entityService.exists(
            runContext(Objects.requireNonNull(context)),
            UPGRADE_ID_URN,
            DATA_HUB_UPGRADE_RESULT_ASPECT_NAME,
            true);
    if (previouslyRun) {
      log.info("{} was already run. Skipping.", id());
    }
    return previouslyRun;
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return (context) -> {
      final OperationContext runContext = runContext(Objects.requireNonNull(context));
      final Map<String, String> result = new LinkedHashMap<>();
      try {
        final Map<Urn, List<RecordTemplate>> stored =
            entityService.getLatestAspects(
                runContext,
                new HashSet<>(STAGES),
                Set.of(STAGE_INFO_ASPECT_NAME, STATUS_ASPECT_NAME),
                false);
        for (Urn stage : STAGES) {
          final String outcome =
              addDataContract(runContext, stage, stored == null ? null : stored.get(stage));
          log.info("{}: lifecycle stage {}: {}", id(), stage, outcome);
          result.put(stage.getId(), outcome);
        }
      } catch (Exception e) {
        // No marker is written, so the next system update tries again.
        log.error("{} failed; stages so far: {}", id(), result, e);
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
      }
      BootstrapStep.setUpgradeResult(
          runContext, UPGRADE_ID_URN, entityService, DataHubUpgradeState.SUCCEEDED, result);
      return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);
    };
  }

  @Nonnull
  private String addDataContract(
      @Nonnull OperationContext runContext,
      @Nonnull Urn stage,
      @Nullable List<RecordTemplate> aspects) {
    final LifecycleStageTypeInfo info = find(aspects, LifecycleStageTypeInfo.class);
    if (info == null) {
      return MISSING;
    }
    final Status status = find(aspects, Status.class);
    if (status != null && status.isRemoved()) {
      return SOFT_DELETED;
    }
    if (!info.hasEntityTypes()) {
      return APPLIES_TO_ALL;
    }
    final List<String> entityTypes = new ArrayList<>(info.getEntityTypes());
    if (entityTypes.isEmpty()) {
      return DISABLED;
    }
    if (entityTypes.contains(DATA_CONTRACT_ENTITY_NAME)) {
      return ALREADY_APPLIES;
    }
    entityTypes.add(DATA_CONTRACT_ENTITY_NAME);
    final AuditStamp stamp =
        new AuditStamp()
            .setActor(UrnUtils.getUrn(Constants.SYSTEM_ACTOR))
            .setTime(System.currentTimeMillis());
    info.setEntityTypes(new StringArray(entityTypes));
    info.setLastModified(stamp);

    final MetadataChangeProposal proposal = new MetadataChangeProposal();
    proposal.setEntityUrn(stage);
    proposal.setEntityType(STAGE_ENTITY_NAME);
    proposal.setAspectName(STAGE_INFO_ASPECT_NAME);
    proposal.setAspect(GenericRecordUtils.serializeAspect(info));
    proposal.setChangeType(ChangeType.UPSERT);
    entityService.ingestProposal(runContext, proposal, stamp, false);
    return ADDED;
  }

  @Nullable
  private static <T extends RecordTemplate> T find(
      @Nullable List<RecordTemplate> aspects, @Nonnull Class<T> type) {
    if (aspects == null) {
      return null;
    }
    for (RecordTemplate aspect : aspects) {
      if (type.isInstance(aspect)) {
        return type.cast(aspect);
      }
    }
    return null;
  }

  @Nonnull
  private OperationContext runContext(@Nonnull UpgradeContext context) {
    final OperationContext fromUpgrade = context.opContext();
    return Objects.requireNonNull(fromUpgrade != null ? fromUpgrade : opContext);
  }
}
