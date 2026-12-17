package com.linkedin.metadata.entity.versioning;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;

import com.google.common.collect.Lists;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.Member;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport.RepairPlan;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Repairs one stored classic version set (no HEAD) so it follows the latest rule: the pointer on
 * the newest visible version, and an explicit isLatest on every version.
 *
 * <p>It never writes the set or a flag itself. It re-sends members' stored versionProperties
 * (without isLatest, which no proposal may carry), each conditional on the row it copied, and the
 * write path's latest rule ({@code VersionPropertiesSideEffect}) decides. The winner goes first, on
 * its own, so the rule moves the pointer to it; then the members with a wrong flag, in chunks, each
 * of which the rule marks not latest. Afterwards the set is planned again from storage: anything
 * left to do means the set failed (a write was rejected, or lost to a concurrent edit).
 *
 * <p>A version whose re-send a validator rejects (for example a label another version of the set
 * already has) is left out, and its set fails naming it; the other versions of its chunk and the
 * later chunks are still re-sent.
 *
 * <p>Sets with a HEAD are skipped: their rows belong to the snapshot service. The writes claim no
 * system-update privileges, so every snapshot guard stays armed.
 */
@Slf4j
public class VersionSetLatestRepair {

  /** Run id of the repair's writes, so it can be rolled back on its own. */
  public static final String RUN_ID = "version-set-latest-repair-v1";

  public enum Outcome {
    /** The set already follows the rule; nothing was written. */
    HEALTHY,
    REPAIRED,
    /** The set has no properties or no member left; it is left as it is. */
    EMPTY,
    /** The set has a HEAD; it is never read past its properties or written. */
    HEAD_SKIPPED,
    FAILED
  }

  /**
   * @param pointerMoved whether the set's latest was moved
   * @param flagsWritten how many versions were re-sent
   * @param reason why the set failed, else null
   */
  public record Result(
      @Nonnull Outcome outcome, boolean pointerMoved, int flagsWritten, @Nullable String reason) {

    static Result of(@Nonnull Outcome outcome) {
      return new Result(outcome, false, 0, null);
    }

    static Result failed(@Nonnull String reason) {
      return new Result(Outcome.FAILED, false, 0, reason);
    }
  }

  private final EntityService<?> entityService;
  private final int batchSize;
  private final long delayMs;

  /**
   * @param batchSize how many versions one write re-sends
   */
  public VersionSetLatestRepair(@Nonnull EntityService<?> entityService, int batchSize) {
    this(entityService, batchSize, 0);
  }

  /**
   * @param batchSize how many versions one write re-sends
   * @param delayMs pause between two writes of the same set's versions, so a large set isn't
   *     re-sent in one burst
   */
  public VersionSetLatestRepair(
      @Nonnull EntityService<?> entityService, int batchSize, long delayMs) {
    if (batchSize <= 0) {
      throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
    }
    if (delayMs < 0) {
      throw new IllegalArgumentException("delayMs must not be negative: " + delayMs);
    }
    this.entityService = entityService;
    this.batchSize = batchSize;
    this.delayMs = delayMs;
  }

  /** Repairs {@code set}. Never throws: a failure is the {@link Outcome#FAILED} result. */
  @Nonnull
  public Result repair(@Nonnull OperationContext opContext, @Nonnull Urn set) {
    final RetrieverContext retrieverContext = opContext.getRetrieverContext();
    try {
      final SystemAspect storedAspect =
          VersioningSideEffectSupport.storedSetAspect(opContext, set, retrieverContext);
      if (storedAspect == null) {
        return Result.of(Outcome.EMPTY);
      }
      final VersionSetProperties stored = VersioningSideEffectSupport.setPropertiesOf(storedAspect);
      if (stored.hasHead()) {
        return Result.of(Outcome.HEAD_SKIPPED);
      }
      final Optional<RepairPlan> planned =
          VersioningSideEffectSupport.planRepair(
              opContext, set, stored, entityTypeOf(set), retrieverContext);
      if (planned.isEmpty()) {
        return Result.of(Outcome.EMPTY);
      }
      final RepairPlan plan = planned.get();
      if (plan.isEmpty()) {
        return Result.of(Outcome.HEALTHY);
      }
      if (VersioningSideEffectSupport.isSnapshot(plan.winner().properties())) {
        return Result.failed("the latest version " + plan.winner().urn() + " is marked a snapshot");
      }
      final List<Urn> markedSnapshots = new ArrayList<>();
      final List<Member> toFlag = new ArrayList<>();
      for (Member member : plan.wrongFlags()) {
        if (VersioningSideEffectSupport.isSnapshot(member.properties())) {
          markedSnapshots.add(member.urn());
        } else {
          toFlag.add(member);
        }
      }

      final List<String> rejected = new ArrayList<>();
      int written = 0;
      if (plan.pointerWrong() || plan.winnerFlagWrong()) {
        written += resend(opContext, set, List.of(plan.winner()), rejected);
      }
      final List<List<Member>> chunks = Lists.partition(toFlag, batchSize);
      for (int i = 0; i < chunks.size(); i++) {
        if (i > 0) {
          pause();
        }
        written += resend(opContext, set, chunks.get(i), rejected);
      }

      if (!rejected.isEmpty()) {
        return new Result(
            Outcome.FAILED,
            plan.pointerWrong(),
            written,
            "versions whose re-send was rejected: " + rejected);
      }
      if (!markedSnapshots.isEmpty()) {
        return new Result(
            Outcome.FAILED,
            plan.pointerWrong(),
            written,
            "versions marked as snapshots in a set without a HEAD: " + markedSnapshots);
      }
      final Optional<RepairPlan> after = replan(opContext, set);
      if (after.isPresent() && !after.get().isEmpty()) {
        return new Result(
            Outcome.FAILED,
            plan.pointerWrong(),
            written,
            "still inconsistent after the repair (a write was rejected or lost to a concurrent"
                + " edit)");
      }
      return new Result(Outcome.REPAIRED, plan.pointerWrong(), written, null);
    } catch (RuntimeException e) {
      log.warn("Could not repair the latest of version set {}", set, e);
      return Result.failed(e.toString());
    }
  }

  @Nonnull
  private Optional<RepairPlan> replan(@Nonnull OperationContext opContext, @Nonnull Urn set) {
    final RetrieverContext retrieverContext = opContext.getRetrieverContext();
    final SystemAspect storedAspect =
        VersioningSideEffectSupport.storedSetAspect(opContext, set, retrieverContext);
    if (storedAspect == null) {
      return Optional.empty();
    }
    return VersioningSideEffectSupport.planRepair(
        opContext,
        set,
        VersioningSideEffectSupport.setPropertiesOf(storedAspect),
        entityTypeOf(set),
        retrieverContext);
  }

  /**
   * Re-sends the stored versionProperties of {@code members} in one synchronous write, so the
   * latest rule decides in-process. Each re-send copies the row as it is now and carries
   * If-Version-Match with that row's version: a concurrent edit makes it fail instead of being
   * reverted. A row that is gone, left the set, or is marked a snapshot is not re-sent. Proposal
   * validation is per version: a rejected version is left out of the write and added to {@code
   * rejected}, and the rest is written.
   *
   * @param rejected collects each rejected version with the reason
   * @return how many versions were re-sent
   */
  private int resend(
      @Nonnull OperationContext opContext,
      @Nonnull Urn set,
      @Nonnull List<Member> members,
      @Nonnull List<String> rejected) {
    final RetrieverContext retrieverContext = opContext.getRetrieverContext();
    final Map<Urn, Set<String>> request = new LinkedHashMap<>();
    members.forEach(m -> request.put(m.urn(), Set.of(VERSION_PROPERTIES_ASPECT_NAME)));
    final Map<Urn, Map<String, SystemAspect>> rows =
        retrieverContext.getAspectRetriever().getLatestSystemAspects(opContext, request);
    List<ChangeItemImpl> items = new ArrayList<>();
    for (Member member : members) {
      final SystemAspect row =
          rows.getOrDefault(member.urn(), Map.of()).get(VERSION_PROPERTIES_ASPECT_NAME);
      if (row == null) {
        continue;
      }
      final VersionProperties resent;
      try {
        resent = new VersionProperties(row.getRecordTemplate().data().copy());
      } catch (CloneNotSupportedException e) {
        throw new IllegalStateException(e);
      }
      if (!set.equals(resent.getVersionSet()) || VersioningSideEffectSupport.isSnapshot(resent)) {
        continue;
      }
      resent.removeIsLatest();
      items.add(
          ChangeItemImpl.builder()
              .urn(member.urn())
              .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
              .changeType(ChangeType.UPSERT)
              .recordTemplate(resent)
              .headers(
                  Map.of(
                      HTTP_HEADER_IF_VERSION_MATCH,
                      String.valueOf(ConditionalWriteValidator.resolveAspectVersion(row))))
              .auditStamp(AuditStampUtils.createDefaultAuditStamp())
              .systemMetadata(SystemMetadataUtils.createDefaultSystemMetadata(RUN_ID))
              .build(retrieverContext.getAspectRetriever()));
    }
    if (items.isEmpty()) {
      return 0;
    }
    AspectsBatch batch;
    try {
      batch = build(opContext, items);
    } catch (ValidationException e) {
      // Building validates the whole batch and rejects it for one bad item: leave the rejected
      // ones out and build again (validation runs a second time only on this path).
      final ValidationExceptionCollection exceptions = e.getValidationExceptionCollection();
      if (exceptions == null) {
        throw e;
      }
      exceptions
          .streamAllExceptions()
          .forEach(ex -> rejected.add(ex.getEntityUrn() + " (" + ex.getMsg() + ")"));
      items = new ArrayList<>(exceptions.successful(items));
      if (items.isEmpty()) {
        return 0;
      }
      try {
        batch = build(opContext, items);
      } catch (ValidationException again) {
        // Rejected again (validation reads search, which moves on): skip the chunk this time.
        items.forEach(item -> rejected.add(item.getUrn() + " (" + again.getMessage() + ")"));
        return 0;
      }
    }
    entityService.ingestProposal(opContext, batch, false);
    return items.size();
  }

  @Nonnull
  private static AspectsBatch build(
      @Nonnull OperationContext opContext, @Nonnull List<ChangeItemImpl> items) {
    return AspectsBatchImpl.builder()
        .retrieverContext(opContext.getRetrieverContext())
        .items(items)
        .build(opContext);
  }

  private void pause() {
    if (delayMs > 0) {
      try {
        Thread.sleep(delayMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("interrupted", e);
      }
    }
  }

  /** The members' entity type: urn:li:versionSet:(id,entityType). */
  @Nonnull
  private static String entityTypeOf(@Nonnull Urn set) {
    return set.getEntityKey().get(1);
  }
}
