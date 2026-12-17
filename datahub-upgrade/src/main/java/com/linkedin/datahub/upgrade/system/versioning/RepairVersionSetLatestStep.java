package com.linkedin.datahub.upgrade.system.versioning;

import static com.linkedin.datahub.upgrade.system.AbstractMCPStep.LAST_URN_KEY;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.metadata.boot.BootstrapStep;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair.Outcome;
import com.linkedin.metadata.entity.versioning.VersionSetLatestRepair.Result;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Repairs every stored classic version set once ({@link VersionSetLatestRepair}): scans the
 * versionSetProperties rows in the primary store a page at a time and repairs each set. Sets with a
 * HEAD are counted and skipped.
 *
 * <p>A set that fails doesn't stop the scan, but leaves the step {@code FAILED}, so the next system
 * update runs it again. Progress (the last set scanned and the counters so far) is saved after each
 * page under {@code IN_PROGRESS}, and an interrupted run resumes after that set with those
 * counters, so the final result covers the whole run. Only a {@code SUCCEEDED} run is final, unless
 * reprocess is enabled.
 */
@Slf4j
public class RepairVersionSetLatestStep implements UpgradeStep {

  public static final String UPGRADE_ID = "RepairVersionSetLatestStep_V1";

  static final String URN_LIKE = "urn:li:versionSet:%";
  static final String FAILED_KEY = "failed";

  /** How many set URNs of each kind (failed, HEAD skipped) are logged. */
  private static final int SAMPLE_LIMIT = 20;

  private final OperationContext opContext;
  private final EntityService<?> entityService;
  private final AspectDao aspectDao;
  private final VersionSetLatestRepair repair;
  private final int batchSize;
  private final long delayMs;
  private final int limit;
  private final boolean reprocessEnabled;

  public RepairVersionSetLatestStep(
      @Nonnull OperationContext opContext,
      @Nonnull EntityService<?> entityService,
      @Nonnull AspectDao aspectDao,
      @Nonnull VersionSetLatestRepair repair,
      int batchSize,
      long delayMs,
      int limit,
      boolean reprocessEnabled) {
    if (batchSize <= 0) {
      throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
    }
    if (delayMs < 0) {
      throw new IllegalArgumentException("delayMs must not be negative: " + delayMs);
    }
    this.opContext = opContext;
    this.entityService = entityService;
    this.aspectDao = aspectDao;
    this.repair = repair;
    this.batchSize = batchSize;
    this.delayMs = delayMs;
    this.limit = limit;
    this.reprocessEnabled = reprocessEnabled;
  }

  @Override
  public String id() {
    return UPGRADE_ID;
  }

  public Urn getUpgradeIdUrn() {
    return BootstrapStep.getUpgradeUrn(id());
  }

  @Override
  public boolean isOptional() {
    return true;
  }

  /** Only a run that completed without failures skips the step; reprocess always runs it. */
  @Override
  public boolean skip(UpgradeContext context) {
    if (reprocessEnabled) {
      return false;
    }
    final boolean succeeded =
        previousResult(context)
            .map(DataHubUpgradeResult::getState)
            .filter(DataHubUpgradeState.SUCCEEDED::equals)
            .isPresent();
    if (succeeded) {
      log.info("{} was already run. Skipping.", id());
    }
    return succeeded;
  }

  private Optional<DataHubUpgradeResult> previousResult(UpgradeContext context) {
    return context.upgrade().getUpgradeResult(opContext, getUpgradeIdUrn(), entityService);
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return context -> {
      // Only an interrupted run carries a cursor; a failed or reprocessed run scans everything.
      final Optional<Map<String, String>> checkpoint =
          reprocessEnabled
              ? Optional.empty()
              : previousResult(context)
                  .filter(r -> DataHubUpgradeState.IN_PROGRESS.equals(r.getState()))
                  .map(DataHubUpgradeResult::getResult)
                  .filter(r -> r.containsKey(LAST_URN_KEY))
                  .map(r -> (Map<String, String>) r);
      final String resumeUrn = checkpoint.map(r -> r.get(LAST_URN_KEY)).orElse(null);
      // Counters continue the interrupted run's: sets that failed before it keep failing this run.
      final Counters counters = Counters.from(checkpoint.orElse(Map.of()));
      if (resumeUrn != null) {
        log.info("{}: resuming after {}", id(), resumeUrn);
      }

      final RestoreIndicesArgs args =
          new RestoreIndicesArgs()
              .aspectNames(List.of(VERSION_SET_PROPERTIES_ASPECT_NAME))
              .batchSize(batchSize)
              .lastUrn(resumeUrn)
              // Start after the saved set: it was repaired and counted before the interruption.
              .lastAspect(resumeUrn != null ? VERSION_SET_PROPERTIES_ASPECT_NAME : "")
              .urnBasedPagination(resumeUrn != null)
              .limit(limit)
              .urnLike(URN_LIKE);

      aspectDao.streamAspectBatches(
          opContext,
          args,
          stream -> {
            stream
                .partition(batchSize)
                .forEach(
                    page -> {
                      final List<EbeanAspectV2> rows = page.toList();
                      for (EbeanAspectV2 row : rows) {
                        final Urn set = UrnUtils.getUrn(row.getUrn());
                        counters.record(set, repairOne(set));
                      }
                      if (!rows.isEmpty()) {
                        final Map<String, String> progress = counters.toMap();
                        progress.put(LAST_URN_KEY, rows.get(rows.size() - 1).getUrn());
                        context
                            .upgrade()
                            .setUpgradeResult(
                                opContext,
                                getUpgradeIdUrn(),
                                entityService,
                                DataHubUpgradeState.IN_PROGRESS,
                                progress);
                      }
                      sleep();
                    });
            return null;
          });

      final DataHubUpgradeState state =
          counters.failed == 0 ? DataHubUpgradeState.SUCCEEDED : DataHubUpgradeState.FAILED;
      context
          .upgrade()
          .setUpgradeResult(opContext, getUpgradeIdUrn(), entityService, state, counters.toMap());
      if (!counters.headSamples.isEmpty()) {
        log.info(
            "{}: skipped {} version sets with a HEAD, e.g. {}",
            id(),
            counters.headSetsSkipped,
            counters.headSamples);
      }
      if (counters.failed > 0) {
        log.warn(
            "{}: {} version sets could not be repaired; the step runs again on the next system"
                + " update. E.g. {}",
            id(),
            counters.failed,
            counters.failedSamples);
      }
      final String line = String.format("%s: %s. %s", id(), state, counters.toMap());
      log.info(line);
      context.report().addLine(line);
      return new DefaultUpgradeStepResult(id(), state);
    };
  }

  @Nonnull
  private Result repairOne(@Nonnull Urn set) {
    try {
      return repair.repair(opContext, set);
    } catch (RuntimeException e) {
      log.warn("{}: could not repair version set {}", id(), set, e);
      return new Result(Outcome.FAILED, false, 0, e.toString());
    }
  }

  private void sleep() {
    if (delayMs > 0) {
      try {
        Thread.sleep(delayMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
    }
  }

  private static final class Counters {
    private long scanned;
    private long repaired;
    private long pointerMoved;
    private long flagsWritten;
    private long healthy;
    private long emptySets;
    private long headSetsSkipped;
    private long failed;
    private final List<String> failedSamples = new ArrayList<>();
    private final List<String> headSamples = new ArrayList<>();

    /** Counters restored from a saved checkpoint; missing ones start at zero. */
    static Counters from(@Nonnull Map<String, String> saved) {
      final Counters counters = new Counters();
      counters.scanned = count(saved, "scanned");
      counters.repaired = count(saved, "repaired");
      counters.pointerMoved = count(saved, "pointerMoved");
      counters.flagsWritten = count(saved, "flagsWritten");
      counters.healthy = count(saved, "healthy");
      counters.emptySets = count(saved, "emptySets");
      counters.headSetsSkipped = count(saved, "headSetsSkipped");
      counters.failed = count(saved, FAILED_KEY);
      return counters;
    }

    private static long count(@Nonnull Map<String, String> saved, @Nonnull String key) {
      final String value = saved.get(key);
      return value == null ? 0 : Long.parseLong(value);
    }

    void record(@Nonnull Urn set, @Nonnull Result result) {
      scanned++;
      if (result.pointerMoved()) {
        pointerMoved++;
      }
      flagsWritten += result.flagsWritten();
      switch (result.outcome()) {
        case HEALTHY -> healthy++;
        case REPAIRED -> repaired++;
        case EMPTY -> emptySets++;
        case HEAD_SKIPPED -> {
          headSetsSkipped++;
          sample(headSamples, set.toString());
        }
        case FAILED -> {
          failed++;
          sample(failedSamples, set + " (" + result.reason() + ")");
        }
      }
    }

    private static void sample(@Nonnull List<String> samples, @Nonnull String value) {
      if (samples.size() < SAMPLE_LIMIT) {
        samples.add(value);
      }
    }

    Map<String, String> toMap() {
      final Map<String, String> map = new LinkedHashMap<>();
      map.put("scanned", String.valueOf(scanned));
      map.put("repaired", String.valueOf(repaired));
      map.put("pointerMoved", String.valueOf(pointerMoved));
      map.put("flagsWritten", String.valueOf(flagsWritten));
      map.put("healthy", String.valueOf(healthy));
      map.put("emptySets", String.valueOf(emptySets));
      map.put("headSetsSkipped", String.valueOf(headSetsSkipped));
      map.put(FAILED_KEY, String.valueOf(failed));
      return map;
    }
  }
}
