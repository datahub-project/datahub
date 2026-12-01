package com.linkedin.metadata.aspect.consistency.fix;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.consistency.ConsistencyIssue;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Fix implementation that hard-deletes entities (permanently removes from storage).
 *
 * <p>Uses the following fields from Issue:
 *
 * <ul>
 *   <li>hardDeleteUrns - List of URNs to hard delete (if provided)
 *   <li>entityUrn - Falls back to single entity URN if hardDeleteUrns is empty
 *   <li>metadata[{@link #REQUIRE_ABSENT_URN}] - Optional. A URN that must still not exist; it is
 *       re-read right before each delete, and the delete is skipped if it exists again
 * </ul>
 *
 * <p>The entity's timeseries values are deleted before its key, as the delete cascade does, since
 * deleting the key leaves them in the timeseries indices.
 *
 * <p>Use this fix when the entity's associated data has been hard-deleted, so matching the deletion
 * type is appropriate.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class HardDeleteEntityFix implements ConsistencyFix {

  /**
   * Metadata key: a URN the check found missing. An issue is found before it is fixed, so the URN
   * may exist again by then (e.g. a target re-created), and the entity is then no longer orphaned.
   */
  public static final String REQUIRE_ABSENT_URN = "requireAbsentUrn";

  private final EntityService<?> entityService;
  private final TimeseriesAspectService timeseriesAspectService;

  @Override
  @Nonnull
  public ConsistencyFixType getType() {
    return ConsistencyFixType.HARD_DELETE;
  }

  @Override
  @Nonnull
  public ConsistencyFixDetail apply(
      @Nonnull OperationContext opContext, @Nonnull ConsistencyIssue issue, boolean dryRun) {
    Urn primaryUrn = issue.getEntityUrn();

    // Get URNs to delete - use hardDeleteUrns if provided, otherwise fall back to entityUrn
    List<Urn> urnsToDelete =
        (issue.getHardDeleteUrns() != null && !issue.getHardDeleteUrns().isEmpty())
            ? issue.getHardDeleteUrns()
            : List.of(primaryUrn);

    @Nullable
    final Urn requireAbsent =
        issue.getMetadata() != null && issue.getMetadata().containsKey(REQUIRE_ABSENT_URN)
            ? UrnUtils.getUrn(issue.getMetadata().get(REQUIRE_ABSENT_URN))
            : null;

    List<String> deletedUrns = new ArrayList<>();
    List<String> failedUrns = new ArrayList<>();
    List<String> skippedUrns = new ArrayList<>();

    // TODO: Replace with batch delete interface when available in EntityService
    // Currently EntityService only exposes deleteUrn(opContext, urn) for single URNs
    for (Urn urnToDelete : urnsToDelete) {
      try {
        if (existsAgain(opContext, requireAbsent, urnToDelete, dryRun)) {
          skippedUrns.add(urnToDelete.toString());
          continue;
        }
        if (!dryRun) {
          deleteTimeseries(opContext, urnToDelete);
          // Read again: the timeseries delete can take long enough for the target to be
          // re-created. The key, and so the entity, then stays.
          if (existsAgain(opContext, requireAbsent, urnToDelete, false)) {
            skippedUrns.add(urnToDelete.toString());
            continue;
          }
          entityService.deleteUrn(opContext, urnToDelete);
        }
        deletedUrns.add(urnToDelete.toString());
        log.info("[{}] HARD_DELETE entity={}", dryRun ? "DRY-RUN" : "APPLY", urnToDelete);
      } catch (Exception e) {
        failedUrns.add(urnToDelete.toString());
        log.error(
            "Failed to hard-delete {}: {}. Continuing with remaining entities.",
            urnToDelete,
            e.getMessage(),
            e);
      }
    }

    // Build result based on success/failure counts
    if (failedUrns.isEmpty() && deletedUrns.isEmpty() && !skippedUrns.isEmpty()) {
      // Nothing is orphaned any more, so there is nothing left to fix.
      return ConsistencyFixDetail.builder()
          .urn(primaryUrn)
          .action(ConsistencyFixType.HARD_DELETE)
          .success(true)
          .details(
              String.format(
                  "Skipped hard delete of %s: %s exists again",
                  String.join(", ", skippedUrns), requireAbsent))
          .build();
    }
    if (failedUrns.isEmpty()) {
      // Complete success
      String details =
          deletedUrns.size() == 1
              ? "Hard deleted " + deletedUrns.get(0)
              : String.format(
                  "Hard deleted %d entities: %s",
                  deletedUrns.size(), String.join(", ", deletedUrns));
      return ConsistencyFixDetail.builder()
          .urn(primaryUrn)
          .action(ConsistencyFixType.HARD_DELETE)
          .success(true)
          .details(details)
          .build();
    } else if (deletedUrns.isEmpty()) {
      // Complete failure
      return ConsistencyFixDetail.builder()
          .urn(primaryUrn)
          .action(ConsistencyFixType.HARD_DELETE)
          .success(false)
          .errorMessage(
              String.format(
                  "Failed to hard-delete %d entities: %s",
                  failedUrns.size(), String.join(", ", failedUrns)))
          .build();
    } else {
      // Partial success
      return ConsistencyFixDetail.builder()
          .urn(primaryUrn)
          .action(ConsistencyFixType.HARD_DELETE)
          .success(false)
          .details(
              String.format(
                  "Partial success: Hard deleted %d entities: %s",
                  deletedUrns.size(), String.join(", ", deletedUrns)))
          .errorMessage(
              String.format(
                  "Failed to hard-delete %d entities: %s",
                  failedUrns.size(), String.join(", ", failedUrns)))
          .build();
    }
  }

  /** Whether {@code requireAbsent} exists again, so {@code urnToDelete} is no longer orphaned. */
  private boolean existsAgain(
      @Nonnull OperationContext opContext,
      @Nullable Urn requireAbsent,
      @Nonnull Urn urnToDelete,
      boolean dryRun) {
    if (requireAbsent == null || !entityService.exists(opContext, requireAbsent, true)) {
      return false;
    }
    log.info(
        "[{}] HARD_DELETE skipped entity={}: {} exists again",
        dryRun ? "DRY-RUN" : "APPLY",
        urnToDelete,
        requireAbsent);
    return true;
  }

  private void deleteTimeseries(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    final Filter filter = HardDeleteService.timeseriesFilter(urn, null, null);
    opContext.getEntityRegistry().findEntitySpec(urn.getEntityType()).stream()
        .flatMap(spec -> spec.getAspectSpecs().stream())
        .filter(AspectSpec::isTimeseries)
        .forEach(
            aspect ->
                timeseriesAspectService.deleteAspectValues(
                    opContext, urn.getEntityType(), aspect.getName(), filter));
  }
}
