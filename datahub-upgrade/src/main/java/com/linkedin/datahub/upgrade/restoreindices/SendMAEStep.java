package com.linkedin.datahub.upgrade.restoreindices;

import com.google.common.annotations.VisibleForTesting;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.ebean.Database;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Function;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SendMAEStep implements UpgradeStep {

  private static final int DEFAULT_BATCH_SIZE = 1000;
  private static final long DEFAULT_BATCH_DELAY_MS = 250;

  private static final int DEFAULT_STARTING_OFFSET = 0;
  private static final int DEFAULT_THREADS = 1;
  private static final int DEFAULT_QUERY_TIMEOUT_SECONDS = 1800;
  private static final boolean DEFAULT_URN_BASED_PAGINATION = false;

  private final Database _server;
  private final EntityService<?> _entityService;

  public class KafkaJob implements Callable<RestoreIndicesResult> {
    UpgradeContext context;
    RestoreIndicesArgs args;

    public KafkaJob(UpgradeContext context, RestoreIndicesArgs args) {
      this.context = context;
      this.args = args;
    }

    @Override
    public RestoreIndicesResult call() {
      RestoreIndicesResult result =
          _entityService
              .restoreIndices(context.opContext(), args, context.report()::addLine)
              .stream()
              .findFirst()
              .get();
      if (result.failed) {
        throw new IllegalStateException(
            "Batch failed while restoring indices, see the upgrade job logs.");
      }
      return result;
    }
  }

  public SendMAEStep(final Database server, final EntityService<?> entityService) {
    _server = server;
    _entityService = entityService;
  }

  @Override
  public String id() {
    return "SendMAEStep";
  }

  @Override
  public int retryCount() {
    return 0;
  }

  private List<RestoreIndicesResult> iterateFutures(List<Future<RestoreIndicesResult>> futures) {
    List<RestoreIndicesResult> result = new ArrayList<>();
    for (Future<RestoreIndicesResult> future : new ArrayList<>(futures)) {
      if (future.isDone()) {
        try {
          result.add(future.get());
        } catch (InterruptedException | ExecutionException e) {
          log.error("Error iterating futures", e);
          result.add(null); // add null to indicate failure
        } finally {
          futures.remove(future);
        }
      }
    }
    return result;
  }

  private RestoreIndicesArgs getArgs(UpgradeContext context) {
    RestoreIndicesArgs result = new RestoreIndicesArgs();
    result.batchSize = getBatchSize(context.parsedArgs());
    // this class assumes batch size == limit
    result.limit = getBatchSize(context.parsedArgs());
    context.report().addLine(String.format("batchSize is %d", result.batchSize));
    context.report().addLine(String.format("limit is %d", result.limit));
    result.numThreads = getThreadCount(context.parsedArgs());
    context.report().addLine(String.format("numThreads is %d", result.numThreads));
    result.batchDelayMs = getBatchDelayMs(context.parsedArgs());
    result.queryTimeoutSeconds =
        getInt(
            context.parsedArgs(),
            DEFAULT_QUERY_TIMEOUT_SECONDS,
            RestoreIndices.QUERY_TIMEOUT_SECONDS_ARG_NAME);
    context
        .report()
        .addLine(String.format("queryTimeoutSeconds is %d", result.queryTimeoutSeconds));
    result.start = getStartingOffset(context.parsedArgs());
    result.urnBasedPagination = getUrnBasedPagination(context.parsedArgs());
    result.orderByCreatedOn = getOrderByCreatedOn(context.parsedArgs());
    // URN-ordered batches filter on the latest version; hint MySQL to serve them from
    // idx_version_urn_aspect instead of scanning every version of every aspect between
    // matches on the primary key. The createdOn path orders by createdOn, so it must
    // not use the hint.
    result.latestVersionIndexHint = result.urnBasedPagination && !result.orderByCreatedOn;
    result.createDefaultAspects = getCreateDefaultAspects(context.parsedArgs());
    if (result.orderByCreatedOn && result.urnBasedPagination) {
      context
          .report()
          .addLine(
              "Both orderByCreatedOn and urnBasedPagination are enabled; orderByCreatedOn takes precedence.");
    }
    if (result.orderByCreatedOn && result.numThreads > 1) {
      context
          .report()
          .addLine(
              String.format(
                  "orderByCreatedOn keyset pagination runs sequentially; numThreads=%d will not parallelize batches.",
                  result.numThreads));
    }
    if (containsKey(context.parsedArgs(), RestoreIndices.ASPECT_NAME_ARG_NAME)) {
      result.aspectName = context.parsedArgs().get(RestoreIndices.ASPECT_NAME_ARG_NAME).get();
      context.report().addLine(String.format("aspect is %s", result.aspectName));
      context.report().addLine(String.format("Found aspectName arg as %s", result.aspectName));
    } else {
      context.report().addLine("No aspectName arg present");
    }

    if (containsKey(context.parsedArgs(), RestoreIndices.URN_ARG_NAME)) {
      result.urn = context.parsedArgs().get(RestoreIndices.URN_ARG_NAME).get();
      context.report().addLine(String.format("urn is %s", result.urn));
      context.report().addLine(String.format("Found urn arg as %s", result.urn));
    } else {
      context.report().addLine("No urn arg present");
    }

    if (containsKey(context.parsedArgs(), RestoreIndices.URN_LIKE_ARG_NAME)) {
      result.urnLike = context.parsedArgs().get(RestoreIndices.URN_LIKE_ARG_NAME).get();
      context.report().addLine(String.format("urnLike is %s", result.urnLike));
      context.report().addLine(String.format("Found urn like arg as %s", result.urnLike));
    } else {
      context.report().addLine("No urnLike arg present");
    }
    if (containsKey(context.parsedArgs(), RestoreIndices.LE_PIT_EPOCH_MS_ARG_NAME)) {
      result.lePitEpochMs =
          Long.parseLong(context.parsedArgs().get(RestoreIndices.LE_PIT_EPOCH_MS_ARG_NAME).get());
      context.report().addLine(String.format("lePitEpochMs is %s", result.lePitEpochMs));
    }
    if (containsKey(context.parsedArgs(), RestoreIndices.GE_PIT_EPOCH_MS_ARG_NAME)) {
      result.gePitEpochMs =
          Long.parseLong(context.parsedArgs().get(RestoreIndices.GE_PIT_EPOCH_MS_ARG_NAME).get());
      context.report().addLine(String.format("gePitEpochMs is %s", result.gePitEpochMs));
    }
    if (containsKey(context.parsedArgs(), RestoreIndices.LAST_URN_ARG_NAME)) {
      result.lastUrn = context.parsedArgs().get(RestoreIndices.LAST_URN_ARG_NAME).get();
      context.report().addLine(String.format("lastUrn is %s", result.lastUrn));
    }
    if (containsKey(context.parsedArgs(), RestoreIndices.LAST_ASPECT_ARG_NAME)) {
      result.lastAspect = context.parsedArgs().get(RestoreIndices.LAST_ASPECT_ARG_NAME).get();
      context.report().addLine(String.format("lastAspect is %s", result.lastAspect));
    }
    if (containsKey(context.parsedArgs(), RestoreIndices.LAST_CREATED_ON_ARG_NAME)) {
      String rawLastCreatedOn =
          context.parsedArgs().get(RestoreIndices.LAST_CREATED_ON_ARG_NAME).get();
      result.lastCreatedOn = parseLastCreatedOn(rawLastCreatedOn);
      context
          .report()
          .addLine(
              String.format("lastCreatedOn is %s", result.lastCreatedOn.toInstant().toString()));
    }
    if (containsKey(context.parsedArgs(), RestoreIndices.ASPECT_NAMES_ARG_NAME)) {
      result.aspectNames =
          Arrays.asList(
              context.parsedArgs().get(RestoreIndices.ASPECT_NAMES_ARG_NAME).get().split(","));
      context.report().addLine(String.format("aspectNames is %s", result.aspectNames));
    }
    return result;
  }

  @VisibleForTesting
  int getRowCount(UpgradeContext context, RestoreIndicesArgs args) {
    return _entityService.countAspect(context.opContext(), args, context.report()::addLine);
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return (context) -> {
      RestoreIndicesResult finalJobResult = new RestoreIndicesResult();
      RestoreIndicesArgs args;
      try {
        args = getArgs(context);
      } catch (IllegalArgumentException e) {
        context.report().addLine("Invalid argument", e);
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
      }
      Optional<String> cursorError = validateKeysetCursor(args);
      if (cursorError.isPresent()) {
        context.report().addLine(cursorError.get());
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
      }
      ThreadPoolExecutor executor =
          (ThreadPoolExecutor) Executors.newFixedThreadPool(args.numThreads);

      context.report().addLine("Sending MAE from local DB");
      long startTime = System.currentTimeMillis();
      final int rowCount = getRowCount(context, args);
      context
          .report()
          .addLine(
              String.format(
                  "Found %s latest aspects in aspects table in %.2f minutes.",
                  rowCount, (float) (System.currentTimeMillis() - startTime) / 1000 / 60));
      int start = args.start;

      List<Future<RestoreIndicesResult>> futures = new ArrayList<>();
      startTime = System.currentTimeMillis();
      if (args.orderByCreatedOn) {
        RestoreIndicesResult previousResult = null;
        // A batch shorter than the limit is the last one. Querying again would scan the rest of the
        // table only to find nothing.
        boolean hasMoreRows = true;
        while (hasMoreRows) {
          args = args.clone();
          if (previousResult != null) {
            args.lastCreatedOn = previousResult.lastCreatedOn;
            args.lastUrn = previousResult.lastUrn;
            args.lastAspect = previousResult.lastAspect;
          }
          context
              .report()
              .addLine(
                  String.format(
                      "Getting next batch ordered by createdOn, starting with %s - %s - %s",
                      args.lastCreatedOn != null ? args.lastCreatedOn.toInstant().toString() : "",
                      args.lastUrn,
                      args.lastAspect));
          Future<RestoreIndicesResult> future = executor.submit(new KafkaJob(context, args));
          try {
            RestoreIndicesResult result = future.get();
            reportStats(context, finalJobResult, result, rowCount, startTime);
            int rowsProcessed = result.rowsMigrated + result.ignored;
            hasMoreRows = rowsProcessed > 0 && rowsProcessed >= args.batchSize;
            context.report().addLine(String.format("Rows processed this loop %d", rowsProcessed));
            if (rowsProcessed > 0) {
              boolean cursorUnchanged =
                  result.lastCreatedOn == null
                      || (Objects.equals(result.lastCreatedOn, args.lastCreatedOn)
                          && Objects.equals(result.lastUrn, args.lastUrn)
                          && Objects.equals(result.lastAspect, args.lastAspect));
              if (cursorUnchanged) {
                context
                    .report()
                    .addLine(
                        String.format(
                            "orderByCreatedOn cursor failed to advance (lastCreatedOn=%s, lastUrn=%s, lastAspect=%s); aborting.",
                            result.lastCreatedOn != null
                                ? result.lastCreatedOn.toInstant().toString()
                                : "null",
                            result.lastUrn,
                            result.lastAspect));
                executor.shutdown();
                return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
              }
            }
            previousResult = result;
          } catch (InterruptedException | ExecutionException e) {
            if (e.getCause() instanceof NoSuchElementException) {
              context.report().addLine("End of data.");
              break;
            } else {
              context.report().addLine("Exception while processing batch", e);
              context
                  .report()
                  .addLine(
                      String.format(
                          "The failed batch starts after lastCreatedOn=%s, lastUrn=%s, lastAspect=%s. "
                              + "Resuming from here hits the same batch again until the offending row is fixed or excluded.",
                          args.lastCreatedOn != null
                              ? args.lastCreatedOn.toInstant().toString()
                              : "",
                          args.lastUrn,
                          args.lastAspect));
              executor.shutdown();
              return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
            }
          }
        }
      } else if (args.urnBasedPagination) {
        RestoreIndicesResult previousResult = null;
        // A batch shorter than the limit is the last one. Querying again would scan the rest of the
        // table only to find nothing.
        boolean hasMoreRows = true;
        while (hasMoreRows) {
          args = args.clone();
          if (previousResult != null) {
            args.lastUrn = previousResult.lastUrn;
            args.lastAspect = previousResult.lastAspect;
          }
          args.start = start;
          context
              .report()
              .addLine(
                  String.format(
                      "Getting next batch of urns + aspects, starting with %s - %s",
                      args.lastUrn, args.lastAspect));
          Future<RestoreIndicesResult> future = executor.submit(new KafkaJob(context, args));
          try {
            RestoreIndicesResult result = future.get();
            reportStats(context, finalJobResult, result, rowCount, startTime);
            previousResult = result;
            int rowsProcessed = result.rowsMigrated + result.ignored;
            hasMoreRows = rowsProcessed > 0 && rowsProcessed >= args.batchSize;
            context.report().addLine(String.format("Rows processed this loop %d", rowsProcessed));
            start += args.batchSize;
          } catch (InterruptedException | ExecutionException e) {
            if (e.getCause() instanceof NoSuchElementException) {
              context.report().addLine("End of data.");
              break;
            } else {
              context.report().addLine(describeUrnPaginationFailure(args), e);
              executor.shutdown();
              return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
            }
          }
        }
      } else {
        while (start < rowCount) {
          args = args.clone();
          args.start = start;
          futures.add(executor.submit(new KafkaJob(context, args)));
          start = start + args.batchSize;
        }
        while (futures.size() > 0) {
          List<RestoreIndicesResult> tmpResults = iterateFutures(futures);
          for (RestoreIndicesResult tmpResult : tmpResults) {
            if (tmpResult == null) {
              // return error if there was an error processing a future
              executor.shutdown();
              return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
            }
            reportStats(context, finalJobResult, tmpResult, rowCount, startTime);
          }
        }
      }

      executor.shutdown();
      final int unsentRows = rowCount - finalJobResult.rowsMigrated - finalJobResult.ignored;
      if (unsentRows != 0) {
        float percentFailed = 0.0f;
        if (rowCount > 0) {
          percentFailed = (float) unsentRows * 100 / rowCount;
        }
        context
            .report()
            .addLine(
                String.format(
                    "Failed to send MAEs for %d rows (%.2f%% of total).",
                    unsentRows, percentFailed));
      }
      return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);
    };
  }

  /** For text placed inside single quotes: an embedded quote becomes '\''. */
  @VisibleForTesting
  static String shellQuoteBody(@Nullable String value) {
    return value == null ? "" : value.replace("'", "'\\''");
  }

  @VisibleForTesting
  static String describeUrnPaginationFailure(final RestoreIndicesArgs args) {
    final String timeoutHint =
        String.format(
            " The next run repeats the same query: if it timed out, raise %s (currently %d).",
            RestoreIndices.QUERY_TIMEOUT_SECONDS_ARG_NAME, args.queryTimeoutSeconds);
    if (args.lastUrn == null || args.lastUrn.isEmpty()) {
      return "Exception while processing batch. The first batch failed, so there is no cursor to"
          + " resume from. Rerun with the original args."
          + timeoutHint;
    }
    return String.format(
        "Exception while processing batch. Rerun with the original args, set only the cursor"
            + " -a %s=true -a '%s=%s' -a '%s=%s', and drop -a %s (clean would drop the rows"
            + " already sent). The cursor is the start of the failed batch, so a row that always"
            + " fails fails again.%s",
        RestoreIndices.URN_BASED_PAGINATION_ARG_NAME,
        RestoreIndices.LAST_URN_ARG_NAME,
        shellQuoteBody(args.lastUrn),
        RestoreIndices.LAST_ASPECT_ARG_NAME,
        shellQuoteBody(args.lastAspect),
        com.linkedin.datahub.upgrade.common.Constants.CLEAN_ARG_NAME,
        timeoutHint);
  }

  private static void reportStats(
      UpgradeContext context,
      RestoreIndicesResult finalResult,
      RestoreIndicesResult tmpResult,
      int rowCount,
      long startTime) {
    finalResult.ignored += tmpResult.ignored;
    finalResult.rowsMigrated += tmpResult.rowsMigrated;
    finalResult.timeSqlQueryMs += tmpResult.timeSqlQueryMs;
    finalResult.timeUrnMs += tmpResult.timeUrnMs;
    finalResult.timeEntityRegistryCheckMs += tmpResult.timeEntityRegistryCheckMs;
    finalResult.aspectCheckMs += tmpResult.aspectCheckMs;
    finalResult.createRecordMs += tmpResult.createRecordMs;
    finalResult.sendMessageMs += tmpResult.sendMessageMs;
    context.report().addLine(String.format("metrics so far %s", finalResult));

    long currentTime = System.currentTimeMillis();
    float timeSoFarMinutes = (float) (currentTime - startTime) / 1000 / 60;
    float percentSent = rowCount > 0 ? (float) finalResult.rowsMigrated * 100 / rowCount : 0f;
    float percentIgnored = rowCount > 0 ? (float) finalResult.ignored * 100 / rowCount : 0f;
    float estimatedTimeMinutesComplete = -1;
    if (percentSent > 0) {
      estimatedTimeMinutesComplete = timeSoFarMinutes * (100 - percentSent) / percentSent;
    }
    float totalTimeComplete = timeSoFarMinutes + estimatedTimeMinutesComplete;
    context
        .report()
        .addLine(
            String.format(
                "Successfully sent MAEs for %s/%s rows (%.2f%% of total). %s rows ignored (%.2f%% of total)",
                finalResult.rowsMigrated,
                rowCount,
                percentSent,
                finalResult.ignored,
                percentIgnored));
    context
        .report()
        .addLine(
            String.format(
                "%.2f mins taken. %.2f est. mins to completion. Total mins est. = %.2f.",
                timeSoFarMinutes, estimatedTimeMinutesComplete, totalTimeComplete));
  }

  private int getBatchSize(final Map<String, Optional<String>> parsedArgs) {
    return getInt(parsedArgs, DEFAULT_BATCH_SIZE, RestoreIndices.BATCH_SIZE_ARG_NAME);
  }

  private int getStartingOffset(final Map<String, Optional<String>> parsedArgs) {
    return getInt(parsedArgs, DEFAULT_STARTING_OFFSET, RestoreIndices.STARTING_OFFSET_ARG_NAME);
  }

  private long getBatchDelayMs(final Map<String, Optional<String>> parsedArgs) {
    long resolvedBatchDelayMs = DEFAULT_BATCH_DELAY_MS;
    if (containsKey(parsedArgs, RestoreIndices.BATCH_DELAY_MS_ARG_NAME)) {
      resolvedBatchDelayMs =
          Long.parseLong(parsedArgs.get(RestoreIndices.BATCH_DELAY_MS_ARG_NAME).get());
    }
    return resolvedBatchDelayMs;
  }

  private boolean getCreateDefaultAspects(final Map<String, Optional<String>> parsedArgs) {
    Boolean createDefaultAspects = null;
    if (containsKey(parsedArgs, RestoreIndices.CREATE_DEFAULT_ASPECTS_ARG_NAME)) {
      createDefaultAspects =
          Boolean.parseBoolean(
              parsedArgs.get(RestoreIndices.CREATE_DEFAULT_ASPECTS_ARG_NAME).get());
    }
    return createDefaultAspects != null ? createDefaultAspects : false;
  }

  private int getThreadCount(final Map<String, Optional<String>> parsedArgs) {
    return getInt(parsedArgs, DEFAULT_THREADS, RestoreIndices.NUM_THREADS_ARG_NAME);
  }

  private boolean getUrnBasedPagination(final Map<String, Optional<String>> parsedArgs) {
    boolean urnBasedPagination = DEFAULT_URN_BASED_PAGINATION;
    if (containsKey(parsedArgs, RestoreIndices.URN_BASED_PAGINATION_ARG_NAME)) {
      urnBasedPagination =
          Boolean.parseBoolean(parsedArgs.get(RestoreIndices.URN_BASED_PAGINATION_ARG_NAME).get());
    }
    return urnBasedPagination;
  }

  private boolean getOrderByCreatedOn(final Map<String, Optional<String>> parsedArgs) {
    if (containsKey(parsedArgs, RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME)) {
      return Boolean.parseBoolean(
          parsedArgs.get(RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME).get());
    }
    return false;
  }

  /**
   * A keyset cursor is either absent or complete. A partial cursor would silently restart the
   * window or skip rows that tie on the same timestamp.
   */
  @VisibleForTesting
  static Optional<String> validateKeysetCursor(final RestoreIndicesArgs args) {
    final boolean hasCreatedOn = args.lastCreatedOn != null;
    final boolean hasUrn = args.lastUrn != null && !args.lastUrn.isEmpty();
    final boolean hasAspect = args.lastAspect != null && !args.lastAspect.isEmpty();
    if (!args.orderByCreatedOn) {
      return hasCreatedOn
          ? Optional.of(
              String.format(
                  "%s requires %s=true.",
                  RestoreIndices.LAST_CREATED_ON_ARG_NAME,
                  RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME))
          : Optional.empty();
    }
    if (hasCreatedOn == hasUrn && hasUrn == hasAspect) {
      return Optional.empty();
    }
    return Optional.of(
        String.format(
            "%s requires %s, %s and %s together, or none of them.",
            RestoreIndices.ORDER_BY_CREATED_ON_ARG_NAME,
            RestoreIndices.LAST_CREATED_ON_ARG_NAME,
            RestoreIndices.LAST_URN_ARG_NAME,
            RestoreIndices.LAST_ASPECT_ARG_NAME));
  }

  private static Timestamp parseLastCreatedOn(final String raw) {
    try {
      return Timestamp.from(Instant.parse(raw));
    } catch (DateTimeParseException e) {
      return Timestamp.from(Instant.ofEpochMilli(Long.parseLong(raw)));
    }
  }

  private int getInt(
      final Map<String, Optional<String>> parsedArgs, int defaultVal, String argKey) {
    int result = defaultVal;
    if (containsKey(parsedArgs, argKey)) {
      result = Integer.parseInt(parsedArgs.get(argKey).get());
    }
    return result;
  }
}
