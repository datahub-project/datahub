package io.datahubproject.openlineage.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import lombok.Value;

/**
 * Body of a {@code /lineage/batch} response.
 *
 * <p>This package is the {@code modelPackage} the OpenAPI generator is configured with, and the
 * generated {@code LineageApi} imports this class by that name. It is written by hand because the
 * generator is configured to emit apis only, so a {@code $ref} in the spec resolves to a type that
 * has to exist here already.
 *
 * <p>Field names are the OpenLineage spec's own. They are snake_case, so a producer written against
 * the spec can read the outcome without a DataHub-shaped mapping.
 *
 * <p>Every failure this endpoint reports is about the event's own content: it could not be
 * converted, produced no metadata, or produced an aspect that failed validation. Resending the same
 * bytes fails the same way, so {@code retriable} is always false and {@code retriable} in the
 * summary is always zero. A failure that a resend could fix is a server fault, and those surface as
 * a 500 for the whole request rather than as a per-event entry.
 */
@Value
public class LineageBatchResult {
  public static final String STATUS_SUCCESS = "success";
  public static final String STATUS_PARTIAL_SUCCESS = "partial_success";
  public static final String STATUS_FAILURE = "failure";

  String status;
  Summary summary;

  @JsonProperty("failed_events")
  List<FailedEvent> failedEvents;

  /**
   * @param successful events whose metadata was handed to ingestion; every other event of the
   *     request must be in {@code failedEvents}
   */
  public static LineageBatchResult of(
      int received, int successful, List<FailedEvent> failedEvents) {
    int failed = failedEvents.size();
    if (successful + failed != received) {
      throw new IllegalStateException(
          "Batch accounting mismatch: "
              + received
              + " received, "
              + successful
              + " successful, "
              + failed
              + " failed");
    }
    int retriable = (int) failedEvents.stream().filter(FailedEvent::isRetriable).count();
    String status =
        failed == 0 ? STATUS_SUCCESS : successful == 0 ? STATUS_FAILURE : STATUS_PARTIAL_SUCCESS;
    return new LineageBatchResult(
        status,
        new Summary(received, successful, failed, retriable, failed - retriable),
        failedEvents);
  }

  @Value
  public static class Summary {
    int received;
    int successful;
    int failed;
    int retriable;

    @JsonProperty("non_retriable")
    int nonRetriable;
  }

  @Value
  public static class FailedEvent {
    /** Position in the request array, so the producer can identify the event it sent. */
    int index;

    String reason;
    boolean retriable;
  }
}
