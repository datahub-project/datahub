package com.linkedin.metadata.queue;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;

/** STUCK_AHEAD: committed consumer offset is ahead of the message log for one grid cell. */
@Value
@Builder(toBuilder = true)
public class PartitionOffsetSkew {
  @Nonnull String consumerGroup;
  long topicId;
  @Nullable String topicName;
  int partitionId;
  long committedOffset;
  long maxSeq;
  long aheadBy;

  /**
   * How far {@code committedOffset} is past the log, or 0 when the consumer is not stuck. An empty
   * log ({@code maxSeq} 0) is not a skew: retention can drop every message of a quiet partition,
   * and the next enqueue continues after the committed offset.
   */
  public static long aheadBy(long committedOffset, long maxSeq) {
    return maxSeq <= 0 ? 0L : Math.max(0L, committedOffset - maxSeq);
  }
}
