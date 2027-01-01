package com.linkedin.metadata.queue;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;

/**
 * STUCK_AHEAD: committed consumer offset is ahead of the message log for one grid cell, or was and
 * has not been reset since.
 */
@Value
@Builder(toBuilder = true)
public class PartitionOffsetSkew {
  @Nonnull String consumerGroup;
  long topicId;
  @Nullable String topicName;
  int partitionId;
  long committedOffset;
  long maxSeq;

  /** 0 when new messages have caught up with the offset; the group skipped them. */
  long aheadBy;

  /** Newest message when the skew was recorded. Resetting the offset continues after it. */
  @Nullable Long resumeAfter;
}
