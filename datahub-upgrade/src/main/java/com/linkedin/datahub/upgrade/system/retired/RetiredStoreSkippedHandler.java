package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.SKIP_REASON;
import static com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.detail;

import javax.annotation.Nonnull;

/**
 * Stands in for a store this cleanup can't delete from, such as graph edges kept in a graph backend
 * other than Elasticsearch/OpenSearch or Neo4j. It records why the store was left, under {@code
 * <store>.skipReason}, and doesn't fail the tombstone.
 */
public class RetiredStoreSkippedHandler implements RetiredTombstoneHandler {

  private final String id;
  private final String store;
  private final String reason;

  public RetiredStoreSkippedHandler(
      @Nonnull final String id, @Nonnull final String store, @Nonnull final String reason) {
    this.id = id;
    this.store = store;
    this.reason = reason;
  }

  @Nonnull
  @Override
  public String id() {
    return id;
  }

  @Override
  public void handle(@Nonnull final RetiredTombstoneRun run) {
    run.report(detail(store, SKIP_REASON), reason);
  }
}
