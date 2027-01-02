package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.data.template.StringArray;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.upgrade.RetiredCleanupReport;
import com.linkedin.upgrade.RetiredCleanupStatus;
import com.linkedin.upgrade.RetiredCleanupStoreReport;
import com.linkedin.upgrade.RetiredCleanupStoreReportArray;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Builds the typed {@link RetiredCleanupReport} of one tombstone from the record its run wrote. The
 * record is the source: the step saves the report next to it, and logs and counts it.
 */
final class RetiredCleanupReports {

  private RetiredCleanupReports() {}

  /**
   * @param record the tombstone's record, once the step has written its status and cleanup status
   * @param stores the stores {@link RetiredRecordStore#readAll} read from {@code record}
   */
  @Nonnull
  static RetiredCleanupReport of(
      @Nonnull final RetiredTombstone tombstone,
      @Nonnull final Map<String, String> record,
      @Nonnull final List<RetiredRecordStore> stores,
      final boolean reportOnly) {
    final RetiredCleanupReport report =
        new RetiredCleanupReport()
            .setTombstone(tombstone.key())
            .setStatus(
                RetiredCleanupStatus.valueOf(
                    record.get(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY)))
            .setRunResult(record.get(DeleteRetiredEntitiesStep.STATUS_KEY))
            .setReportOnly(reportOnly)
            .setOrigins(new StringArray(tombstone.origins()))
            .setNeedsAdmin(RetiredRecordStore.found(stores, RetiredReferenceLookup.Level.STOP))
            .setNeedsSupport(RetiredRecordStore.found(stores, RetiredReferenceLookup.Level.SUPPORT))
            .setLeftToExpire(skipped(stores, UsageTopUserReferenceLookup.ID))
            .setStores(storeReports(stores));
    setIfPresent(record.get(DeleteRetiredEntitiesStep.RELEASE_KEY), report::setRelease);
    setIfPresent(
        record.get(DeleteRetiredEntitiesStep.CAME_FROM_RELEASE_KEY), report::setCameFromRelease);
    setIfPresent(
        record.get(DeleteRetiredEntitiesStep.DELETE_AFTER_RELEASE_KEY),
        report::setDeleteAfterRelease);
    setIfPresent(
        record.get(DeleteRetiredEntitiesStep.NOT_DELETED_REASON_KEY), report::setNotDeletedReason);
    setIfPresent(record.get(DeleteRetiredEntitiesStep.REASON_KEY), report::setReason);
    setIfPresent(record.get(DeleteRetiredEntitiesStep.ERROR_KEY), report::setError);
    return report;
  }

  @Nonnull
  private static RetiredCleanupStoreReportArray storeReports(
      @Nonnull final List<RetiredRecordStore> stores) {
    final RetiredCleanupStoreReportArray reports = new RetiredCleanupStoreReportArray();
    for (RetiredRecordStore store : stores) {
      final RetiredCleanupStoreReport report =
          new RetiredCleanupStoreReport()
              .setStore(store.store())
              .setFound(count(store, Outcome.FOUND))
              .setDeleted(count(store, Outcome.DELETED))
              .setSkipped(count(store, Outcome.SKIPPED))
              .setFailed(count(store, Outcome.FAILED));
      setIfPresent(store.level(), report::setLevel);
      setIfPresent(store.fix(), report::setFix);
      setIfPresent(store.skipReason(), report::setSkipReason);
      setIfPresent(store.error(), report::setError);
      reports.add(report);
    }
    return reports;
  }

  private static long skipped(
      @Nonnull final List<RetiredRecordStore> stores, @Nonnull final String storeName) {
    return stores.stream()
        .filter(store -> store.store().equals(storeName))
        .mapToLong(store -> count(store, Outcome.SKIPPED))
        .sum();
  }

  private static long count(
      @Nonnull final RetiredRecordStore store, @Nonnull final Outcome outcome) {
    return store.counts().getOrDefault(outcome, 0L);
  }

  private static void setIfPresent(
      @Nullable final String value, @Nonnull final Consumer<String> setter) {
    if (value != null) {
      setter.accept(value);
    }
  }
}
