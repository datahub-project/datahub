package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.upgrade.RetiredCleanupReport;
import com.linkedin.upgrade.RetiredCleanupStatus;
import com.linkedin.upgrade.RetiredCleanupStoreReport;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class RetiredCleanupReportsTest {

  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);

  @Test
  public void testReportCarriesTheRecordsStatusReleasesAndStores() {
    Map<String, String> record = new LinkedHashMap<>();
    record.put(DeleteRetiredEntitiesStep.STATUS_KEY, "SKIPPED");
    record.put(DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY, "NEEDS_ADMIN");
    record.put(DeleteRetiredEntitiesStep.RELEASE_KEY, "1.2");
    record.put(DeleteRetiredEntitiesStep.CAME_FROM_RELEASE_KEY, "1.1");
    record.put(DeleteRetiredEntitiesStep.DELETE_AFTER_RELEASE_KEY, "1.1");
    record.put(DeleteRetiredEntitiesStep.NOT_DELETED_REASON_KEY, "paused");
    record.put(DeleteRetiredEntitiesStep.REASON_KEY, "referenceLookups: references found");
    record.put(DeleteRetiredEntitiesStep.ERROR_KEY, "IllegalStateException: boom");
    record.put("count.savedViews.found", "5");
    record.put("savedViews.level", "STOP");
    record.put("savedViews.fix", "Settings > Views");
    record.put("count.supportOnly.found", "2");
    record.put("supportOnly.level", "SUPPORT");
    record.put("count.usageTopUsers.found", "4");
    record.put("count.usageTopUsers.skipped", "3");
    record.put("count.policies.failed", "1");
    record.put("policies.skipReason", "not on Elasticsearch");
    record.put("policies.error", "TimeoutException: search timed out");

    RetiredCleanupReport report = of(record, true);

    assertEquals(report.getTombstone(), "constraint");
    assertEquals(report.getStatus(), RetiredCleanupStatus.NEEDS_ADMIN);
    assertEquals(report.getRunResult(), "SKIPPED");
    assertTrue(report.isReportOnly());
    assertEquals(report.getRelease(), "1.2");
    assertEquals(report.getCameFromRelease(), "1.1");
    assertEquals(report.getDeleteAfterRelease(), "1.1");
    assertEquals(report.getNotDeletedReason(), "paused");
    assertEquals(report.getReason(), "referenceLookups: references found");
    assertEquals(report.getError(), "IllegalStateException: boom");
    assertEquals(report.getNeedsAdmin(), 5L);
    assertEquals(report.getNeedsSupport(), 2L);
    assertEquals(report.getLeftToExpire(), 3L);
    assertEquals(
        report.getStores().stream().map(RetiredCleanupStoreReport::getStore).toList(),
        List.of("savedViews", "supportOnly", "usageTopUsers", "policies"));
    RetiredCleanupStoreReport views = report.getStores().get(0);
    assertEquals(views.getLevel(), "STOP");
    assertEquals(views.getFix(), "Settings > Views");
    assertEquals(views.getFound(), 5L);
    assertEquals(views.getDeleted(), 0L);
    RetiredCleanupStoreReport policies = report.getStores().get(3);
    assertEquals(policies.getFailed(), 1L);
    assertEquals(policies.getSkipReason(), "not on Elasticsearch");
    assertEquals(policies.getError(), "TimeoutException: search timed out");
    assertFalse(policies.hasLevel());
  }

  @Test
  public void testFieldsTheRecordLacksStayUnset() {
    RetiredCleanupReport report =
        of(
            Map.of(
                DeleteRetiredEntitiesStep.STATUS_KEY,
                "DONE",
                DeleteRetiredEntitiesStep.CLEANUP_STATUS_KEY,
                "DELETED",
                "count.rows.deleted",
                "7"),
            false);

    assertEquals(report.getStatus(), RetiredCleanupStatus.DELETED);
    assertFalse(report.isReportOnly());
    assertFalse(report.hasRelease());
    assertFalse(report.hasNotDeletedReason());
    assertFalse(report.hasError());
    assertEquals(report.getNeedsAdmin(), 0L);
    assertEquals(report.getNeedsSupport(), 0L);
    assertEquals(report.getLeftToExpire(), 0L);
    assertEquals(report.getStores().get(0).getDeleted(), 7L);
  }

  private static RetiredCleanupReport of(Map<String, String> record, boolean reportOnly) {
    return RetiredCleanupReports.of(
        CONSTRAINT, record, RetiredRecordStore.readAll(record, CONSTRAINT.key()), reportOnly);
  }
}
