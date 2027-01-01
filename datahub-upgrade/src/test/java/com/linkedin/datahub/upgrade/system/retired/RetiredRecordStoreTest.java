package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.LoggerFactory;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredRecordStoreTest {

  private Logger logger;
  private ListAppender<ILoggingEvent> appender;

  @BeforeMethod
  public void captureWarnings() {
    logger = (Logger) LoggerFactory.getLogger(RetiredRecordStore.class);
    appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
  }

  @AfterMethod
  public void stopCapturing() {
    logger.detachAppender(appender);
  }

  @Test
  public void testReadsEachStoresCountsLevelReasonsAndSamples() {
    Map<String, String> record = new LinkedHashMap<>();
    record.put("status", "SKIPPED");
    record.put("reportOnly", "false");
    record.put("count.policies.found", "2");
    record.put("count.policies.failed", "0");
    record.put("policies.level", "STOP");
    record.put("policies.fix", "Settings > Permissions > Policies");
    record.put("policies.sample.1", "urn:li:dataHubPolicy:b");
    record.put("policies.sample.0", "urn:li:dataHubPolicy:a");
    record.put("policies.sample.0.field", "resources.filter TYPE EQUALS constraint");
    record.put("graphEdges.skipReason", "not on Elasticsearch");
    record.put("savedViews.error", "IllegalStateException: down");
    record.put("savedViews.sample.0.usedBy", "urn:li:corpuser:x");
    record.put("count.rows.deleted", "120");

    List<RetiredRecordStore> stores = RetiredRecordStore.readAll(record, "constraint");

    assertEquals(
        stores.stream().map(RetiredRecordStore::store).toList(),
        List.of("policies", "graphEdges", "savedViews", "rows"));
    RetiredRecordStore policies = stores.get(0);
    assertEquals(policies.counts(), Map.of(Outcome.FOUND, 2L, Outcome.FAILED, 0L));
    assertEquals(policies.level(), "STOP");
    assertEquals(policies.fix(), "Settings > Permissions > Policies");
    assertEquals(
        policies.samples(),
        List.of(
            new RetiredReferenceFindings.Sample(
                "urn:li:dataHubPolicy:a", "resources.filter TYPE EQUALS constraint"),
            new RetiredReferenceFindings.Sample("urn:li:dataHubPolicy:b", null)));
    assertEquals(stores.get(1).skipReason(), "not on Elasticsearch");
    assertTrue(stores.get(1).counts().isEmpty());
    assertEquals(stores.get(2).error(), "IllegalStateException: down");
    assertTrue(stores.get(2).samples().isEmpty(), "usedBy alone is not a sample");
    assertNull(stores.get(3).level());
    assertEquals(stores.get(3).counts(), Map.of(Outcome.DELETED, 120L));
    assertTrue(appender.list.isEmpty());
  }

  @Test
  public void testIgnoresBadCountKeysAndValuesWithAWarning() {
    Map<String, String> record = new LinkedHashMap<>();
    record.put("count.rows.found", "7");
    record.put("count.rows", "1");
    record.put("count.rows.found.extra", "1");
    record.put("count.Rows.found", "1");
    record.put("count.rows.removed", "1");
    record.put("count.indices.found", "-1");
    record.put("count.indices.deleted", "12 indices");
    record.put("count.indices.skipped", "99999999999999999999");
    record.put("count.indices.failed", "");

    List<RetiredRecordStore> stores = RetiredRecordStore.readAll(record, "constraint");

    assertEquals(stores.size(), 1);
    assertEquals(stores.get(0).store(), "rows");
    assertEquals(stores.get(0).counts(), Map.of(Outcome.FOUND, 7L));
    assertEquals(appender.list.size(), 8);
    assertTrue(appender.list.stream().allMatch(event -> event.getLevel() == Level.WARN));
  }

  @Test
  public void testFoundNothingIgnoresOnlyWhatWasLeftOnPurpose() {
    assertTrue(RetiredRecordStore.foundNothing(List.of()));
    assertTrue(
        RetiredRecordStore.foundNothing(
            stores(Map.of("count.rows.found", "0", "count.rows.skipped", "4"))));
    assertFalse(RetiredRecordStore.foundNothing(stores(Map.of("count.rows.deleted", "2"))));
    assertFalse(RetiredRecordStore.foundNothing(stores(Map.of("count.indices.failed", "1"))));
  }

  @Test
  public void testFoundNothingIgnoresWhatSupportStoresFound() {
    assertTrue(
        RetiredRecordStore.foundNothing(
            stores(
                Map.of("count.actionWorkflows.found", "4", "actionWorkflows.level", "SUPPORT"))));
    assertFalse(
        RetiredRecordStore.foundNothing(
            stores(
                Map.of("count.actionWorkflows.failed", "1", "actionWorkflows.level", "SUPPORT"))));
    assertFalse(
        RetiredRecordStore.foundNothing(
            stores(Map.of("count.views.found", "2", "views.level", "STOP"))));
  }

  @Test
  public void testBlockersCountOnlyWhatStopStoresFound() {
    Map<String, String> record = new LinkedHashMap<>();
    record.put("count.views.found", "2");
    record.put("views.level", "STOP");
    record.put("count.actionWorkflows.found", "4");
    record.put("actionWorkflows.level", "SUPPORT");
    record.put("count.forms.found", "3");
    record.put("forms.level", "WARN");
    record.put("count.edges.found", "50");
    record.put("edges.level", "DELETE");
    record.put("count.rows.found", "9");

    // The cleanup removes what the Warn store found, deletes what the Delete store found and only
    // reports what the Support store found.
    assertEquals(RetiredRecordStore.blockers(stores(record)), 2L);
  }

  private static List<RetiredRecordStore> stores(Map<String, String> record) {
    return RetiredRecordStore.readAll(record, "constraint");
  }
}
