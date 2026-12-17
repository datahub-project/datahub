package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

/**
 * The post-commit repair of a set's latest after a version's versionProperties are deleted (an
 * entity hard delete, an aspect delete, a hard rollback) or its "removed" status is deleted (a
 * restore). The repair only writes the set, always with If-Version-Match; the consumer's
 * VersionSetSideEffect writes the flags.
 */
public class VersionSetDeleteRepairTest {

  private static final Urn CHURN = VersionSetFixture.versionSet("churn");
  private static final Urn V1 = VersionSetFixture.dataset("churn-v1");
  private static final Urn V2 = VersionSetFixture.dataset("churn-v2");
  private static final Urn V3 = VersionSetFixture.dataset("churn-v3");

  private static Status removed() {
    return new Status().setRemoved(true);
  }

  /** v3 latest, hard-deleted already (its versionProperties are gone); the index still has it. */
  private static VersionSetFixture churnAfterV3Deleted() {
    return new VersionSetFixture()
        .stored(
            CHURN,
            VersionSetFixture.classicSet(V3).setCustomProperties(new StringMap(Map.of("a", "b"))))
        .stored(V2, VersionSetFixture.version(CHURN, "2", false))
        .stored(V1, VersionSetFixture.version(CHURN, "1", false))
        .indexed(CHURN, V3, V2, V1);
  }

  private static MCLItem versionPropertiesDeleted(Urn urn, VersionProperties removedVp) {
    return VersionSetFixture.deleteLog(
        urn, VERSION_PROPERTIES_ASPECT_NAME, removedVp, VersionSetFixture.runId("run-1"));
  }

  private static MCLItem statusDeleted(Urn urn, Status removedStatus) {
    return VersionSetFixture.deleteLog(
        urn, STATUS_ASPECT_NAME, removedStatus, VersionSetFixture.runId("run-1"));
  }

  private static MCPItem onlySetWrite(List<MCPItem> results, Urn set) {
    assertEquals(results.size(), 1, VersionSetFixture.describe(results));
    final MCPItem write = results.get(0);
    assertEquals(VersionSetFixture.setWrites(results, set).size(), 1);
    return write;
  }

  @Test
  public void testVersionPropertiesDeleted_latest_writesNextVisible() {
    final List<MCPItem> results =
        churnAfterV3Deleted()
            .postCommit(
                List.of(versionPropertiesDeleted(V3, VersionSetFixture.version(CHURN, "3", true))));

    final MCPItem write = onlySetWrite(results, CHURN);
    final VersionSetProperties written = write.getAspect(VersionSetProperties.class);
    assertEquals(written.getLatest(), V2);
    assertEquals(written.getCustomProperties().get("a"), "b");
    assertTrue(
        write.getHeader(HTTP_HEADER_IF_VERSION_MATCH).isPresent(),
        "the async repair is written only if the set is still the row it was computed from");
  }

  @Test
  public void testVersionPropertiesDeleted_nonLatest_noWrite() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(CHURN, VersionSetFixture.classicSet(V3))
            .stored(V3, VersionSetFixture.version(CHURN, "3", true))
            .stored(V2, VersionSetFixture.version(CHURN, "2", false))
            .indexed(CHURN, V3, V2, V1);

    assertTrue(
        fixture
            .postCommit(
                List.of(versionPropertiesDeleted(V1, VersionSetFixture.version(CHURN, "1", false))))
            .isEmpty());
  }

  @Test
  public void testSecondDeleteBeforeFirstRepair_repairsFromDanglingPointer() {
    // v3 was deleted and its repair has not landed; now v2 is deleted too.
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(CHURN, VersionSetFixture.classicSet(V3))
            .stored(V1, VersionSetFixture.version(CHURN, "1", false))
            .indexed(CHURN, V3, V2, V1);

    final List<MCPItem> results =
        fixture.postCommit(
            List.of(versionPropertiesDeleted(V2, VersionSetFixture.version(CHURN, "2", false))));

    assertEquals(
        onlySetWrite(results, CHURN).getAspect(VersionSetProperties.class).getLatest(), V1);
  }

  @Test
  public void testLastMemberDeleted_noWrite() {
    final VersionSetFixture fixture =
        new VersionSetFixture().stored(CHURN, VersionSetFixture.classicSet(V1)).indexed(CHURN, V1);

    assertTrue(
        fixture
            .postCommit(
                List.of(versionPropertiesDeleted(V1, VersionSetFixture.version(CHURN, "1", true))))
            .isEmpty());
  }

  @Test
  public void testLatestDeleted_noVisibleLeft_classic_pointsAtFirstHidden() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(CHURN, VersionSetFixture.classicSet(V3))
            .stored(V2, VersionSetFixture.version(CHURN, "2", false), removed())
            .stored(V1, VersionSetFixture.version(CHURN, "1", false), removed())
            .indexed(CHURN, V3, V2, V1);

    final List<MCPItem> results =
        fixture.postCommit(
            List.of(versionPropertiesDeleted(V3, VersionSetFixture.version(CHURN, "3", true))));

    assertEquals(
        onlySetWrite(results, CHURN).getAspect(VersionSetProperties.class).getLatest(), V2);
  }

  @Test
  public void testVersionPropertiesDeleted_setGone_noWrite() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(V2, VersionSetFixture.version(CHURN, "2", false))
            .indexed(CHURN, V2);

    assertTrue(
        fixture
            .postCommit(
                List.of(versionPropertiesDeleted(V3, VersionSetFixture.version(CHURN, "3", true))))
            .isEmpty());
  }

  @Test
  public void testStatusDeleted_restoredMember_promoted() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(CHURN, VersionSetFixture.classicSet(V2))
            .stored(V3, VersionSetFixture.version(CHURN, "3", false))
            .stored(V2, VersionSetFixture.version(CHURN, "2", true))
            .stored(V1, VersionSetFixture.version(CHURN, "1", false))
            .indexed(CHURN, V3, V2, V1);

    final List<MCPItem> results = fixture.postCommit(List.of(statusDeleted(V3, removed())));

    final MCPItem write = onlySetWrite(results, CHURN);
    assertEquals(write.getAspect(VersionSetProperties.class).getLatest(), V3);
    assertTrue(write.getHeader(HTTP_HEADER_IF_VERSION_MATCH).isPresent());
  }

  @Test
  public void testStatusDeleted_wasVisible_noWrite() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(CHURN, VersionSetFixture.classicSet(V3))
            .stored(V3, VersionSetFixture.version(CHURN, "3", true))
            .stored(V2, VersionSetFixture.version(CHURN, "2", false))
            .indexed(CHURN, V3, V2);

    assertTrue(fixture.postCommit(List.of(statusDeleted(V3, new Status()))).isEmpty());
    assertEquals(fixture.scrolls(), 0);
  }

  @Test
  public void testRepairComputationFailureIsLoggedAndCountedNotThrown() {
    final VersionSetFixture fixture = churnAfterV3Deleted().searchFails();
    final MetricUtils metricUtils = mock(MetricUtils.class);

    final List<MCPItem> results =
        fixture.postCommit(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            fixture.context(),
            metricUtils,
            List.of(versionPropertiesDeleted(V3, VersionSetFixture.version(CHURN, "3", true))));

    assertTrue(results.isEmpty());
    verify(metricUtils, times(1))
        .increment(
            any(Class.class), eq(VersioningSideEffectSupport.REPAIR_FAILED_METRIC), anyDouble());
  }

  @Test
  public void testRepairNotCountedWhenNothingFails() {
    final MetricUtils metricUtils = mock(MetricUtils.class);
    final VersionSetFixture fixture = churnAfterV3Deleted();
    fixture.postCommit(
        TestOperationContexts.systemContextNoSearchAuthorization(),
        fixture.context(),
        metricUtils,
        List.of(versionPropertiesDeleted(V3, VersionSetFixture.version(CHURN, "3", true))));
    verify(metricUtils, never())
        .increment(
            any(Class.class), eq(VersioningSideEffectSupport.REPAIR_FAILED_METRIC), anyDouble());
  }

  // ---------------------------------------------------------------------------
  // HEAD sets
  // ---------------------------------------------------------------------------

  private static final Urn ORDERS = VersionSetFixture.versionSet("orders");
  private static final Urn HEAD = VersionSetFixture.dataset("orders");
  private static final Urn S1 = VersionSetFixture.dataset("orders-s1");
  private static final Urn S2 = VersionSetFixture.dataset("orders-s2");

  private static VersionProperties snapshotVp(String label, String sortId, boolean latest) {
    return VersionSetFixture.snapshot(ORDERS, label, sortId).setIsLatest(latest);
  }

  private static VersionSetFixture orders(Urn latest) {
    return new VersionSetFixture()
        .stored(ORDERS, VersionSetFixture.headSet(HEAD, latest))
        .stored(HEAD, VersionSetFixture.head(ORDERS))
        .indexed(ORDERS, HEAD, S2, S1);
  }

  private static MCLItem snapshotVersionPropertiesDeleted(Urn snapshot, VersionProperties vp) {
    final SystemMetadata marked = VersionSetFixture.markedFor(snapshot);
    return VersionSetFixture.deleteLog(snapshot, VERSION_PROPERTIES_ASPECT_NAME, vp, marked);
  }

  @Test
  public void testHeadSet_latestSnapshotHardDeleted_nextSnapshotNotHead() {
    final VersionSetFixture fixture = orders(S2).stored(S1, snapshotVp("1", "B", false));

    final List<MCPItem> results =
        fixture.postCommit(
            List.of(snapshotVersionPropertiesDeleted(S2, snapshotVp("2", "C", true))));

    final MCPItem write = onlySetWrite(results, ORDERS);
    final VersionSetProperties written = write.getAspect(VersionSetProperties.class);
    assertEquals(written.getLatest(), S1);
    assertEquals(written.getHead(), HEAD);
    assertEquals(written.getUrnKeyField(), "name");
    assertTrue(write.getHeader(HTTP_HEADER_IF_VERSION_MATCH).isPresent());
  }

  @Test
  public void testHeadSet_lastSnapshotHardDeleted_latestNamesHead() {
    final VersionSetFixture fixture =
        new VersionSetFixture()
            .stored(ORDERS, VersionSetFixture.headSet(HEAD, S1))
            .stored(HEAD, VersionSetFixture.head(ORDERS))
            .indexed(ORDERS, HEAD, S1);

    final List<MCPItem> results =
        fixture.postCommit(
            List.of(snapshotVersionPropertiesDeleted(S1, snapshotVp("1", "B", true))));

    assertEquals(
        onlySetWrite(results, ORDERS).getAspect(VersionSetProperties.class).getLatest(), HEAD);
  }

  @Test
  public void testHeadSet_headHardDeleted_noWrite() {
    final VersionSetFixture fixture =
        orders(S2).stored(S2, snapshotVp("2", "C", true)).stored(S1, snapshotVp("1", "B", false));

    assertTrue(
        fixture
            .postCommit(
                List.of(
                    VersionSetFixture.deleteLog(
                        HEAD,
                        VERSION_PROPERTIES_ASPECT_NAME,
                        VersionSetFixture.head(ORDERS),
                        VersionSetFixture.runId("run-1"))))
            .isEmpty());
  }

  @Test
  public void testHeadSet_statusDeletedOnSnapshot_keepsPointer() {
    // The guard on HEAD sets refuses moving latest off a stored latest that still exists, so a
    // restore by deleting a snapshot's status proposes nothing; restore it with a status upsert.
    final VersionSetFixture fixture =
        orders(S1).stored(S2, snapshotVp("2", "C", false)).stored(S1, snapshotVp("1", "B", true));

    final List<MCPItem> results =
        fixture.postCommit(
            List.of(
                VersionSetFixture.deleteLog(
                    S2, STATUS_ASPECT_NAME, removed(), VersionSetFixture.markedFor(S2))));

    assertTrue(results.isEmpty(), VersionSetFixture.describe(results));
    assertEquals(fixture.scrolls(), 0);
  }
}
