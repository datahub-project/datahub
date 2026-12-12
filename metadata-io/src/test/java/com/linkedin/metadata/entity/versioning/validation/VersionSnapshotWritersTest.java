package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Map;
import org.testng.annotations.Test;

public class VersionSnapshotWritersTest {

  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");

  @Test
  public void testMarkExemptReturnsNewContextAndLeavesOriginalUntouched() {
    OperationContext original = TestOperationContexts.systemContextNoSearchAuthorization();

    OperationContext exempt = VersionSnapshotWriters.markExempt(original, "writerA");

    assertEquals(VersionSnapshotWriters.exemptWriter(exempt), "writerA");
    assertTrue(VersionSnapshotWriters.isExempt(exempt));
    assertFalse(VersionSnapshotWriters.isExempt(original));
  }

  @Test
  public void testSystemUpdateWriteNeedsSystemActorMarkedKeyRowAndSystemUpdateSource() {
    SystemMetadata markedKey = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    OperationFingerprint system = mock(OperationFingerprint.class);
    when(system.isSystemAuth()).thenReturn(true);
    OperationFingerprint user = mock(OperationFingerprint.class);
    when(user.isSystemAuth()).thenReturn(false);

    BatchItem systemUpdateItem = itemWithSource(SYSTEM_UPDATE_SOURCE);
    BatchItem otherSourceItem = itemWithSource("ui");

    assertTrue(
        VersionSnapshotWriters.isSystemUpdateWriteToSnapshot(system, systemUpdateItem, markedKey));
    assertFalse(
        VersionSnapshotWriters.isSystemUpdateWriteToSnapshot(user, systemUpdateItem, markedKey));
    assertFalse(
        VersionSnapshotWriters.isSystemUpdateWriteToSnapshot(
            system, systemUpdateItem, new SystemMetadata()));
    assertFalse(
        VersionSnapshotWriters.isSystemUpdateWriteToSnapshot(system, otherSourceItem, markedKey));
  }

  @Test
  public void testSystemUpdateNeedsSystemActorAndSystemUpdateSource() {
    OperationFingerprint system = mock(OperationFingerprint.class);
    when(system.isSystemAuth()).thenReturn(true);
    OperationFingerprint user = mock(OperationFingerprint.class);
    when(user.isSystemAuth()).thenReturn(false);

    assertTrue(VersionSnapshotWriters.isSystemUpdate(system, itemWithSource(SYSTEM_UPDATE_SOURCE)));
    assertFalse(VersionSnapshotWriters.isSystemUpdate(user, itemWithSource(SYSTEM_UPDATE_SOURCE)));
    assertFalse(VersionSnapshotWriters.isSystemUpdate(system, itemWithSource("ui")));
  }

  private static BatchItem itemWithSource(String source) {
    SystemMetadata sm = new SystemMetadata();
    sm.setProperties(new StringMap(Map.of(APP_SOURCE, source)));
    BatchItem item = mock(BatchItem.class);
    when(item.getSystemMetadata()).thenReturn(sm);
    return item;
  }
}
