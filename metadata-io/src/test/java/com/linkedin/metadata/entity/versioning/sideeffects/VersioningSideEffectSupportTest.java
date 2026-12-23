package com.linkedin.metadata.entity.versioning.sideeffects;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.mxe.SystemMetadata;
import java.util.Map;
import org.testng.annotations.Test;

public class VersioningSideEffectSupportTest {
  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,snapshot,PROD)");
  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,head,PROD)");

  private static ChangeMCP snapshotTrigger() {
    final SystemMetadata systemMetadata = new SystemMetadata().setRunId("run");
    VersionSnapshotMarker.mark(systemMetadata, SNAPSHOT);
    final StringMap properties = new StringMap(systemMetadata.getProperties());
    properties.put(VersionSnapshotMarker.NAMING_HINT_KEY, "name");
    systemMetadata.setProperties(properties);
    final ChangeMCP trigger = mock(ChangeMCP.class);
    when(trigger.getUrn()).thenReturn(SNAPSHOT);
    when(trigger.getSystemMetadata()).thenReturn(systemMetadata);
    return trigger;
  }

  @Test
  public void testWriteToAnotherUrnDoesNotCarryTheTriggersMarkerOrNamingHint() {
    final SystemMetadata forHead =
        VersioningSideEffectSupport.systemMetadataFor(
            HEAD, new VersionProperties(), snapshotTrigger());

    assertFalse(VersionSnapshotMarker.hasMarker(forHead));
    assertFalse(forHead.getProperties().containsKey(VersionSnapshotMarker.NAMING_HINT_KEY));
    assertEquals(forHead.getRunId(), "run");
  }

  @Test
  public void testSnapshotTargetIsMarkedWithItsOwnUrn() {
    final ChangeMCP trigger = snapshotTrigger();
    final Urn otherSnapshot =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,snapshot2,PROD)");

    final SystemMetadata forOther =
        VersioningSideEffectSupport.systemMetadataFor(
            otherSnapshot, new VersionProperties().setIsSnapshot(true), trigger);

    assertTrue(VersionSnapshotMarker.isSnapshotWrite(otherSnapshot, forOther));
    assertFalse(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, forOther));
    assertTrue(
        VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, trigger.getSystemMetadata()),
        "the trigger's own metadata is left untouched");
    assertEquals(
        trigger.getSystemMetadata().getProperties().get(VersionSnapshotMarker.NAMING_HINT_KEY),
        "name");
    assertEquals(Map.copyOf(forOther.getProperties()).size(), 1);
  }

  @Test
  public void testSnapshotWrittenFromItsOwnStatusChangeIsMarked() {
    final SystemMetadata statusMetadata = new SystemMetadata().setRunId("run");
    final ChangeMCP statusTrigger = mock(ChangeMCP.class);
    when(statusTrigger.getUrn()).thenReturn(SNAPSHOT);
    when(statusTrigger.getSystemMetadata()).thenReturn(statusMetadata);

    final SystemMetadata forSnapshot =
        VersioningSideEffectSupport.systemMetadataFor(
            SNAPSHOT, new VersionProperties().setIsSnapshot(true), statusTrigger);

    assertTrue(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, forSnapshot));
    assertEquals(forSnapshot.getRunId(), "run");
    assertFalse(VersionSnapshotMarker.hasMarker(statusMetadata));
  }
}
