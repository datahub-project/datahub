package com.linkedin.metadata.entity.versioning.sideeffects;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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

  @Test
  public void testHighestSortIdSkipsUnconfirmedAndNonConformingHits() {
    final Urn set = VersionSetFixture.versionSet("orders");
    final Urn other = VersionSetFixture.versionSet("other");
    final VersionSetFixture fixture = new VersionSetFixture();
    final List<Urn> indexed = new ArrayList<>();
    // Page 1: hits the primary store doesn't confirm (moved away, or unversioned), and a member
    // whose sortId isn't in the 8-letter form (it sorts first in the index).
    final Urn beta = VersionSetFixture.dataset("beta");
    fixture.stored(beta, VersionSetFixture.version(set, "beta"), new Status().setRemoved(true));
    indexed.add(beta);
    for (int i = 0; i < VersioningSideEffectSupport.FIND_LATEST_PAGE_SIZE - 1; i++) {
      final Urn ghost = VersionSetFixture.dataset("ghost" + i);
      if (i % 2 == 0) {
        fixture.stored(ghost, VersionSetFixture.version(other, "ZZZZZZZZ"));
      }
      indexed.add(ghost);
    }
    // Page 2: the highest real member. Its stored sortId wins over whatever the index holds.
    final Urn v2 = VersionSetFixture.dataset("v2");
    fixture.stored(v2, VersionSetFixture.version(set, "AAAAAAAB"));
    indexed.add(v2);
    fixture.indexed(set, indexed.toArray(new Urn[0]));

    final Optional<String> highest =
        VersioningSideEffectSupport.highestSortId(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            set,
            "dataset",
            fixture.context());

    assertEquals(highest, Optional.of("AAAAAAAB"));
    assertEquals(fixture.scrolls(), 2);
    assertEquals(fixture.reads(STATUS_ASPECT_NAME), List.of(), "no status or stage reads");
  }

  @Test
  public void testHighestSortIdOfAnEmptySetIsEmpty() {
    final Urn set = VersionSetFixture.versionSet("empty");
    final VersionSetFixture fixture = new VersionSetFixture();

    assertEquals(
        VersioningSideEffectSupport.highestSortId(
            TestOperationContexts.systemContextNoSearchAuthorization(),
            set,
            "dataset",
            fixture.context()),
        Optional.empty());
  }
}
