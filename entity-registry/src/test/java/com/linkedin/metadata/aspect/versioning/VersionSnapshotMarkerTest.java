package com.linkedin.metadata.aspect.versioning;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.mxe.SystemMetadata;
import java.util.Map;
import org.testng.annotations.Test;

public class VersionSnapshotMarkerTest {

  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");
  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");

  @Test
  public void testIsSnapshotWriteMatchesOnUrnNotJustKey() {
    SystemMetadata marked = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);

    assertTrue(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, marked));
    // Side effects copy system metadata onto items for the live entity; those are not snapshot
    // writes.
    assertFalse(VersionSnapshotMarker.isSnapshotWrite(HEAD, marked));
    assertFalse(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, new SystemMetadata()));
    assertFalse(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, null));
  }

  @Test
  public void testIsSnapshotEventSeesMarkerOnEitherSide() {
    SystemMetadata marked = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    SystemMetadata plain = new SystemMetadata();

    assertTrue(VersionSnapshotMarker.isSnapshotEvent(marked, null));
    // A delete event carries the marker only on the previous side.
    assertTrue(VersionSnapshotMarker.isSnapshotEvent(plain, marked));
    assertTrue(VersionSnapshotMarker.isSnapshotEvent(null, marked));
    assertFalse(VersionSnapshotMarker.isSnapshotEvent(plain, plain));
    assertFalse(VersionSnapshotMarker.isSnapshotEvent(null, null));
  }

  @Test
  public void testCopyFromCarriesMarkerAndHeadOnlyWhenKeyRowIsMarked() {
    SystemMetadata keyRow = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    keyRow.getProperties().put(VersionSnapshotMarker.HEAD_KEY, HEAD.toString());

    SystemMetadata target = VersionSnapshotMarker.copyFrom(keyRow, new SystemMetadata());
    assertTrue(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, target));
    assertEquals(VersionSnapshotMarker.headOf(target), HEAD);

    SystemMetadata untouched =
        VersionSnapshotMarker.copyFrom(new SystemMetadata(), new SystemMetadata());
    assertFalse(VersionSnapshotMarker.hasMarker(untouched));
  }

  @Test
  public void testStripRemovesMarkerAndHead() {
    SystemMetadata sm = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    sm.getProperties().put(VersionSnapshotMarker.HEAD_KEY, HEAD.toString());

    VersionSnapshotMarker.strip(sm);

    assertFalse(VersionSnapshotMarker.hasMarker(sm));
    assertNull(VersionSnapshotMarker.headOf(sm));
  }

  @Test
  public void testHeadOfUnparseableIsNull() {
    SystemMetadata sm = new SystemMetadata();
    sm.setProperties(new StringMap(Map.of(VersionSnapshotMarker.HEAD_KEY, "not a urn")));

    assertNull(VersionSnapshotMarker.headOf(sm));
  }

  @Test
  public void testIsHeadReadsTheLabel() {
    assertTrue(VersionSnapshotMarker.isHead(labelled("HEAD")));
    assertFalse(VersionSnapshotMarker.isHead(labelled("2")));
    assertFalse(VersionSnapshotMarker.isHead(new VersionProperties()));
    assertFalse(VersionSnapshotMarker.isHead(null));
  }

  @Test
  public void testReservedLabelsIgnoreCase() {
    assertTrue(VersionSnapshotMarker.isReservedLabel("head"));
    assertTrue(VersionSnapshotMarker.isReservedLabel("Latest"));
    assertFalse(VersionSnapshotMarker.isReservedLabel("1.2.0"));
  }

  private static VersionProperties labelled(String label) {
    return new VersionProperties().setVersion(new VersionTag().setVersionTag(label));
  }
}
