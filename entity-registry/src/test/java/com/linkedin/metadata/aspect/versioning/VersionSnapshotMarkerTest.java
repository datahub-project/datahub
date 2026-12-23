package com.linkedin.metadata.aspect.versioning;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import java.util.Map;
import java.util.Optional;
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

    assertTrue(VersionSnapshotMarker.isSnapshotEvent(SNAPSHOT, marked, null));
    // A delete event carries the marker only on the previous side.
    assertTrue(VersionSnapshotMarker.isSnapshotEvent(SNAPSHOT, plain, marked));
    assertTrue(VersionSnapshotMarker.isSnapshotEvent(SNAPSHOT, null, marked));
    assertFalse(VersionSnapshotMarker.isSnapshotEvent(SNAPSHOT, plain, plain));
    assertFalse(VersionSnapshotMarker.isSnapshotEvent(SNAPSHOT, null, null));
    // A marker copied onto another entity's item (HEAD's isLatest patch) is not a snapshot event.
    assertFalse(VersionSnapshotMarker.isSnapshotEvent(HEAD, marked, marked));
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
  public void testHasHeadLabelReadsTheLabel() {
    assertTrue(VersionSnapshotMarker.hasHeadLabel(labelled("HEAD")));
    assertFalse(VersionSnapshotMarker.hasHeadLabel(labelled("2")));
    assertFalse(VersionSnapshotMarker.hasHeadLabel(new VersionProperties()));
    assertFalse(VersionSnapshotMarker.hasHeadLabel(null));
  }

  @Test
  public void testIsHeadReadsTheSet() {
    Urn head = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.orders,PROD)");
    Urn other = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.other,PROD)");
    VersionSetProperties set = new VersionSetProperties().setHead(head);

    assertTrue(VersionSnapshotMarker.isHead(head, set));
    assertFalse(VersionSnapshotMarker.isHead(other, set));
    assertFalse(VersionSnapshotMarker.isHead(head, new VersionSetProperties()));
    assertFalse(VersionSnapshotMarker.isHead(head, null));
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

  @Test
  public void testIsSnapshotReadsTheKeyRowMarker() {
    OperationFingerprint ctx = mock(OperationFingerprint.class);
    AspectRetriever retriever = retrieverWithDatasetSpec();
    SystemAspect markedKey = mock(SystemAspect.class);
    when(markedKey.getSystemMetadata())
        .thenReturn(VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT));
    when(retriever.getLatestSystemAspect(ctx, SNAPSHOT, "datasetKey")).thenReturn(markedKey);
    Urn liveWithTilde = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~live,PROD)");
    SystemAspect plainKey = mock(SystemAspect.class);
    when(plainKey.getSystemMetadata()).thenReturn(new SystemMetadata());
    when(retriever.getLatestSystemAspect(ctx, liveWithTilde, "datasetKey")).thenReturn(plainKey);

    assertTrue(VersionSnapshotMarker.isSnapshot(ctx, retriever, SNAPSHOT));
    assertFalse(VersionSnapshotMarker.isSnapshot(ctx, retriever, liveWithTilde));
  }

  @Test
  public void testIsSnapshotSkipsTheReadForUrnsFailingThePreFilter() {
    OperationFingerprint ctx = mock(OperationFingerprint.class);
    AspectRetriever retriever = retrieverWithDatasetSpec();

    assertFalse(VersionSnapshotMarker.isSnapshot(ctx, retriever, HEAD));
    verify(retriever, never()).getLatestSystemAspect(any(), any(), anyString());
  }

  private static AspectRetriever retrieverWithDatasetSpec() {
    EntitySpec spec = mock(EntitySpec.class);
    when(spec.hasAspect("versionProperties")).thenReturn(true);
    when(spec.getKeyAspectName()).thenReturn("datasetKey");
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.findEntitySpec("dataset")).thenReturn(Optional.of(spec));
    when(registry.getEntitySpec("dataset")).thenReturn(spec);
    AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getEntityRegistry()).thenReturn(registry);
    return retriever;
  }
}
