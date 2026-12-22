package com.linkedin.metadata.entity.versioning.snapshot;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionSnapshotMarkersTest {

  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");
  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");
  private static final Urn TILDE_BUT_LIVE =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~x,PROD)");
  private static final Urn NOT_SNAPSHOTTABLE_TYPE = UrnUtils.getUrn("urn:li:corpuser:a~b");
  private static final Urn COPY_OF_SNAPSHOT_COLUMN =
      UrnUtils.getUrn(
          "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD),col_a)");
  private static final Urn LIVE_COLUMN =
      UrnUtils.getUrn(
          "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD),col~a)");
  private static final String KEY_ASPECT = "datasetKey";

  private OperationContext ctx;
  private AspectRetriever aspectRetriever;

  @BeforeMethod
  public void setup() {
    VersionSnapshotMarkers.clearCache();
    ctx = mock(OperationContext.class);
    aspectRetriever = mock(AspectRetriever.class);
    EntityRegistry registry = mock(EntityRegistry.class);
    EntitySpec datasetSpec = mock(EntitySpec.class);
    when(datasetSpec.hasAspect("versionProperties")).thenReturn(true);
    when(datasetSpec.getKeyAspectName()).thenReturn(KEY_ASPECT);
    EntitySpec userSpec = mock(EntitySpec.class);
    when(registry.findEntitySpec("dataset")).thenReturn(Optional.of(datasetSpec));
    when(registry.findEntitySpec("corpuser")).thenReturn(Optional.of(userSpec));
    when(registry.getEntitySpec("dataset")).thenReturn(datasetSpec);
    when(ctx.getEntityRegistry()).thenReturn(registry);
    when(ctx.withReadPreference(ReadPreference.PRIMARY)).thenReturn(ctx);
    when(ctx.getAspectRetriever()).thenReturn(aspectRetriever);
  }

  @AfterMethod
  public void cleanup() {
    VersionSnapshotMarkers.clearCache();
  }

  private void storeKeyRow(Urn urn, SystemMetadata systemMetadata) {
    SystemAspect key = mock(SystemAspect.class);
    when(key.getSystemMetadata()).thenReturn(systemMetadata);
    when(aspectRetriever.getLatestSystemAspects(any(), any()))
        .thenReturn(Map.of(urn, Map.of(KEY_ASPECT, key)));
  }

  @Test
  public void testPreFilterSkipsStorageForUrnsThatCannotBeSnapshots() {
    Set<Urn> result =
        VersionSnapshotMarkers.snapshotsAmong(ctx, Set.of(HEAD, NOT_SNAPSHOTTABLE_TYPE));

    assertTrue(result.isEmpty());
    verify(aspectRetriever, never()).getLatestSystemAspects(any(), any());
  }

  @Test
  public void testMarkerOnKeyRowDecidesNotTheTilde() {
    storeKeyRow(TILDE_BUT_LIVE, new SystemMetadata());

    assertFalse(VersionSnapshotMarkers.isSnapshot(ctx, TILDE_BUT_LIVE));

    storeKeyRow(
        SNAPSHOT,
        VersionSnapshotMarker.copyFrom(
            VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT), new SystemMetadata()));
    assertTrue(VersionSnapshotMarkers.isSnapshot(ctx, SNAPSHOT));
  }

  @Test
  public void testMarkerNamingAnotherUrnIsNotTrusted() {
    SystemMetadata forged = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    forged.getProperties().put(VersionSnapshotMarker.HEAD_KEY, HEAD.toString());
    storeKeyRow(TILDE_BUT_LIVE, forged);

    assertFalse(VersionSnapshotMarkers.isSnapshot(ctx, TILDE_BUT_LIVE));
    assertEquals(VersionSnapshotMarkers.headOf(ctx, TILDE_BUT_LIVE), Optional.empty());
  }

  @Test
  public void testPositiveResultsAreCachedNegativeAreNot() {
    SystemMetadata marked = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    marked.getProperties().put(VersionSnapshotMarker.HEAD_KEY, HEAD.toString());
    storeKeyRow(SNAPSHOT, marked);

    assertTrue(VersionSnapshotMarkers.isSnapshot(ctx, SNAPSHOT));
    assertTrue(VersionSnapshotMarkers.isSnapshot(ctx, SNAPSHOT));
    verify(aspectRetriever, times(1)).getLatestSystemAspects(any(), any());
    assertEquals(VersionSnapshotMarkers.headOf(ctx, SNAPSHOT), Optional.of(HEAD));

    // A negative answer is re-read next time: the snapshot may have been created in between.
    storeKeyRow(TILDE_BUT_LIVE, new SystemMetadata());
    assertFalse(VersionSnapshotMarkers.isSnapshot(ctx, TILDE_BUT_LIVE));
    assertFalse(VersionSnapshotMarkers.isSnapshot(ctx, TILDE_BUT_LIVE));
    verify(aspectRetriever, times(3)).getLatestSystemAspects(any(), any());
  }

  @Test
  public void testForgetEvictsHardDeletedSnapshot() {
    VersionSnapshotMarkers.remember(SNAPSHOT, HEAD);
    assertTrue(VersionSnapshotMarkers.isSnapshot(ctx, SNAPSHOT));

    VersionSnapshotMarkers.forget(SNAPSHOT);
    when(aspectRetriever.getLatestSystemAspects(any(), any())).thenReturn(Map.of());

    assertFalse(VersionSnapshotMarkers.isSnapshot(ctx, SNAPSHOT));
  }

  @Test
  public void testSchemaFieldIsCandidateOnlyWhenItsParentIsASnapshotUrn() {
    EntityRegistry registry = ctx.getEntityRegistry();

    assertTrue(VersionSnapshotMarker.mightBeSnapshot(registry, COPY_OF_SNAPSHOT_COLUMN));
    // A "~" in the column name alone does not make a live column a candidate.
    assertFalse(VersionSnapshotMarker.mightBeSnapshot(registry, LIVE_COLUMN));
    assertFalse(VersionSnapshotMarker.mightBeSnapshot(registry, NOT_SNAPSHOTTABLE_TYPE));
  }

  @Test
  public void testOneStorageReadPerEntityTypeAndDropSnapshots() {
    Urn second = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.u~1,PROD)");
    SystemAspect markedKey = mock(SystemAspect.class);
    when(markedKey.getSystemMetadata())
        .thenReturn(VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT));
    SystemAspect liveKey = mock(SystemAspect.class);
    when(liveKey.getSystemMetadata()).thenReturn(new SystemMetadata());
    when(aspectRetriever.getLatestSystemAspects(any(), any()))
        .thenReturn(
            Map.of(SNAPSHOT, Map.of(KEY_ASPECT, markedKey), second, Map.of(KEY_ASPECT, liveKey)));

    Set<Urn> kept = VersionSnapshotMarkers.dropSnapshots(ctx, Set.of(HEAD, SNAPSHOT, second));

    assertEquals(kept, Set.of(HEAD, second));
    verify(aspectRetriever, times(1)).getLatestSystemAspects(any(), any());
  }

  @Test
  public void testStampChangeLogMarksAReplayForASnapshotWithItsOwnUrnAndHead() {
    SystemMetadata keyRow = VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT);
    keyRow.getProperties().put(VersionSnapshotMarker.HEAD_KEY, HEAD.toString());
    storeKeyRow(SNAPSHOT, keyRow);
    MetadataChangeLog replay = new MetadataChangeLog().setSystemMetadata(new SystemMetadata());

    VersionSnapshotMarkers.stampChangeLog(ctx, SNAPSHOT, replay);

    assertTrue(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, replay.getSystemMetadata()));
    assertEquals(VersionSnapshotMarker.headOf(replay.getSystemMetadata()), HEAD);
  }

  @Test
  public void testStampChangeLogLeavesLiveEntitiesAlone() {
    storeKeyRow(TILDE_BUT_LIVE, new SystemMetadata());
    MetadataChangeLog liveTilde = new MetadataChangeLog();
    MetadataChangeLog noTilde = new MetadataChangeLog();

    VersionSnapshotMarkers.stampChangeLog(ctx, TILDE_BUT_LIVE, liveTilde);
    VersionSnapshotMarkers.stampChangeLog(ctx, HEAD, noTilde);

    assertFalse(liveTilde.hasSystemMetadata());
    assertFalse(noTilde.hasSystemMetadata());
    // Only the "~" URN is read; the other fails the pre-filter.
    verify(aspectRetriever, times(1)).getLatestSystemAspects(any(), any());
  }
}
