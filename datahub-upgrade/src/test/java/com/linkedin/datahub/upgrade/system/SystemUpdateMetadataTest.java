package com.linkedin.datahub.upgrade.system;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.SystemMetadata;
import org.testng.annotations.Test;

public class SystemUpdateMetadataTest {

  @Test
  public void freshCarriesSystemUpdateSource() {
    final SystemMetadata sm = SystemUpdateMetadata.fresh();
    assertEquals(sm.getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
    assertNotNull(sm.getRunId());
  }

  @Test
  public void fromStoredKeepsMarkerAndDoesNotMutateInput() {
    final SystemMetadata stored = new SystemMetadata();
    final StringMap props = new StringMap();
    props.put(VersionSnapshotMarker.SYSTEM_METADATA_KEY, "true");
    stored.setProperties(props);

    final SystemMetadata copy = SystemUpdateMetadata.fromStored(stored);

    assertEquals(copy.getProperties().get(VersionSnapshotMarker.SYSTEM_METADATA_KEY), "true");
    assertEquals(copy.getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
    assertTrue(!stored.getProperties().containsKey(APP_SOURCE));
  }

  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");
  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");

  private static SystemMetadata storedWithMarker(Urn markerUrn) {
    final StringMap props = new StringMap();
    props.put(VersionSnapshotMarker.SYSTEM_METADATA_KEY, markerUrn.toString());
    return new SystemMetadata().setRunId("r1").setProperties(props);
  }

  @Test
  public void restoredSnapshotRowKeepsOnlyItsMarkerKeysAndGetsSystemUpdateSource() {
    final SystemMetadata stored = storedWithMarker(SNAPSHOT);
    stored.getProperties().put(VersionSnapshotMarker.HEAD_KEY, HEAD.toString());
    stored.getProperties().put(VersionSnapshotMarker.NAMING_HINT_KEY, "name");
    // System-update rewrites leave isNoOp=true on unchanged rows; restore must not carry it.
    SystemMetadataUtils.setNoOp(stored, true);

    final SystemMetadata sm = SystemUpdateMetadata.forRestoredRow(SNAPSHOT, "status", stored);

    assertTrue(VersionSnapshotMarker.isSnapshotWrite(SNAPSHOT, sm));
    assertEquals(sm.getProperties().get(VersionSnapshotMarker.HEAD_KEY), HEAD.toString());
    assertEquals(sm.getProperties().get(VersionSnapshotMarker.NAMING_HINT_KEY), "name");
    assertEquals(sm.getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
    assertFalse(SystemMetadataUtils.isNoOp(sm));
    assertFalse(sm.hasRunId());
  }

  @Test
  public void restoredRowWithAnotherUrnsMarkerStaysNull() {
    assertNull(SystemUpdateMetadata.forRestoredRow(HEAD, "status", storedWithMarker(SNAPSHOT)));
  }

  @Test
  public void restoredPlainRowStaysNullLikeBeforeSnapshots() {
    assertNull(SystemUpdateMetadata.forRestoredRow(HEAD, "status", null));
    assertNull(
        SystemUpdateMetadata.forRestoredRow(HEAD, "status", new SystemMetadata().setRunId("r1")));
  }

  @Test
  public void restoredHeadVersionPropertiesIsASystemUpdateWithoutAMarker() {
    // HEAD's label is reserved: only a system-update write may set it on an empty database.
    final SystemMetadata sm =
        SystemUpdateMetadata.forRestoredRow(
            HEAD, VERSION_PROPERTIES_ASPECT_NAME, new SystemMetadata().setRunId("r1"));

    assertEquals(sm.getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
    assertTrue(!VersionSnapshotMarker.hasMarker(sm));
  }

  @Test
  public void fromStoredNullIsPlainMetadataWithSystemUpdateSource() {
    final SystemMetadata sm = SystemUpdateMetadata.fromStored(null);
    assertEquals(sm.getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
    assertTrue(!sm.hasRunId());
  }
}
