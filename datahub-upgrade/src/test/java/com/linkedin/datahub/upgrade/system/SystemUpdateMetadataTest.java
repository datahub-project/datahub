package com.linkedin.datahub.upgrade.system;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.mxe.SystemMetadata;
import java.sql.Timestamp;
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

  @Test
  public void restoredMarkedRowKeepsItsMarkerAndGetsSystemUpdateSource() {
    final EbeanAspectV2 row =
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)",
            "status",
            0,
            "{\"removed\":false}",
            new Timestamp(0),
            "urn:li:corpuser:test",
            null,
            "{\"runId\":\"r1\",\"properties\":{\""
                + VersionSnapshotMarker.SYSTEM_METADATA_KEY
                + "\":\"true\"}}");

    final SystemMetadata sm = SystemUpdateMetadata.forRestoredRow(row);

    assertEquals(sm.getRunId(), "r1");
    assertTrue(VersionSnapshotMarker.hasMarker(sm));
    assertEquals(sm.getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
  }

  @Test
  public void restoredUnmarkedRowStaysNullLikeBeforeSnapshots() {
    final EbeanAspectV2 row =
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)",
            "status",
            0,
            "{\"removed\":false}",
            new Timestamp(0),
            "urn:li:corpuser:test",
            null,
            null);
    assertNull(SystemUpdateMetadata.forRestoredRow(row));
  }

  @Test
  public void restoredRowWithMetadataButNoMarkerStaysNull() {
    final EbeanAspectV2 row =
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)",
            "status",
            0,
            "{\"removed\":false}",
            new Timestamp(0),
            "urn:li:corpuser:test",
            null,
            "{\"runId\":\"r1\"}");
    assertNull(SystemUpdateMetadata.forRestoredRow(row));
  }

  @Test
  public void fromStoredNullIsPlainMetadataWithSystemUpdateSource() {
    final SystemMetadata sm = SystemUpdateMetadata.fromStored(null);
    assertEquals(sm.getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
    assertTrue(!sm.hasRunId());
  }
}
