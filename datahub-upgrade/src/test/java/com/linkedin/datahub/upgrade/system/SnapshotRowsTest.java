package com.linkedin.datahub.upgrade.system;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SnapshotRowsTest {

  static final String HEAD_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)";
  static final String MARKED_SNAPSHOT_URN = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)";
  static final String UNMARKED_SNAPSHOT_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,db.t~2,PROD)";

  private OperationContext opContext;
  private AspectRetriever aspectRetriever;

  @BeforeMethod
  public void setup() {
    VersionSnapshotMarkers.clearCache();
    final OperationContext base = TestOperationContexts.systemContextNoSearchAuthorization();
    aspectRetriever = mock(AspectRetriever.class);
    opContext = mock(OperationContext.class);
    when(opContext.getEntityRegistry()).thenReturn(base.getEntityRegistry());
    when(opContext.withReadPreference(any())).thenReturn(opContext);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    when(aspectRetriever.getLatestSystemAspects(any(), any())).thenReturn(Map.of());
  }

  @AfterMethod
  public void cleanup() {
    VersionSnapshotMarkers.clearCache();
  }

  static EbeanAspectV2 row(String urn, String systemMetadataJson) {
    return new EbeanAspectV2(
        urn,
        "status",
        0,
        "{\"removed\":false}",
        new Timestamp(0),
        "urn:li:corpuser:test",
        null,
        systemMetadataJson);
  }

  static String markerJson() {
    return "{\"properties\":{\""
        + VersionSnapshotMarker.SYSTEM_METADATA_KEY
        + "\":\""
        + MARKED_SNAPSHOT_URN
        + "\"}}";
  }

  @Test
  public void dropsRowsMarkedInStoredSystemMetadata() {
    final EbeanAspectV2 live = row(HEAD_URN, "{}");
    final EbeanAspectV2 snapshot = row(MARKED_SNAPSHOT_URN, markerJson());

    final List<EbeanAspectV2> kept =
        SnapshotRows.withoutSnapshots(opContext, List.of(live, snapshot));

    assertEquals(kept.size(), 1);
    assertSame(kept.get(0), live);
  }

  @Test
  public void dropsRowsWhoseKeyRowIsMarkedEvenWithoutRowMarker() {
    final SystemAspect keyRow = mock(SystemAspect.class);
    final SystemMetadata marked = new SystemMetadata();
    when(keyRow.getSystemMetadata())
        .thenReturn(VersionSnapshotMarker.mark(marked, UrnUtils.getUrn(UNMARKED_SNAPSHOT_URN)));
    when(aspectRetriever.getLatestSystemAspects(any(), any()))
        .thenAnswer(
            inv -> {
              final Map<Urn, ?> request = inv.getArgument(1);
              return request.keySet().stream()
                  .collect(Collectors.toMap(u -> u, u -> Map.of("datasetKey", keyRow)));
            });
    final EbeanAspectV2 live = row(HEAD_URN, null);
    final EbeanAspectV2 unmarkedCopy = row(UNMARKED_SNAPSHOT_URN, null);

    final List<EbeanAspectV2> kept =
        SnapshotRows.withoutSnapshots(opContext, List.of(live, unmarkedCopy));

    assertEquals(kept.size(), 1);
    assertSame(kept.get(0), live);
  }

  @Test
  public void keepsEverythingWhenNothingIsASnapshot() {
    final List<EbeanAspectV2> rows = List.of(row(HEAD_URN, "{}"), row(HEAD_URN, null));
    assertEquals(SnapshotRows.withoutSnapshots(opContext, rows).size(), 2);
  }
}
