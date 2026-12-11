package com.linkedin.metadata.kafka.hook;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

public class MetadataChangeLogHookTest {

  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t~1,PROD)");
  private static final Urn LIVE =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");

  private static MetadataChangeLog mcl(Urn urn, SystemMetadata current, SystemMetadata previous) {
    return new MetadataChangeLog()
        .setEntityType("dataset")
        .setEntityUrn(urn)
        .setAspectName("datasetProperties")
        .setChangeType(ChangeType.UPSERT)
        .setSystemMetadata(current)
        .setPreviousSystemMetadata(previous, com.linkedin.data.template.SetMode.IGNORE_NULL);
  }

  private static MetadataChangeLogHook hook(boolean optedIn) {
    return new MetadataChangeLogHook() {
      @Nonnull
      @Override
      public String getConsumerGroupSuffix() {
        return "";
      }

      @Override
      public boolean isEnabled() {
        return true;
      }

      @Override
      public boolean appliesToVersionSnapshots() {
        return optedIn;
      }

      @Override
      public void invoke(
          @Nonnull OperationContext operationContext, @Nonnull MetadataChangeLog e) {}
    };
  }

  @Test
  public void testUnmarkedBatchIsReturnedUnchangedForEveryHook() {
    List<MetadataChangeLog> batch =
        List.of(mcl(LIVE, new SystemMetadata(), null), mcl(LIVE, new SystemMetadata(), null));

    assertSame(MetadataChangeLogHook.visibleTo(hook(false), batch), batch);
    assertSame(MetadataChangeLogHook.visibleTo(hook(true), batch), batch);
  }

  @Test
  public void testSnapshotEventsAreHiddenOnlyFromHooksThatDoNotOptIn() {
    MetadataChangeLog live = mcl(LIVE, new SystemMetadata(), null);
    MetadataChangeLog snapshot =
        mcl(SNAPSHOT, VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT), null);
    // A delete carries the marker only on the previous side.
    MetadataChangeLog snapshotDelete =
        mcl(
            SNAPSHOT,
            new SystemMetadata(),
            VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT));
    // A marker copied onto another entity's event does not make that event a snapshot event.
    MetadataChangeLog headWithForeignMarker =
        mcl(LIVE, VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT), null);
    List<MetadataChangeLog> batch = List.of(live, snapshot, snapshotDelete, headWithForeignMarker);

    assertEquals(
        MetadataChangeLogHook.visibleTo(hook(false), batch), List.of(live, headWithForeignMarker));
    assertSame(MetadataChangeLogHook.visibleTo(hook(true), batch), batch);
  }

  @Test
  public void testEventWithMalformedUrnStaysVisible() {
    MetadataChangeLog malformed =
        mcl(SNAPSHOT, VersionSnapshotMarker.mark(new SystemMetadata(), SNAPSHOT), null);
    malformed.data().put("entityUrn", "not a urn");
    List<MetadataChangeLog> batch = List.of(malformed);

    assertSame(MetadataChangeLogHook.visibleTo(hook(false), batch), batch);
  }
}
