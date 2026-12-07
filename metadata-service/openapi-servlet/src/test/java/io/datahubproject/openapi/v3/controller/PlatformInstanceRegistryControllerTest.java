package io.datahubproject.openapi.v3.controller;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertSame;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.ClaimedConnection;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.Entry;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.Snapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryControllerTest {

  private static Claim claim(String platform, char key, List<String> claimedBy) {
    return Claim.builder()
        .urn(UrnUtils.getUrn("urn:li:dataPlatformConnection:" + String.valueOf(key).repeat(64)))
        .platform(platform)
        .instance("core")
        .env("PROD")
        .claimedBy(claimedBy)
        .build();
  }

  @Test
  public void testVersionIsStableAcrossOrderAndChangesWithContent() {
    Entry a = Entry.builder().platform("snowflake").key("a").instance("prod_a").env("PROD").build();
    Entry b = Entry.builder().platform("postgres").key("b").instance(null).env("DEV").build();

    Snapshot first = PlatformInstanceRegistryController.buildSnapshot(List.of(a, b));
    Snapshot reordered = PlatformInstanceRegistryController.buildSnapshot(List.of(b, a));
    Snapshot changed =
        PlatformInstanceRegistryController.buildSnapshot(
            List.of(a, Entry.builder().platform("postgres").key("b").instance("pg").build()));

    assertEquals(first.getVersion(), reordered.getVersion());
    assertEquals(first.getEntries(), reordered.getEntries());
    assertNotEquals(first.getVersion(), changed.getVersion());
  }

  @Test
  public void testSnapshotIsBuiltOncePerCacheRefreshAndFilter() {
    PlatformInstanceRegistryController controller = new PlatformInstanceRegistryController();
    List<Claim> claims =
        List.of(claim("snowflake", 'a', List.of()), claim("postgres", 'b', List.of()));
    List<Claim> refreshed = List.copyOf(new ArrayList<>(claims));

    Snapshot all = controller.snapshotFor(claims, null);

    assertSame(controller.snapshotFor(claims, null), all);
    assertEquals(controller.snapshotFor(claims, Set.of("postgres")).getEntries().size(), 1);
    assertNotSame(controller.snapshotFor(refreshed, null), all);
  }

  @Test
  public void testSnapshotEntriesAreHashedKeysFilteredByPlatform() {
    List<Claim> claims =
        List.of(claim("snowflake", 'a', List.of()), claim("postgres", 'b', List.of()));

    List<Entry> entries = PlatformInstanceRegistryController.toEntries(claims, Set.of("postgres"));

    assertEquals(
        entries,
        List.of(
            Entry.builder()
                .platform("postgres")
                .key("b".repeat(64))
                .instance("core")
                .env("PROD")
                .build()));
  }

  @Test
  public void testClaimedByListsOnlyThatPipelinesConnections() {
    List<Claim> claims =
        List.of(
            claim("mysql", 'a', List.of("mysql-core", "mysql-replica")),
            claim("mysql", 'b', List.of("mysql-replica")),
            claim("postgres", 'c', List.of("mysql-core")));

    List<ClaimedConnection> all =
        PlatformInstanceRegistryController.claimedBy(claims, "mysql-core", null).getConnections();
    List<ClaimedConnection> mysqlOnly =
        PlatformInstanceRegistryController.claimedBy(claims, "mysql-core", Set.of("mysql"))
            .getConnections();

    assertEquals(
        all.stream().map(ClaimedConnection::getPlatform).toList(), List.of("mysql", "postgres"));
    assertEquals(mysqlOnly.size(), 1);
    assertEquals(mysqlOnly.get(0).getUrn(), "urn:li:dataPlatformConnection:" + "a".repeat(64));
  }
}
