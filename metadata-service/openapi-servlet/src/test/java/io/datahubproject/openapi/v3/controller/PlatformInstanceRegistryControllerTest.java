package io.datahubproject.openapi.v3.controller;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.Entry;
import io.datahubproject.openapi.v3.controller.PlatformInstanceRegistryController.Snapshot;
import java.util.List;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryControllerTest {

  private static final String KEY =
      "5cfd5de7c77611133564e1fdab6f726110ea2ea49a1ef201fd9c5f1e039aeaf6";

  @Test
  public void testEntryCarriesInstanceIdAndEnv() {
    DataPlatformConnectionInfo info =
        new DataPlatformConnectionInfo()
            .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))
            .setConnectionNamespace("snowflake://acme-prod")
            .setInstance(
                UrnUtils.getUrn(
                    "urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)"))
            .setEnv(FabricType.PROD)
            .setOrigin(DataPlatformConnectionClaimOrigin.CONNECTOR);

    Entry entry =
        PlatformInstanceRegistryController.toEntry(
            UrnUtils.getUrn("urn:li:dataPlatformConnection:" + KEY), info);

    assertEquals(entry.getPlatform(), "snowflake");
    assertEquals(entry.getKey(), KEY);
    assertEquals(entry.getInstance(), "prod_a");
    assertEquals(entry.getEnv(), "PROD");
  }

  @Test
  public void testClaimWithoutInstanceIsAnEntryWithNullInstance() {
    DataPlatformConnectionInfo info =
        new DataPlatformConnectionInfo()
            .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))
            .setConnectionNamespace("snowflake://acme-prod")
            .setOrigin(DataPlatformConnectionClaimOrigin.CONNECTOR);

    Entry entry =
        PlatformInstanceRegistryController.toEntry(
            UrnUtils.getUrn("urn:li:dataPlatformConnection:" + KEY), info);

    assertNull(entry.getInstance());
    assertNull(entry.getEnv());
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
}
