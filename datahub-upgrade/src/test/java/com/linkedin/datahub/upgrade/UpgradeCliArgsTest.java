package com.linkedin.datahub.upgrade;

import static org.testng.Assert.assertEquals;

import java.util.List;
import org.testng.annotations.Test;

public class UpgradeCliArgsTest {

  @Test
  public void testUpgradeArgsCarryEachArgAndTheNonBlockingFilter() {
    UpgradeCliArgs args =
        UpgradeCliArgs.parse(
            "-u",
            "SystemUpdateNonBlocking",
            "-a",
            "batchSize=10",
            "-a",
            "dryRun=true",
            "-n",
            " Upgrade1,Upgrade2 ");

    assertEquals(args.getUpgradeId(), "SystemUpdateNonBlocking");
    assertEquals(
        args.upgradeArgs(),
        List.of("batchSize=10", "dryRun=true", "nonBlockingClassnames=Upgrade1,Upgrade2"));
  }

  @Test
  public void testUpgradeArgsWithoutNonBlockingFilterAreTheArgsAlone() {
    assertEquals(
        UpgradeCliArgs.parse("-u", "RestoreIndices", "-a", "batchSize=1000").upgradeArgs(),
        List.of("batchSize=1000"));
  }

  @Test
  public void testUpgradeArgsOmitABlankNonBlockingFilter() {
    assertEquals(UpgradeCliArgs.parse("-u", "SystemUpdate", "-n", " ").upgradeArgs(), List.of());
  }
}
