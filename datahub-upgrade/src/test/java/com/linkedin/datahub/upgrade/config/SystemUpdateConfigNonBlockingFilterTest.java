package com.linkedin.datahub.upgrade.config;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.kubernetes.ScaleDownEvaluationStep;
import com.linkedin.datahub.upgrade.system.FirstNonBlockingSystemUpgrade;
import com.linkedin.datahub.upgrade.system.NonBlockingSystemUpgrade;
import com.linkedin.datahub.upgrade.system.SystemUpdateNonBlocking;
import com.linkedin.datahub.upgrade.system.bootstrapmcps.BootstrapMCP;
import java.util.List;
import org.springframework.boot.DefaultApplicationArguments;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The filter is read from the command line exactly as the upgrade job receives it, so these tests
 * build real {@link DefaultApplicationArguments} instead of mocking the parsed options.
 */
public class SystemUpdateConfigNonBlockingFilterTest {

  private static final String UPGRADE_ID = "SystemUpdateNonBlocking";

  @DataProvider(name = "singleUpgradeFilterArgs")
  public Object[][] singleUpgradeFilterArgs() {
    return new Object[][] {
      {new String[] {"-u", UPGRADE_ID, "-n", "Upgrade2"}},
      {new String[] {"-u", UPGRADE_ID, "--nonblocking-classname=Upgrade2"}},
      {new String[] {"-u", UPGRADE_ID, "--nonblocking-classname", "Upgrade2"}},
    };
  }

  @DataProvider(name = "blankFilterArgs")
  public Object[][] blankFilterArgs() {
    return new Object[][] {
      {new String[] {"-u", UPGRADE_ID, "-n", ""}},
      {new String[] {"-u", UPGRADE_ID, "-n", " "}},
      {new String[] {"-u", UPGRADE_ID, "--nonblocking-classname="}},
    };
  }

  @Test
  public void testNoFilterRunsAllUpgrades() {
    assertEquals(
        nonBlockingStepIds(threeUpgrades(), "-u", UPGRADE_ID),
        List.of("Upgrade1Step", "Upgrade2Step", "Upgrade3Step"));
  }

  @Test(dataProvider = "blankFilterArgs")
  public void testBlankFilterRunsAllUpgrades(String[] args) {
    assertEquals(
        nonBlockingStepIds(threeUpgrades(), args),
        List.of("Upgrade1Step", "Upgrade2Step", "Upgrade3Step"));
  }

  @Test(dataProvider = "singleUpgradeFilterArgs")
  public void testFilterRunsOnlyTheNamedUpgrade(String[] args) {
    assertEquals(nonBlockingStepIds(threeUpgrades(), args), List.of("Upgrade2Step"));
  }

  @Test
  public void testFilterByCommaDelimitedList() {
    assertEquals(
        nonBlockingStepIds(threeUpgrades(), "-u", UPGRADE_ID, "-n", "Upgrade1,Upgrade3"),
        List.of("Upgrade1Step", "Upgrade3Step"));
  }

  @Test
  public void testFilterByCommaDelimitedListWithSpaces() {
    assertEquals(
        nonBlockingStepIds(threeUpgrades(), "-u", UPGRADE_ID, "-n", "Upgrade1 , Upgrade3"),
        List.of("Upgrade1Step", "Upgrade3Step"));
  }

  @Test
  public void testFilterWithNoMatchRunsNoUpgrades() {
    assertEquals(
        nonBlockingStepIds(threeUpgrades(), "-u", UPGRADE_ID, "-n", "NonExistentUpgrade"),
        List.of());
  }

  @Test
  public void testAFilterKeepsTheUpgradesThatRunFirst() {
    List<NonBlockingSystemUpgrade> upgrades =
        List.of(
            mockUpgrade("Upgrade1", NonBlockingSystemUpgrade.class),
            mockUpgrade("Upgrade2", NonBlockingSystemUpgrade.class),
            mockUpgrade("RecordRelease", FirstNonBlockingSystemUpgrade.class));

    assertEquals(
        nonBlockingStepIds(upgrades, "-u", UPGRADE_ID, "-n", "Upgrade2"),
        List.of("RecordReleaseStep", "Upgrade2Step"));
    // A filter that matches nothing, or only part of its list, still records the release.
    assertEquals(
        nonBlockingStepIds(upgrades, "-u", UPGRADE_ID, "-n", "Typo"), List.of("RecordReleaseStep"));
    assertEquals(
        nonBlockingStepIds(upgrades, "-u", UPGRADE_ID, "-n", "Upgrade1,Typo"),
        List.of("RecordReleaseStep", "Upgrade1Step"));
  }

  private static List<String> nonBlockingStepIds(
      List<NonBlockingSystemUpgrade> upgrades, String... args) {
    BootstrapMCP bootstrapMCP = mock(BootstrapMCP.class);
    when(bootstrapMCP.steps()).thenReturn(List.of());
    when(bootstrapMCP.cleanupSteps()).thenReturn(List.of());

    SystemUpdateNonBlocking result =
        new SystemUpdateConfig()
            .systemUpdateNonBlocking(upgrades, bootstrapMCP, new DefaultApplicationArguments(args));

    return result.steps().stream()
        .filter(step -> !(step instanceof ScaleDownEvaluationStep))
        .map(UpgradeStep::id)
        .toList();
  }

  private static List<NonBlockingSystemUpgrade> threeUpgrades() {
    return List.of(
        mockUpgrade("Upgrade1", NonBlockingSystemUpgrade.class),
        mockUpgrade("Upgrade2", NonBlockingSystemUpgrade.class),
        mockUpgrade("Upgrade3", NonBlockingSystemUpgrade.class));
  }

  private static NonBlockingSystemUpgrade mockUpgrade(
      String id, Class<? extends NonBlockingSystemUpgrade> type) {
    NonBlockingSystemUpgrade upgrade = mock(type);
    when(upgrade.id()).thenReturn(id);
    UpgradeStep step = mock(UpgradeStep.class);
    when(step.id()).thenReturn(id + "Step");
    when(upgrade.steps()).thenReturn(List.of(step));
    when(upgrade.cleanupSteps()).thenReturn(List.of());
    return upgrade;
  }
}
