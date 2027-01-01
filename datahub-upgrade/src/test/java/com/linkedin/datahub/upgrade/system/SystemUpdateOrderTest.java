package com.linkedin.datahub.upgrade.system;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.linkedin.datahub.upgrade.UpgradeCleanupStep;
import com.linkedin.datahub.upgrade.UpgradeStep;
import java.util.List;
import org.testng.annotations.Test;

public class SystemUpdateOrderTest {

  @Test
  public void testLastNonBlockingUpgradesRunAfterEveryOtherStep() {
    UpgradeStep lastStep = step("last");
    UpgradeStep firstStep = step("first");
    UpgradeStep secondStep = step("second");
    UpgradeCleanupStep lastCleanup = mock(UpgradeCleanupStep.class);
    UpgradeCleanupStep firstCleanup = mock(UpgradeCleanupStep.class);

    LastNonBlockingSystemUpgrade last = mock(LastNonBlockingSystemUpgrade.class);
    when(last.steps()).thenReturn(List.of(lastStep));
    when(last.cleanupSteps()).thenReturn(List.of(lastCleanup));
    NonBlockingSystemUpgrade first = upgrade(firstStep, List.of(firstCleanup));
    NonBlockingSystemUpgrade second = upgrade(secondStep, List.of());

    SystemUpdateNonBlocking update =
        new SystemUpdateNonBlocking(List.of(last, first, second), null);

    List<UpgradeStep> steps = update.steps();
    // The first step is ScaleDownEvaluationStep, which SystemUpdate always adds.
    assertEquals(steps.subList(1, steps.size()), List.of(firstStep, secondStep, lastStep));
    assertEquals(update.cleanupSteps(), List.of(firstCleanup, lastCleanup));
  }

  @Test
  public void testFirstNonBlockingUpgradesRunBeforeEveryOtherStep() {
    UpgradeStep recordStep = step("record");
    UpgradeStep blockingStep = step("blocking");
    UpgradeStep otherStep = step("other");
    UpgradeStep lastStep = step("last");

    FirstNonBlockingSystemUpgrade record = mock(FirstNonBlockingSystemUpgrade.class);
    when(record.steps()).thenReturn(List.of(recordStep));
    when(record.cleanupSteps()).thenReturn(List.of());
    LastNonBlockingSystemUpgrade last = mock(LastNonBlockingSystemUpgrade.class);
    when(last.steps()).thenReturn(List.of(lastStep));
    when(last.cleanupSteps()).thenReturn(List.of());
    BlockingSystemUpgrade blocking = mock(BlockingSystemUpgrade.class);
    when(blocking.steps()).thenReturn(List.of(blockingStep));
    when(blocking.cleanupSteps()).thenReturn(List.of());

    List<UpgradeStep> combined =
        new SystemUpdate(
                List.of(blocking), List.of(last, upgrade(otherStep, List.of()), record), null, null)
            .steps();

    // Before ScaleDownEvaluationStep and the blocking steps, and never run twice.
    assertEquals(combined.get(0), recordStep);
    assertEquals(combined.subList(2, combined.size()), List.of(blockingStep, otherStep, lastStep));
  }

  private static NonBlockingSystemUpgrade upgrade(
      UpgradeStep step, List<UpgradeCleanupStep> cleanupSteps) {
    NonBlockingSystemUpgrade upgrade = mock(NonBlockingSystemUpgrade.class);
    when(upgrade.steps()).thenReturn(List.of(step));
    when(upgrade.cleanupSteps()).thenReturn(cleanupSteps);
    return upgrade;
  }

  private static UpgradeStep step(String id) {
    UpgradeStep step = mock(UpgradeStep.class);
    when(step.id()).thenReturn(id);
    return step;
  }
}
