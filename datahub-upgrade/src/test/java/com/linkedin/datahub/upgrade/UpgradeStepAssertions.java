package com.linkedin.datahub.upgrade;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;

import com.linkedin.upgrade.DataHubUpgradeState;
import java.util.function.Function;

public final class UpgradeStepAssertions {

  private UpgradeStepAssertions() {}

  /** Runs the step and checks its ID and final state. Pass the expected ID as a literal. */
  public static UpgradeStepResult runStep(
      UpgradeStep step,
      UpgradeContext context,
      String expectedStepId,
      DataHubUpgradeState expectedState) {
    UpgradeStepResult result = runStep(step, context, expectedState);
    assertEquals(result.stepId(), expectedStepId);
    return result;
  }

  public static UpgradeStepResult runStep(
      UpgradeStep step, UpgradeContext context, DataHubUpgradeState expectedState) {
    Function<UpgradeContext, UpgradeStepResult> executable = step.executable();
    assertNotNull(executable);
    UpgradeStepResult result = executable.apply(context);
    assertNotNull(result);
    assertEquals(result.result(), expectedState);
    return result;
  }
}
