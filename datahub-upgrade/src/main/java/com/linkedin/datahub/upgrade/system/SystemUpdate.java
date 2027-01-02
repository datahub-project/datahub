package com.linkedin.datahub.upgrade.system;

import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeCleanupStep;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.kubernetes.ScaleDownEvaluationStep;
import com.linkedin.datahub.upgrade.system.bootstrapmcps.BootstrapMCP;
import java.util.LinkedList;
import java.util.List;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.NonNull;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

@Getter
@Slf4j
@Accessors(fluent = true)
public class SystemUpdate implements Upgrade {
  private final List<UpgradeStep> steps;
  private final List<UpgradeCleanupStep> cleanupSteps;

  public SystemUpdate(
      @NonNull final List<BlockingSystemUpgrade> blockingSystemUpgrades,
      @NonNull final List<NonBlockingSystemUpgrade> nonBlockingSystemUpgrades,
      @Nullable final BootstrapMCP bootstrapMCPBlocking,
      @Nullable final BootstrapMCP bootstrapMCPNonBlocking) {

    steps = new LinkedList<>();
    cleanupSteps = new LinkedList<>();

    // upgrades that must run before everything else, so a failing later step can't stop them
    final List<NonBlockingSystemUpgrade> first =
        nonBlockingSystemUpgrades.stream()
            .filter(up -> up instanceof FirstNonBlockingSystemUpgrade)
            .toList();
    steps.addAll(first.stream().flatMap(up -> up.steps().stream()).toList());
    cleanupSteps.addAll(first.stream().flatMap(up -> up.cleanupSteps().stream()).toList());

    // evaluate whether any blocking upgrade requires K8 scale-down, then run blocking steps
    steps.add(new ScaleDownEvaluationStep(blockingSystemUpgrades));
    steps.addAll(blockingSystemUpgrades.stream().flatMap(up -> up.steps().stream()).toList());
    cleanupSteps.addAll(
        blockingSystemUpgrades.stream().flatMap(up -> up.cleanupSteps().stream()).toList());

    // bootstrap blocking only
    if (bootstrapMCPBlocking != null) {
      steps.addAll(bootstrapMCPBlocking.steps());
      cleanupSteps.addAll(bootstrapMCPBlocking.cleanupSteps());
    }

    // bootstrap non-blocking only
    if (bootstrapMCPNonBlocking != null) {
      steps.addAll(bootstrapMCPNonBlocking.steps());
      cleanupSteps.addAll(bootstrapMCPNonBlocking.cleanupSteps());
    }

    // add non-blocking upgrades last, with the ones that must follow every other step at the end
    final List<NonBlockingSystemUpgrade> orderedNonBlocking =
        Stream.concat(
                nonBlockingSystemUpgrades.stream()
                    .filter(
                        up ->
                            !(up instanceof FirstNonBlockingSystemUpgrade)
                                && !(up instanceof LastNonBlockingSystemUpgrade)),
                nonBlockingSystemUpgrades.stream()
                    .filter(up -> up instanceof LastNonBlockingSystemUpgrade))
            .toList();
    steps.addAll(orderedNonBlocking.stream().flatMap(up -> up.steps().stream()).toList());
    cleanupSteps.addAll(
        orderedNonBlocking.stream().flatMap(up -> up.cleanupSteps().stream()).toList());
  }

  @Override
  public String id() {
    return getClass().getSimpleName();
  }
}
